//! Crash-recoverable emergency `nuke` state machine and composable
//! [`EmergencyStopParticipant`] interface.
//!
//! State machine transitions:
//! `Latched -> FreezingParticipants -> Canceling -> ReconcilingFills -> Reducing -> Verifying`
//! ending in either:
//! - `CompletedLatched`: account latched (`paused = true`, `opening_gate` closed,
//!   `RiskEngine::TradingState::Reducing`), zero open orders, zero pending intents, and
//!   verified zero residual positions; OR
//! - `HaltedForManualReview`: account remains latched (`paused = true`), with exact
//!   untouched external orders, residual positions, pending/unknown intents, and failure/review
//!   reasons recorded durably in SQLite `nuke_tasks`.
//!
//! Default mode (`force_close_all == false`) is strictly conservative:
//! - Only provably Velo-owned open orders (persisted in `order_intents` or carrying Velo's
//!   `VELO-` CLOID namespace) are canceled.
//! - External open orders and unattributed/external positions are NEVER blindly canceled or
//!   closed; Velo cancels its own orders, reconciles fills, and halts in
//!   `HaltedForManualReview` while staying latched across restarts.
//! - Passing `--force-close-all` cancels all open orders (including external) and submits
//!   price-protected `reduce-only` close orders for exact post-cancel net positions.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap, HashSet},
    rc::{Rc, Weak},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use nautilus_common::{
    messages::execution::{BatchCancelOrders, CancelOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedHandler},
};
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::{OrderSide, OrderStatus, PositionSide, TradingState},
    events::OrderEventAny,
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::Position,
};
use rust_decimal::Decimal;
use tokio::{sync::oneshot, time::timeout};
use velo_command::{
    dsl::{Action, CompiledCommand},
    protocol::{
        CANCEL_BATCH_CONFIRM_TIMEOUT, CancelBatchStatus, CommandError, NukeCloseAttempt,
        NukeOrderSummary, NukeParticipantSummary, NukeReconciledFill, NukeReport,
        NukeResidualPosition, NukeScope, NukeStatusSummary, NukeTaskState, PendingOrder,
    },
};
use velo_engine_core::{
    manual_desk::{MANUAL_DESK_STRATEGY_ID, ManualOrderAck},
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
};
use velo_storage::intent_db::{PersistedNukeTask, VeloIntentDatabase};
use velo_venues::{
    EmergencyOpenOrdersSnapshot, VenueOpenOrder, VenuePositionSnapshot, VenueTwapHistoryEntry,
    VenueTwapStatus, derive_cloid_hex,
};

use crate::live_host::{LiveNodeContext, denial_reason_to_cmd};

pub use velo_command::protocol::NUKE_INLINE_WAIT;

const ORDER_EVENT_PATTERN: &str = "events.order.*";
const MAX_NATIVE_CANCEL_ORDERS: usize = 100;
const CLOSE_CONFIRM_TIMEOUT: Duration = Duration::from_secs(15);
const VENUE_QUERY_TIMEOUT: Duration = Duration::from_secs(10);
const MULTI_DEX_SWEEP_TIMEOUT: Duration = Duration::from_secs(25);

struct OrderEventSubscription(TypedHandler<OrderEventAny>);

impl Drop for OrderEventSubscription {
    fn drop(&mut self) {
        msgbus::unsubscribe_order_events(ORDER_EVENT_PATTERN.into(), &self.0);
    }
}

/// Summary returned by an [`EmergencyStopParticipant`] after freezing dispatch and
/// canceling locally queued intents.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EmergencyFreezeSummary {
    pub participant: String,
    pub frozen_count: usize,
    pub canceled_pending_count: usize,
    pub frozen_ids: Vec<String>,
    pub errors: Vec<String>,
}

impl From<EmergencyFreezeSummary> for NukeParticipantSummary {
    fn from(summary: EmergencyFreezeSummary) -> Self {
        Self {
            participant: summary.participant,
            frozen_count: summary.frozen_count,
            canceled_pending_count: summary.canceled_pending_count,
            frozen_ids: summary.frozen_ids,
            errors: summary.errors,
        }
    }
}

/// Composable local participant hook invoked by [`NukeManager`] during the
/// `FreezingParticipants` phase.
///
/// Implemented by `VeloStrategySupervisor` and designed so future local order-execution
/// subsystems (e.g. `SmartOrderManager`) can register with zero coupling.
#[async_trait(?Send)]
pub trait EmergencyStopParticipant {
    /// Stable human-readable participant identifier (e.g. `"strategy_supervisor"`).
    fn participant_name(&self) -> &'static str;

    /// Freezes all active units owned by this participant so no new opening intents can be
    /// emitted, and cancels any locally buffered pending intents. Must be idempotent.
    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary;
}

/// Shared single-threaded state attached to [`LiveNodeContext`].
///
/// Stores only [`Weak`] participant handles and pure report state (never a strong
/// `LiveNodeContext` or `Cache`) so `LiveNodeHost` disposal never leaks `Rc` cycles.
#[derive(Default)]
pub(crate) struct NukeManagerState {
    participants: RefCell<Vec<Weak<dyn EmergencyStopParticipant>>>,
    run_lock: Arc<tokio::sync::Mutex<()>>,
    latest_report: RefCell<Option<NukeReport>>,
    in_progress: Cell<bool>,
    background_task: RefCell<Option<tokio::task::AbortHandle>>,
    detached_failure: RefCell<Option<String>>,
}

impl NukeManagerState {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn register_participant(&self, participant: Weak<dyn EmergencyStopParticipant>) {
        let mut list = self.participants.borrow_mut();
        list.retain(|w| w.strong_count() > 0);
        if let Some(new_rc) = participant.upgrade() {
            let already_registered = list.iter().any(|existing| {
                existing
                    .upgrade()
                    .is_some_and(|rc| Rc::ptr_eq(&rc, &new_rc))
            });
            if !already_registered {
                list.push(participant);
            }
        }
    }

    pub(crate) fn is_in_progress(&self) -> bool {
        self.in_progress.get()
    }

    pub(crate) fn latest_report(&self) -> Option<NukeReport> {
        self.latest_report.borrow().clone()
    }

    pub(crate) fn set_latest_report(&self, report: NukeReport) {
        *self.latest_report.borrow_mut() = Some(report);
    }

    pub(crate) fn set_background_task(&self, handle: Option<tokio::task::AbortHandle>) {
        *self.background_task.borrow_mut() = handle;
    }

    pub(crate) fn clear_background_task(&self) {
        let _ = self.background_task.borrow_mut().take();
    }

    pub(crate) fn abort_background_task(&self) {
        if let Some(handle) = self.background_task.borrow_mut().take() {
            handle.abort();
        }
    }

    pub(crate) fn detached_failure(&self) -> Option<String> {
        self.detached_failure.borrow().clone()
    }

    pub(crate) fn clear_detached_failure(&self) {
        *self.detached_failure.borrow_mut() = None;
    }

    /// Surfaces an error from a detached background nuke task in memory while keeping the
    /// durable in-progress checkpoint in SQLite untouched and the fail-closed latch armed.
    pub(crate) fn record_detached_failure(&self, err: &CommandError) {
        let summary = format!("{}: {}", err.code, err.message);
        *self.detached_failure.borrow_mut() = Some(summary);
        if let Some(report) = self.latest_report.borrow_mut().as_mut() {
            let prior_state = report.state;
            report.state = NukeTaskState::HaltedForManualReview;
            report.latched = true;
            report.verified_at_ms = None;
            report.updated_at_ms = now_ms();
            push_unique(
                &mut report.failure_reasons,
                format!(
                    "Background nuke task stopped with error ({}): {}; durable checkpoint ({prior_state:?}) remains in SQLite — restart velod to recover or inspect manually.",
                    err.code, err.message
                ),
            );
        }
    }

    pub(crate) fn status_summary(&self, currently_latched: bool) -> Option<NukeStatusSummary> {
        self.latest_report
            .borrow()
            .as_ref()
            .map(|report| report.to_status_summary(currently_latched))
    }

    pub(crate) fn sync_latched_flag(&self, latched: bool) {
        if let Some(report) = self.latest_report.borrow_mut().as_mut() {
            report.latched = latched;
        }
    }

    /// Loads any persisted latest nuke task from SQLite on `LiveNodeHost::build` so
    /// `query status` and `resume` gating immediately reflect crash-recovered state.
    pub(crate) fn seed_from_db(&self, db: &VeloIntentDatabase, owner_epoch: u64) {
        if let Ok(Some(persisted)) = db.load_latest_nuke_task() {
            let in_progress = persisted.state.is_in_progress();
            let account_str = db.account_id().to_string();
            let report = match try_report_from_persisted(&persisted, &account_str) {
                Ok(r) => r,
                Err(reason) => {
                    fallback_terminal_report(&persisted, owner_epoch, persisted.state, reason)
                }
            };
            *self.latest_report.borrow_mut() = Some(report);
            self.in_progress.set(in_progress);
        }
    }

    fn live_participants(&self) -> Vec<Rc<dyn EmergencyStopParticipant>> {
        let mut list = self.participants.borrow_mut();
        let mut live = Vec::with_capacity(list.len());
        list.retain(|w| {
            if let Some(rc) = w.upgrade() {
                live.push(rc);
                true
            } else {
                false
            }
        });
        live
    }
}

struct InProgressGuard<'a> {
    ctx: &'a LiveNodeContext,
}

impl<'a> InProgressGuard<'a> {
    fn enter(ctx: &'a LiveNodeContext) -> Self {
        ctx.nuke_state.in_progress.set(true);
        ctx.risk_gate.set_nuke_in_progress(true);
        Self { ctx }
    }
}

impl Drop for InProgressGuard<'_> {
    fn drop(&mut self) {
        self.ctx.nuke_state.in_progress.set(false);
        self.ctx.risk_gate.set_nuke_in_progress(false);
    }
}

struct OwnedInProgressGuard {
    ctx: LiveNodeContext,
}

impl OwnedInProgressGuard {
    fn enter(ctx: LiveNodeContext) -> Self {
        ctx.nuke_state.in_progress.set(true);
        ctx.risk_gate.set_nuke_in_progress(true);
        Self { ctx }
    }
}

impl Drop for OwnedInProgressGuard {
    fn drop(&mut self) {
        self.ctx.nuke_state.in_progress.set(false);
        self.ctx.risk_gate.set_nuke_in_progress(false);
    }
}

/// Crash-recoverable emergency stop coordinator bound to a [`LiveNodeContext`].
pub struct NukeManager<'a> {
    ctx: &'a LiveNodeContext,
}

impl<'a> NukeManager<'a> {
    #[must_use]
    pub(crate) fn new(ctx: &'a LiveNodeContext) -> Self {
        Self { ctx }
    }

    fn nuke_in_progress_error(&self) -> CommandError {
        if let Some(active) = self
            .ctx
            .nuke_state
            .latest_report()
            .filter(|r| r.state.is_in_progress())
        {
            CommandError::new(
                "nuke_in_progress",
                format!(
                    "Emergency nuke task {} is already in progress ({:?}); track it with `query status`.",
                    active.task_id, active.state
                ),
            )
        } else {
            CommandError::new(
                "nuke_in_progress",
                "An emergency nuke task is already in progress; track it with `query status`.",
            )
        }
    }

    async fn build_initial_report(
        &self,
        force_close_all: bool,
        instrument_scope: Option<InstrumentId>,
    ) -> NukeReport {
        let now = now_ms();
        let short_id = &UUID4::new().to_string()[..8];
        let task_id = format!("nuke-{now}-{short_id}");

        let mut initial_failures = Vec::new();
        let (velo_cids, velo_cloids) = match self.try_load_velo_intent_index().await {
            Ok(idx) => idx,
            Err(err) => {
                push_unique(&mut initial_failures, err);
                (HashSet::new(), HashSet::new())
            }
        };
        let attributed_positions =
            self.snapshot_velo_attributed_positions(instrument_scope, &velo_cids, &velo_cloids);
        let attributed_instruments: Vec<String> = attributed_positions.keys().cloned().collect();

        NukeReport {
            task_id,
            account_id: self.ctx.account_id.to_string(),
            state: NukeTaskState::Latched,
            force_close_all,
            latched: true,
            owner_epoch: self.ctx.owner_epoch(),
            created_at_ms: now,
            updated_at_ms: now,
            verified_at_ms: None,
            scope: scope_from_instrument_id(instrument_scope),
            instrument_scope: instrument_scope.map(|id| id.to_string()),
            attributed_instruments,
            attributed_positions,
            frozen_participants: Vec::new(),
            canceled_orders: Vec::new(),
            reconciled_fills: Vec::new(),
            close_attempts: Vec::new(),
            external_orders_untouched: Vec::new(),
            residual_positions: Vec::new(),
            pending_intents: Vec::new(),
            failure_reasons: initial_failures,
        }
    }

    async fn ensure_no_unresolved_recovery(&self) -> Result<(), CommandError> {
        let detached = self.ctx.nuke_state.detached_failure();
        if let Some(db) = self.ctx.intent_db.clone() {
            let load_res = {
                let _guard = self.ctx.enter_blocking_db_op();
                tokio::task::spawn_blocking(move || db.load_latest_nuke_task())
                    .await
                    .map_err(|err| {
                        CommandError::new(
                            "nuke_persist_failed",
                            format!("nuke recovery check task failed: {err}"),
                        )
                    })?
            };
            match load_res {
                Ok(Some(existing)) if existing.state.is_in_progress() => {
                    let detail = detached
                        .as_deref()
                        .map(|reason| format!(" ({reason})"))
                        .unwrap_or_default();
                    return Err(CommandError::new(
                        "nuke_recovery_required",
                        format!(
                            "Cannot start a new nuke while unresolved emergency nuke task {} remains at durable checkpoint {:?}{detail}; restart velod to recover or inspect manually.",
                            existing.task_id, existing.state
                        ),
                    ));
                }
                Ok(_) => {}
                Err(err) => {
                    return Err(CommandError::new("nuke_persist_failed", err.to_string()));
                }
            }
        }
        if let Some(reason) = detached {
            let task_label = self
                .ctx
                .nuke_state
                .latest_report()
                .map(|r| r.task_id)
                .unwrap_or_else(|| "unknown".to_owned());
            return Err(CommandError::new(
                "nuke_recovery_required",
                format!(
                    "Cannot start a new nuke while emergency nuke task {task_label} stopped before completion ({reason}); restart velod to recover or inspect manually."
                ),
            ));
        }
        Ok(())
    }

    /// Executes a fresh `nuke [--all] [--force-close-all]` state machine, awaiting completion
    /// inline for up to `inline_wait` before returning the durable in-progress [`NukeReport`]
    /// while continuing execution in the background on the current `LocalSet`.
    ///
    /// Synchronously latches fail-closed (`paused = true`, `opening_gate` closed,
    /// `RiskEngine::TradingState::Reducing`, and durable `nuke_tasks` row) BEFORE spawning
    /// multi-phase execution so the operator always receives an authoritative `task_id` before
    /// the CLI transport timeout can fire.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if another nuke task is already running (`nuke_in_progress`),
    /// if an unresolved durable checkpoint or detached failure exists (`nuke_recovery_required`),
    /// if persisting the fail-closed latch fails, or if the task is aborted before completion.
    pub async fn execute_nuke_bounded(
        &self,
        _all: bool,
        force_close_all: bool,
        instrument_scope: Option<InstrumentId>,
        inline_wait: Duration,
    ) -> Result<NukeReport, CommandError> {
        if self.ctx.is_nuke_in_progress() {
            return Err(self.nuke_in_progress_error());
        }
        let Ok(owned_lock) = Arc::clone(&self.ctx.nuke_state.run_lock).try_lock_owned() else {
            return Err(self.nuke_in_progress_error());
        };
        self.ctx.set_risk_paused_async(true).await?;
        self.ensure_no_unresolved_recovery().await?;
        let in_progress = OwnedInProgressGuard::enter(self.ctx.clone());

        let mut report = self
            .build_initial_report(force_close_all, instrument_scope)
            .await;
        self.persist_report(&mut report).await?;
        self.ctx.nuke_state.clear_detached_failure();
        self.ctx.nuke_state.set_latest_report(report.clone());

        let (done_tx, done_rx) = oneshot::channel::<Result<NukeReport, CommandError>>();
        let bg_ctx = self.ctx.clone();
        let task_report = report.clone();
        let join_handle = tokio::task::spawn_local(async move {
            let _lock = owned_lock;
            let _in_progress = in_progress;
            let res = NukeManager::new(&bg_ctx)
                .run_task(task_report, instrument_scope, false)
                .await;
            bg_ctx.nuke_state.clear_background_task();
            if let Err(Err(ref err)) = done_tx.send(res) {
                bg_ctx.nuke_state.record_detached_failure(err);
            }
        });
        self.ctx
            .nuke_state
            .set_background_task(Some(join_handle.abort_handle()));

        if inline_wait.is_zero() {
            return Ok(self.ctx.nuke_state.latest_report().unwrap_or(report));
        }
        match timeout(inline_wait, done_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(CommandError::new(
                "nuke_aborted",
                "Emergency nuke task was interrupted before completion; check `query status` after restart.",
            )),
            Err(_) => Ok(self.ctx.nuke_state.latest_report().unwrap_or(report)),
        }
    }

    /// Executes a fresh `nuke [--all] [--force-close-all]` state machine.
    ///
    /// Always latches fail-closed (`paused = true`, `opening_gate` closed,
    /// `RiskEngine::TradingState::Reducing`, and durable `nuke_tasks` row) BEFORE freezing
    /// participants, canceling orders, or sending reduce-only closes.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if persisting the fail-closed latch fails.
    pub async fn execute_nuke(
        &self,
        _all: bool,
        force_close_all: bool,
        instrument_scope: Option<InstrumentId>,
    ) -> Result<NukeReport, CommandError> {
        let _lock = self.ctx.nuke_state.run_lock.lock().await;
        self.ctx.set_risk_paused_async(true).await?;
        self.ensure_no_unresolved_recovery().await?;
        let _in_progress = InProgressGuard::enter(self.ctx);
        let mut report = self
            .build_initial_report(force_close_all, instrument_scope)
            .await;
        self.persist_report(&mut report).await?;
        self.ctx.nuke_state.clear_detached_failure();
        self.run_task(report, instrument_scope, false).await
    }

    /// Persists explicit operator unlatch (`latched = false`) on the latest terminal nuke task
    /// (`HaltedForManualReview` or `CompletedLatched`) so subsequent restarts respect `resume`
    /// instead of re-latching forever.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if a nuke task is in progress or persisting to SQLite fails.
    pub async fn record_explicit_resume(&self) -> Result<(), CommandError> {
        if self.ctx.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Cannot resume opening orders while an emergency nuke task is in progress.",
            ));
        }
        let Ok(_lock) = self.ctx.nuke_state.run_lock.try_lock() else {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Cannot resume opening orders while an emergency nuke task is in progress.",
            ));
        };
        if self.ctx.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Cannot resume opening orders while an emergency nuke task is in progress.",
            ));
        }

        let expected_account = self.ctx.account_id.to_string();
        let latest_report = if let Some(db) = self.ctx.intent_db.clone() {
            let load_res = {
                let _guard = self.ctx.enter_blocking_db_op();
                tokio::task::spawn_blocking(move || db.load_latest_nuke_task())
                    .await
                    .map_err(|err| {
                        CommandError::new(
                            "nuke_persist_failed",
                            format!("nuke resume load task failed: {err}"),
                        )
                    })?
            };
            match load_res {
                Ok(Some(task)) => {
                    if task.state.is_in_progress() {
                        if let Some(reason) = self.ctx.nuke_state.detached_failure() {
                            return Err(CommandError::new(
                                "nuke_recovery_required",
                                format!(
                                    "Emergency nuke task {} stopped before completion ({reason}); durable checkpoint ({:?}) remains in SQLite — restart velod to recover or inspect manually.",
                                    task.task_id, task.state
                                ),
                            ));
                        }
                        return Err(CommandError::new(
                            "nuke_in_progress",
                            "Cannot resume opening orders while an emergency nuke task is in progress.",
                        ));
                    }
                    let report = match try_report_from_persisted(&task, &expected_account) {
                        Ok(r) => r,
                        Err(reason) => fallback_terminal_report(
                            &task,
                            self.ctx.owner_epoch(),
                            task.state,
                            reason,
                        ),
                    };
                    Some(report)
                }
                Ok(None) => self.ctx.nuke_state.latest_report(),
                Err(err) => {
                    return Err(CommandError::new("nuke_persist_failed", err.to_string()));
                }
            }
        } else {
            self.ctx.nuke_state.latest_report()
        };

        if let Some(mut report) = latest_report {
            if let Some(reason) = self.ctx.nuke_state.detached_failure() {
                return Err(CommandError::new(
                    "nuke_recovery_required",
                    format!(
                        "Emergency nuke task {} stopped before completion ({reason}); restart velod to recover or inspect manually.",
                        report.task_id
                    ),
                ));
            }
            if report.state.is_in_progress() {
                return Err(CommandError::new(
                    "nuke_in_progress",
                    "Cannot resume opening orders while an emergency nuke task is in progress.",
                ));
            }
            if report.latched {
                report.latched = false;
                self.persist_report(&mut report).await?;
            } else {
                self.ctx.nuke_state.sync_latched_flag(false);
            }
        }
        Ok(())
    }

    /// Startup crash-recovery entry point invoked once `LiveNode` reaches `NodeState::Running`
    /// and startup reconciliation has populated `Cache`.
    ///
    /// - If an incomplete (`is_in_progress()`) row exists in SQLite `nuke_tasks`, enforces the
    ///   fail-closed latch and validates persisted `report_json` and `instrument_scope`. If
    ///   `report_json` is missing, corrupt, mismatched, or has an unparseable `instrument_scope`,
    ///   fails closed directly into `HaltedForManualReview` WITHOUT dispatching any cancels or
    ///   closes. Otherwise resumes execution from the persisted state through completion or
    ///   `HaltedForManualReview`.
    /// - If the latest row is `HaltedForManualReview` and still latched (`requires_startup_latch`),
    ///   enforces the latch across restarts and surfaces it in `query status` without blindly
    ///   auto-closing. If an operator already explicitly ran `resume` (`latched == false`),
    ///   respects that unlatch across restarts.
    pub async fn recover_on_startup(&self) -> Option<NukeReport> {
        let db = self.ctx.intent_db.clone()?;
        let persisted = {
            let res = if self.ctx.is_blocking_db_op_in_flight() {
                db.load_latest_nuke_task_readonly()
            } else {
                db.load_latest_nuke_task()
            };
            match res {
                Ok(Some(task)) => task,
                Ok(None) => return None,
                Err(err) => {
                    eprintln!(
                        "velod nuke_manager: failed to load persisted nuke task on startup: {err}"
                    );
                    return None;
                }
            }
        };

        let _lock = self.ctx.nuke_state.run_lock.lock().await;
        // Re-check inside lock in case an IPC nuke ran before startup recovery acquired the lock.
        let latest = {
            let res = if self.ctx.is_blocking_db_op_in_flight() {
                db.load_latest_nuke_task_readonly()
            } else {
                db.load_latest_nuke_task()
            };
            res.ok().flatten().unwrap_or(persisted)
        };
        let owner_epoch = self.ctx.owner_epoch();
        let expected_account = self.ctx.account_id.to_string();

        if latest.state.is_in_progress() {
            let _in_progress = InProgressGuard::enter(self.ctx);
            self.ctx.nuke_state.clear_detached_failure();
            let mut report = match try_report_from_persisted(&latest, &expected_account) {
                Ok(r) => r,
                Err(reason) => {
                    // Fail closed into HaltedForManualReview WITHOUT dispatching any cancel or
                    // close orders (never expanding a corrupted/missing report to account-wide!).
                    let _ = self.ctx.set_risk_paused_async(true).await;
                    let mut halted = fallback_terminal_report(
                        &latest,
                        owner_epoch,
                        NukeTaskState::HaltedForManualReview,
                        reason,
                    );
                    let _ = self.persist_report(&mut halted).await;
                    return Some(halted);
                }
            };
            report.owner_epoch = owner_epoch;
            report.latched = true;
            let parsed_scope = validate_report_scope(&report);
            match parsed_scope {
                Ok(scope) => {
                    self.ctx.nuke_state.set_latest_report(report.clone());
                    match self.run_task(report, scope, true).await {
                        Ok(final_report) => Some(final_report),
                        Err(err) => {
                            eprintln!("velod nuke_manager: crash-recovery resume failed: {err}");
                            let _ = self.ctx.set_risk_paused_async(true).await;
                            self.ctx.nuke_state.record_detached_failure(&err);
                            self.ctx.nuke_state.latest_report()
                        }
                    }
                }
                Err(reason) => {
                    // Fail closed into HaltedForManualReview rather than expanding a corrupted
                    // single-instrument scope to the entire account.
                    let _ = self.ctx.set_risk_paused_async(true).await;
                    push_unique(&mut report.failure_reasons, reason);
                    report.state = NukeTaskState::HaltedForManualReview;
                    report.latched = true;
                    report.verified_at_ms = None;
                    let _ = self.persist_report(&mut report).await;
                    Some(report)
                }
            }
        } else {
            let mut report = match try_report_from_persisted(&latest, &expected_account) {
                Ok(r) => r,
                Err(reason) => fallback_terminal_report(&latest, owner_epoch, latest.state, reason),
            };
            if latest.requires_startup_latch() {
                // Preserve fail-closed latch across restarts without auto-closing.
                let _ = self.ctx.set_risk_paused_async(true).await;
                report.latched = true;
                *self.ctx.nuke_state.latest_report.borrow_mut() = Some(report.clone());
                Some(report)
            } else {
                // Terminal task (CompletedLatched or explicitly resumed HaltedForManualReview):
                // reflect current persisted pause latch without forcibly re-latching.
                report.latched = self.ctx.risk_gate.settings().paused;
                *self.ctx.nuke_state.latest_report.borrow_mut() = Some(report.clone());
                Some(report)
            }
        }
    }

    async fn run_task(
        &self,
        mut report: NukeReport,
        instrument_scope: Option<InstrumentId>,
        is_crash_recovery: bool,
    ) -> Result<NukeReport, CommandError> {
        // Phase 1: Latched (fail-closed BEFORE any participant freeze, cancel, or reduce action).
        self.ctx.set_risk_paused_async(true).await?;
        report.latched = true;
        report.owner_epoch = self.ctx.owner_epoch();
        if report.state == NukeTaskState::Latched {
            self.persist_report(&mut report).await?;
        }

        // Phase 2: FreezingParticipants (always re-freeze on resume in case a restarted daemon
        // has active participants or newly attached strategies).
        if matches!(
            report.state,
            NukeTaskState::Latched | NukeTaskState::FreezingParticipants
        ) {
            report.state = NukeTaskState::FreezingParticipants;
            self.persist_report(&mut report).await?;
        }
        let participants = self.ctx.nuke_state.live_participants();
        for participant in participants {
            let summary: NukeParticipantSummary =
                participant.freeze_and_cancel_pending().await.into();
            for err in &summary.errors {
                push_unique(
                    &mut report.failure_reasons,
                    format!("Participant {} freeze error: {err}", summary.participant),
                );
            }
            upsert_participant_summary(&mut report.frozen_participants, summary);
        }
        self.persist_report(&mut report).await?;

        // Phase 3: Canceling (idempotent on resume: inspects any still-open orders).
        let (velo_cids, velo_cloids) = match self.try_load_velo_intent_index().await {
            Ok(idx) => idx,
            Err(err) => {
                push_unique(&mut report.failure_reasons, err);
                (HashSet::new(), HashSet::new())
            }
        };
        if matches!(
            report.state,
            NukeTaskState::Latched
                | NukeTaskState::FreezingParticipants
                | NukeTaskState::Canceling
                | NukeTaskState::ReconcilingFills
                | NukeTaskState::Reducing
                | NukeTaskState::Verifying
        ) {
            // Even when resuming from Reducing/Verifying, verify no stray open orders remain
            // before reducing positions.
            let should_transition_canceling = matches!(
                report.state,
                NukeTaskState::Latched
                    | NukeTaskState::FreezingParticipants
                    | NukeTaskState::Canceling
            );
            if should_transition_canceling {
                report.state = NukeTaskState::Canceling;
                self.persist_report(&mut report).await?;
            }
            self.execute_canceling_phase(&mut report, instrument_scope, &velo_cids, &velo_cloids)
                .await;
            self.persist_report(&mut report).await?;
        }

        // Phase 4: ReconcilingFills + Conservative External/Attribution Guard.
        if matches!(
            report.state,
            NukeTaskState::Canceling | NukeTaskState::ReconcilingFills
        ) {
            report.state = NukeTaskState::ReconcilingFills;
            self.persist_report(&mut report).await?;
        }
        tokio::task::yield_now().await;
        self.reconcile_fills_into_report(&mut report, instrument_scope, &velo_cids, &velo_cloids);
        let venue_snapshot = match self.fetch_authoritative_positions_if_live().await {
            Some(Ok(snap)) => {
                if !snap.failed_clearinghouses.is_empty() {
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Authoritative venue position snapshot failed for clearinghouses: {}",
                            snap.failed_clearinghouses.join(", ")
                        ),
                    );
                }
                Some(snap)
            }
            Some(Err(err)) => {
                push_unique(&mut report.failure_reasons, err);
                None
            }
            None => None,
        };

        if !report.force_close_all {
            let conservative_halt = self
                .evaluate_conservative_guard(
                    &mut report,
                    instrument_scope,
                    &velo_cids,
                    &velo_cloids,
                    venue_snapshot.as_ref(),
                )
                .await;
            if conservative_halt {
                report.state = NukeTaskState::HaltedForManualReview;
                report.latched = true;
                report.verified_at_ms = None;
                self.persist_report(&mut report).await?;
                return Ok(report);
            }
            if !is_crash_recovery {
                // Refresh persisted verified Velo signed net quantities after post-cancel fill
                // reconciliation so a crash during Phase 5 (`Reducing`) preserves exact qty bounds.
                report.attributed_positions = self.snapshot_velo_attributed_positions(
                    instrument_scope,
                    &velo_cids,
                    &velo_cloids,
                );
                report.attributed_instruments =
                    report.attributed_positions.keys().cloned().collect();
            }
        }
        self.persist_report(&mut report).await?;

        // Phase 5: Reducing (price-protected reduce-only close of exact post-cancel net positions).
        if matches!(
            report.state,
            NukeTaskState::ReconcilingFills | NukeTaskState::Reducing
        ) {
            report.state = NukeTaskState::Reducing;
            self.persist_report(&mut report).await?;
            self.execute_reducing_phase(&mut report, instrument_scope, venue_snapshot.as_ref())
                .await;
            self.persist_report(&mut report).await?;
        }

        // Phase 6: Verifying (strict zero-open-order, zero-pending, zero-residual check).
        report.state = NukeTaskState::Verifying;
        self.persist_report(&mut report).await?;
        self.execute_verifying_phase(&mut report, instrument_scope, &velo_cids, &velo_cloids)
            .await;
        self.persist_report(&mut report).await?;

        Ok(report)
    }

    async fn execute_canceling_phase(
        &self,
        report: &mut NukeReport,
        instrument_scope: Option<InstrumentId>,
        velo_cids: &HashSet<ClientOrderId>,
        velo_cloids: &HashSet<String>,
    ) {
        let open_orders: Vec<OrderAny> = {
            let cache = self.ctx.cache.borrow();
            cache
                .orders_open(
                    None,
                    instrument_scope.as_ref(),
                    None,
                    Some(&self.ctx.account_id),
                    None,
                )
                .into_iter()
                .map(|o| (*o).clone())
                .collect()
        };

        let mut handled_venue_oids: HashSet<String> = HashSet::new();
        let mut cancel_targets: Vec<OrderAny> = Vec::new();
        for order in open_orders {
            if let Some(vid) = order.venue_order_id() {
                handled_venue_oids.insert(vid.to_string());
            }
            let is_velo = is_velo_owned_order(&order, velo_cids, velo_cloids);
            if report.force_close_all || is_velo {
                cancel_targets.push(order);
            } else {
                let summary = NukeOrderSummary {
                    instrument: order.instrument_id().to_string(),
                    client_order_id: Some(order.client_order_id().to_string()),
                    venue_order_id: order.venue_order_id().map(|v| v.to_string()),
                    cloid: None,
                    side: order.order_side().to_string(),
                    quantity: order.quantity().as_decimal(),
                    filled_qty: order.filled_qty().as_decimal(),
                    status: order.status().to_string(),
                    message: Some("External order left untouched in conservative mode".into()),
                };
                upsert_order_summary(&mut report.external_orders_untouched, summary);
            }
        }

        // Cancel selected open order-book orders and wait for terminal outcomes.
        if !cancel_targets.is_empty() {
            type PendingCancel = (UUID4, oneshot::Sender<(CancelBatchStatus, Option<String>)>);
            let mut pending: HashMap<ClientOrderId, PendingCancel> = HashMap::new();
            let mut receivers = Vec::with_capacity(cancel_targets.len());
            let mut cancels_by_inst: HashMap<InstrumentId, Vec<CancelOrder>> = HashMap::new();
            let now = get_atomic_clock_realtime().get_time_ns();

            for order in &cancel_targets {
                let cid = order.client_order_id();
                let command_id = UUID4::new();
                let (tx, rx) = oneshot::channel();
                pending.insert(cid, (command_id, tx));
                receivers.push((order.clone(), rx));
                cancels_by_inst
                    .entry(order.instrument_id())
                    .or_default()
                    .push(CancelOrder::new(
                        self.ctx.trader_id,
                        None,
                        order.strategy_id(),
                        order.instrument_id(),
                        cid,
                        order.venue_order_id(),
                        command_id,
                        now,
                        None,
                        None,
                    ));
            }

            let pending_ref = RefCell::new(pending);
            let cache_rc = Rc::clone(&self.ctx.cache);
            let handler = TypedHandler::from(move |event: &OrderEventAny| {
                let cid = event.client_order_id();
                let mut pending = pending_ref.borrow_mut();
                let Some((command_id, _)) = pending.get(&cid) else {
                    return;
                };
                let outcome = match event {
                    OrderEventAny::CancelRejected(ev) if ev.causation_id == Some(*command_id) => {
                        (CancelBatchStatus::Rejected, Some(ev.reason.to_string()))
                    }
                    OrderEventAny::CancelDenied(ev) if ev.causation_id == Some(*command_id) => {
                        (CancelBatchStatus::NotSent, Some(ev.reason.to_string()))
                    }
                    OrderEventAny::Canceled(_)
                    | OrderEventAny::Expired(_)
                    | OrderEventAny::Filled(_)
                    | OrderEventAny::Rejected(_)
                    | OrderEventAny::Denied(_)
                    | OrderEventAny::FillVoided(_) => {
                        let cache = cache_rc.borrow();
                        let Some(order) = cache
                            .order(&cid)
                            .filter(|o| o.last_event() == event && o.is_closed())
                        else {
                            return;
                        };
                        match event {
                            OrderEventAny::Canceled(canceled)
                                if order.status() == OrderStatus::Canceled
                                    && canceled.causation_id.is_none_or(|id| id == *command_id) =>
                            {
                                (CancelBatchStatus::Canceled, None)
                            }
                            _ if order.status() == OrderStatus::Canceled => return,
                            _ => {
                                let reason = event.message().map_or_else(
                                    || {
                                        format!(
                                            "Order {} before cancellation completed",
                                            order.status().as_ref().to_ascii_lowercase()
                                        )
                                    },
                                    |m| m.to_string(),
                                );
                                (CancelBatchStatus::Rejected, Some(reason))
                            }
                        }
                    }
                    _ => return,
                };
                if let Some((_, tx)) = pending.remove(&cid) {
                    let _ = tx.send(outcome);
                }
            });

            msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
            let _sub = OrderEventSubscription(handler);
            let deadline = tokio::time::Instant::now() + CANCEL_BATCH_CONFIRM_TIMEOUT;

            for (inst_id, cancels) in cancels_by_inst {
                for chunk in cancels.chunks(MAX_NATIVE_CANCEL_ORDERS) {
                    let command = TradingCommand::CancelOrders(BatchCancelOrders::new(
                        self.ctx.trader_id,
                        None,
                        StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                        inst_id,
                        chunk.to_vec(),
                        UUID4::new(),
                        now,
                        None,
                        None,
                    ));
                    msgbus::send_trading_command(
                        MessagingSwitchboard::exec_engine_queue_execute(),
                        command,
                    );
                }
            }

            for (orig_order, rx) in receivers {
                let cid = orig_order.client_order_id();
                let (status, msg) = match tokio::time::timeout_at(deadline, rx).await {
                    Ok(Ok(outcome)) => outcome,
                    _ => {
                        let already_closed = self
                            .ctx
                            .cache
                            .borrow()
                            .order(&cid)
                            .is_some_and(|o| o.is_closed());
                        if already_closed {
                            (CancelBatchStatus::Canceled, None)
                        } else {
                            (
                                CancelBatchStatus::Unknown,
                                Some("Cancel confirmation timed out".to_owned()),
                            )
                        }
                    }
                };

                // Inspect post-cancel Cache state for exact filled_qty and terminal status.
                let (final_status, final_filled, is_closed, venue_oid) = {
                    let cache = self.ctx.cache.borrow();
                    if let Some(o) = cache.order(&cid) {
                        (
                            o.status().to_string(),
                            o.filled_qty().as_decimal(),
                            o.is_closed(),
                            o.venue_order_id().map(|v| v.to_string()),
                        )
                    } else {
                        (
                            format!("{status:?}").to_ascii_uppercase(),
                            orig_order.filled_qty().as_decimal(),
                            status == CancelBatchStatus::Canceled,
                            orig_order.venue_order_id().map(|v| v.to_string()),
                        )
                    }
                };

                if is_closed && let Some(db) = &self.ctx.intent_db {
                    let _ = db.remove_order_intent(&cid);
                }

                if !is_closed {
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Order {cid} on {} failed to reach terminal cancel state ({final_status}): {}",
                            orig_order.instrument_id(),
                            msg.as_deref().unwrap_or("still open")
                        ),
                    );
                }

                let cloid = is_velo_owned_order(&orig_order, velo_cids, velo_cloids)
                    .then(|| derive_cloid_hex(cid));

                upsert_order_summary(
                    &mut report.canceled_orders,
                    NukeOrderSummary {
                        instrument: orig_order.instrument_id().to_string(),
                        client_order_id: Some(cid.to_string()),
                        venue_order_id: venue_oid.clone(),
                        cloid,
                        side: orig_order.order_side().to_string(),
                        quantity: orig_order.quantity().as_decimal(),
                        filled_qty: final_filled,
                        status: final_status,
                        message: msg,
                    },
                );

                if final_filled > Decimal::ZERO {
                    upsert_reconciled_fill(
                        &mut report.reconciled_fills,
                        NukeReconciledFill {
                            instrument: orig_order.instrument_id().to_string(),
                            client_order_id: cid.to_string(),
                            venue_order_id: venue_oid,
                            side: orig_order.order_side().to_string(),
                            filled_qty: final_filled,
                            total_qty: orig_order.quantity().as_decimal(),
                        },
                    );
                }
            }
        }

        // Also inspect authoritative live venue open orders directly (catching external orders
        // placed after startup reconciliation or any order missing from local Cache). Uses the
        // emergency best-effort-with-coverage-diagnostics query so reachable default/known DEX
        // orders are ALWAYS canceled even when full DEX discovery (e.g. `allPerpMetas`) fails,
        // while preserving every coverage error in `failure_reasons`.
        match self
            .fetch_authoritative_open_orders_if_live(instrument_scope)
            .await
        {
            Some(Ok(snapshot)) => {
                let ext = self.ctx.extension(None);
                for vo in snapshot.orders {
                    if handled_venue_oids.contains(&vo.venue_order_id) {
                        continue;
                    }
                    let is_velo = is_velo_owned_venue_order(&vo, velo_cids, velo_cloids);
                    if report.force_close_all || is_velo {
                        let inst = {
                            let cache = self.ctx.cache.borrow();
                            cache.instrument(&vo.instrument_id).cloned()
                        };
                        match (ext.as_ref(), inst.as_ref()) {
                            (Some(ext), Some(inst)) => {
                                match timeout(
                                    VENUE_QUERY_TIMEOUT,
                                    ext.cancel_venue_order(inst, &vo.venue_order_id),
                                )
                                .await
                                {
                                    Ok(Ok(())) => {
                                        upsert_order_summary(
                                            &mut report.canceled_orders,
                                            NukeOrderSummary {
                                                instrument: vo.instrument_id.to_string(),
                                                client_order_id: None,
                                                venue_order_id: Some(vo.venue_order_id),
                                                cloid: vo.cloid,
                                                side: vo.side.to_string(),
                                                quantity: vo.quantity,
                                                filled_qty: vo.filled_qty,
                                                status: "CANCELED".into(),
                                                message: None,
                                            },
                                        );
                                    }
                                    Ok(Err(err)) => {
                                        push_unique(
                                            &mut report.failure_reasons,
                                            format!(
                                                "Failed to cancel uncached venue open order {} on {}: {err}",
                                                vo.venue_order_id, vo.instrument_id
                                            ),
                                        );
                                        upsert_order_summary(
                                            &mut report.canceled_orders,
                                            NukeOrderSummary {
                                                instrument: vo.instrument_id.to_string(),
                                                client_order_id: None,
                                                venue_order_id: Some(vo.venue_order_id),
                                                cloid: vo.cloid,
                                                side: vo.side.to_string(),
                                                quantity: vo.quantity,
                                                filled_qty: vo.filled_qty,
                                                status: "FAILED".into(),
                                                message: Some(err.to_string()),
                                            },
                                        );
                                    }
                                    Err(_) => {
                                        push_unique(
                                            &mut report.failure_reasons,
                                            format!(
                                                "Timed out canceling uncached venue open order {} on {}",
                                                vo.venue_order_id, vo.instrument_id
                                            ),
                                        );
                                        upsert_order_summary(
                                            &mut report.canceled_orders,
                                            NukeOrderSummary {
                                                instrument: vo.instrument_id.to_string(),
                                                client_order_id: None,
                                                venue_order_id: Some(vo.venue_order_id),
                                                cloid: vo.cloid,
                                                side: vo.side.to_string(),
                                                quantity: vo.quantity,
                                                filled_qty: vo.filled_qty,
                                                status: "UNKNOWN".into(),
                                                message: Some(
                                                    "Cancel confirmation timed out".into(),
                                                ),
                                            },
                                        );
                                    }
                                }
                            }
                            _ => {
                                push_unique(
                                    &mut report.failure_reasons,
                                    format!(
                                        "Cannot cancel uncached venue open order {} on {}: instrument not loaded in Cache",
                                        vo.venue_order_id, vo.instrument_id
                                    ),
                                );
                            }
                        }
                    } else {
                        upsert_order_summary(
                            &mut report.external_orders_untouched,
                            NukeOrderSummary {
                                instrument: vo.instrument_id.to_string(),
                                client_order_id: None,
                                venue_order_id: Some(vo.venue_order_id),
                                cloid: vo.cloid,
                                side: vo.side.to_string(),
                                quantity: vo.quantity,
                                filled_qty: vo.filled_qty,
                                status: "OPEN".into(),
                                message: Some(
                                    "Uncached external open order left untouched in conservative mode"
                                        .into(),
                                ),
                            },
                        );
                    }
                }
                for coverage_err in snapshot.coverage_errors {
                    push_unique(&mut report.failure_reasons, coverage_err);
                }
            }
            Some(Err(err)) => {
                push_unique(&mut report.failure_reasons, err);
            }
            None => {}
        }

        // Also cancel active native TWAPs in live mode.
        if self.ctx.live_execution_enabled
            && let Some(ext) = self.ctx.extension(None)
        {
            let instruments = self.scoped_venue_instruments(instrument_scope);
            match self
                .fetch_authoritative_twaps_if_live(instrument_scope)
                .await
            {
                Some(Ok(twaps)) => {
                    let known_ids: HashSet<String> = match self.ctx.intent_db.clone() {
                        Some(db) => {
                            let _guard = self.ctx.enter_blocking_db_op();
                            match tokio::task::spawn_blocking(move || {
                                db.known_native_venue_order_ids()
                            })
                            .await
                            {
                                Ok(Ok(ids)) => ids,
                                Ok(Err(err)) => {
                                    push_unique(
                                        &mut report.failure_reasons,
                                        format!(
                                            "Failed to read native_order_attempts journal during canceling: {err}"
                                        ),
                                    );
                                    HashSet::new()
                                }
                                Err(join_err) => {
                                    push_unique(
                                        &mut report.failure_reasons,
                                        format!(
                                            "Failed to read native_order_attempts journal during canceling (task failed): {join_err}"
                                        ),
                                    );
                                    HashSet::new()
                                }
                            }
                        }
                        None => HashSet::new(),
                    };

                    for twap in reduce_latest_twap_states(twaps) {
                        if is_terminal_twap_status(twap.status) {
                            continue;
                        }
                        if twap.status == VenueTwapStatus::Unknown {
                            let twap_label = twap
                                .twap_id
                                .map_or_else(|| "missing-id".to_owned(), |id| id.to_string());
                            push_unique(
                                &mut report.failure_reasons,
                                format!(
                                    "Native TWAP {twap_label} on {} has unresolved/unknown status; refusing to assume terminal",
                                    twap.instrument_id
                                ),
                            );
                            if !report.force_close_all {
                                upsert_order_summary(
                                    &mut report.external_orders_untouched,
                                    NukeOrderSummary {
                                        instrument: twap.instrument_id.to_string(),
                                        client_order_id: None,
                                        venue_order_id: Some(format!("twap:{twap_label}")),
                                        cloid: None,
                                        side: twap.side.to_string(),
                                        quantity: twap.quantity.as_decimal(),
                                        filled_qty: twap.executed_qty.as_decimal(),
                                        status: "TWAP_UNKNOWN".into(),
                                        message: Some(
                                            "Native TWAP with unrecognized status halted fail-closed"
                                                .into(),
                                        ),
                                    },
                                );
                            }
                            continue;
                        }
                        let Some(twap_id) = twap.twap_id else {
                            push_unique(
                                &mut report.failure_reasons,
                                format!(
                                    "Non-terminal native TWAP ({:?}) on {} is missing twap_id and cannot be canceled safely",
                                    twap.status, twap.instrument_id
                                ),
                            );
                            continue;
                        };
                        let is_velo_twap = known_ids.contains(&twap_id.to_string());
                        if report.force_close_all || is_velo_twap {
                            let Some(inst) =
                                instruments.iter().find(|i| i.id() == twap.instrument_id)
                            else {
                                push_unique(
                                    &mut report.failure_reasons,
                                    format!(
                                        "Cannot cancel active native TWAP {twap_id} on {}: instrument not loaded in Cache",
                                        twap.instrument_id
                                    ),
                                );
                                continue;
                            };
                            match timeout(
                                VENUE_QUERY_TIMEOUT,
                                ext.cancel_native_twap(inst, twap_id),
                            )
                            .await
                            {
                                Ok(Ok(())) => {
                                    self.ctx
                                        .risk_gate
                                        .mark_native_twap_cancel_requested(twap_id);
                                    upsert_order_summary(
                                        &mut report.canceled_orders,
                                        NukeOrderSummary {
                                            instrument: twap.instrument_id.to_string(),
                                            client_order_id: Some(format!("TWAP-{twap_id}")),
                                            venue_order_id: Some(twap_id.to_string()),
                                            cloid: None,
                                            side: twap.side.to_string(),
                                            quantity: twap.quantity.as_decimal(),
                                            filled_qty: twap.executed_qty.as_decimal(),
                                            status: "TWAP_CANCEL_REQUESTED".into(),
                                            message: None,
                                        },
                                    );
                                }
                                Ok(Err(err)) => {
                                    push_unique(
                                        &mut report.failure_reasons,
                                        format!("Failed to cancel active TWAP {twap_id}: {err}"),
                                    );
                                }
                                Err(_) => {
                                    push_unique(
                                        &mut report.failure_reasons,
                                        format!("Timed out canceling active TWAP {twap_id}"),
                                    );
                                }
                            }
                        } else {
                            let status_label = match twap.status {
                                VenueTwapStatus::WaitingForTrigger => "TWAP_WAITING_FOR_TRIGGER",
                                _ => "TWAP_ACTIVE",
                            };
                            upsert_order_summary(
                                &mut report.external_orders_untouched,
                                NukeOrderSummary {
                                    instrument: twap.instrument_id.to_string(),
                                    client_order_id: None,
                                    venue_order_id: Some(format!("twap:{twap_id}")),
                                    cloid: None,
                                    side: twap.side.to_string(),
                                    quantity: twap.quantity.as_decimal(),
                                    filled_qty: twap.executed_qty.as_decimal(),
                                    status: status_label.into(),
                                    message: Some(
                                        "External native TWAP left untouched in conservative mode"
                                            .into(),
                                    ),
                                },
                            );
                        }
                    }
                }
                Some(Err(err)) => {
                    push_unique(&mut report.failure_reasons, err);
                }
                None => {}
            }
        }
    }

    fn reconcile_fills_into_report(
        &self,
        report: &mut NukeReport,
        instrument_scope: Option<InstrumentId>,
        velo_cids: &HashSet<ClientOrderId>,
        velo_cloids: &HashSet<String>,
    ) {
        let cache = self.ctx.cache.borrow();
        // Refresh filled quantities for every order we canceled or touched during nuke.
        for item in &mut report.canceled_orders {
            let Some(cid_str) = item.client_order_id.as_deref() else {
                continue;
            };
            let cid = ClientOrderId::from(cid_str);
            if let Some(order) = cache.order(&cid) {
                let filled = order.filled_qty().as_decimal();
                item.filled_qty = filled;
                item.status = order.status().to_string();
                if filled > Decimal::ZERO {
                    upsert_reconciled_fill(
                        &mut report.reconciled_fills,
                        NukeReconciledFill {
                            instrument: order.instrument_id().to_string(),
                            client_order_id: cid.to_string(),
                            venue_order_id: order.venue_order_id().map(|v| v.to_string()),
                            side: order.order_side().to_string(),
                            filled_qty: filled,
                            total_qty: order.quantity().as_decimal(),
                        },
                    );
                }
            }
        }

        // Also capture any Velo-owned filled orders on open positions in scope.
        for pos in cache.positions_open(None, instrument_scope.as_ref(), None, None, None) {
            for fill in &pos.events {
                let cid = fill.client_order_id;
                let is_velo = velo_cids.contains(&cid)
                    || velo_cloids.contains(&cid.as_str().to_ascii_lowercase())
                    || velo_cloids.contains(&derive_cloid_hex(cid).to_ascii_lowercase())
                    || cid.as_str().starts_with("VELO-");
                if is_velo && let Some(order) = cache.order(&cid) {
                    let filled = order.filled_qty().as_decimal();
                    if filled > Decimal::ZERO {
                        upsert_reconciled_fill(
                            &mut report.reconciled_fills,
                            NukeReconciledFill {
                                instrument: order.instrument_id().to_string(),
                                client_order_id: cid.to_string(),
                                venue_order_id: order.venue_order_id().map(|v| v.to_string()),
                                side: order.order_side().to_string(),
                                filled_qty: filled,
                                total_qty: order.quantity().as_decimal(),
                            },
                        );
                    }
                }
            }
        }
    }

    /// Evaluates conservative isolation rules (`force_close_all == false`).
    ///
    /// Returns `true` when external open orders, unattributed/external positions, or unknown
    /// pending native intents require halting in `HaltedForManualReview` without sending blind
    /// account-wide close orders.
    async fn evaluate_conservative_guard(
        &self,
        report: &mut NukeReport,
        instrument_scope: Option<InstrumentId>,
        velo_cids: &HashSet<ClientOrderId>,
        velo_cloids: &HashSet<String>,
        venue_snapshot: Option<&VenuePositionSnapshot>,
    ) -> bool {
        let mut should_halt = false;

        if !report.external_orders_untouched.is_empty() {
            should_halt = true;
            push_unique(
                &mut report.failure_reasons,
                format!(
                    "Conservative mode: {} external open order(s) detected and left untouched; refusing blind account-wide close without --force-close-all",
                    report.external_orders_untouched.len()
                ),
            );
        }

        // Inspect all open positions in Cache and verify strict Velo attribution.
        let mut cache_residuals = Vec::new();
        let mut cache_signed_by_inst: HashMap<InstrumentId, Decimal> = HashMap::new();
        {
            let cache = self.ctx.cache.borrow();
            for pos in cache.positions_open(None, instrument_scope.as_ref(), None, None, None) {
                let qty = pos.quantity.as_decimal().abs();
                if qty.is_zero() {
                    continue;
                }
                let signed = match pos.side {
                    PositionSide::Short => -qty,
                    _ => qty,
                };
                *cache_signed_by_inst.entry(pos.instrument_id).or_default() += signed;

                let attributed = is_velo_attributed_position(&pos, &cache, velo_cids, velo_cloids);
                if !attributed {
                    should_halt = true;
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Conservative mode: unattributed or external position ({} {}) on {}; refusing blind close without --force-close-all",
                            pos.side, qty, pos.instrument_id
                        ),
                    );
                }
                cache_residuals.push(NukeResidualPosition {
                    instrument: pos.instrument_id.to_string(),
                    side: pos.side.to_string(),
                    quantity: qty,
                    unattributed: !attributed,
                });
            }
        }

        // Cross-check authoritative venue snapshot for any external/untracked position.
        if let Some(snap) = venue_snapshot {
            for detail in &snap.positions {
                let inst_id = detail.position.instrument_id;
                if instrument_scope.is_some_and(|scope| scope != inst_id) {
                    continue;
                }
                let venue_qty = detail.position.quantity.as_decimal().abs();
                if venue_qty.is_zero() {
                    continue;
                }
                let venue_signed = match detail.position.position_side {
                    PositionSide::Short => -venue_qty,
                    _ => venue_qty,
                };
                let cache_signed = cache_signed_by_inst
                    .get(&inst_id)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                if venue_signed != cache_signed {
                    should_halt = true;
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Conservative mode: venue position ({venue_signed}) diverges from local Cache ({cache_signed}) on {inst_id}; manual review required"
                        ),
                    );
                    if !cache_residuals
                        .iter()
                        .any(|r| r.instrument == inst_id.to_string())
                    {
                        cache_residuals.push(NukeResidualPosition {
                            instrument: inst_id.to_string(),
                            side: detail.position.position_side.to_string(),
                            quantity: venue_qty,
                            unattributed: true,
                        });
                    }
                }
            }
        }

        // Check unconfirmed native attempts (OutcomeUnknown TWAPs), scoped cleanly while
        // retaining account-wide unknown intents (`instrument == None`) fail-closed and
        // failing closed on any journal read error.
        let scoped_pending = match self.ctx.try_pending_orders_async().await {
            Ok(pending) => filter_pending_intents_for_scope(pending.orders, instrument_scope),
            Err(err) => {
                should_halt = true;
                push_unique(&mut report.failure_reasons, err);
                Vec::new()
            }
        };
        let has_unknown_native = scoped_pending.iter().any(|o| o.cloid.is_none());
        if has_unknown_native {
            should_halt = true;
            push_unique(
                &mut report.failure_reasons,
                "Conservative mode: unconfirmed OutcomeUnknown native order attempt(s) exist; resolve before blind closing"
                    .to_owned(),
            );
        }

        // Fail-closed in conservative mode whenever authoritative venue queries or intent
        // journal reads failed during earlier phases.
        if !report.failure_reasons.is_empty() {
            should_halt = true;
        }

        if should_halt {
            report.residual_positions = cache_residuals;
            report.pending_intents = scoped_pending;
        }
        should_halt
    }

    async fn execute_reducing_phase(
        &self,
        report: &mut NukeReport,
        instrument_scope: Option<InstrumentId>,
        venue_snapshot: Option<&VenuePositionSnapshot>,
    ) {
        // Compute exact post-cancel net positions per instrument.
        let targets: Vec<(InstrumentAny, OrderSide, Decimal)> = {
            let cache = self.ctx.cache.borrow();
            let mut open_order_insts: HashSet<InstrumentId> = HashSet::new();
            for o in cache.orders_open(
                None,
                instrument_scope.as_ref(),
                None,
                Some(&self.ctx.account_id),
                None,
            ) {
                open_order_insts.insert(o.instrument_id());
            }

            let mut net_by_inst: HashMap<InstrumentId, Decimal> = HashMap::new();
            for pos in cache.positions_open(None, instrument_scope.as_ref(), None, None, None) {
                let qty = pos.quantity.as_decimal().abs();
                if qty.is_zero() {
                    continue;
                }
                let signed = match pos.side {
                    PositionSide::Short => -qty,
                    _ => qty,
                };
                *net_by_inst.entry(pos.instrument_id).or_default() += signed;
            }

            // In `--force-close-all` live mode, reconcile `net_by_inst` against the authoritative
            // venue snapshot when complete (`failed_clearinghouses.is_empty()`), overriding stale
            // Cache quantities and zeroing out Cache entries that are flat on the venue.
            if report.force_close_all
                && let Some(snap) = venue_snapshot
            {
                let mut venue_signed_by_inst: HashMap<InstrumentId, Decimal> = HashMap::new();
                for detail in &snap.positions {
                    let inst_id = detail.position.instrument_id;
                    if instrument_scope.is_some_and(|scope| scope != inst_id) {
                        continue;
                    }
                    let venue_qty = detail.position.quantity.as_decimal().abs();
                    if venue_qty.is_zero() {
                        continue;
                    }
                    let venue_signed = match detail.position.position_side {
                        PositionSide::Short => -venue_qty,
                        _ => venue_qty,
                    };
                    *venue_signed_by_inst.entry(inst_id).or_default() += venue_signed;
                }

                if snap.failed_clearinghouses.is_empty() {
                    if !snap.covered_instruments.is_empty() {
                        for &inst_id in &snap.covered_instruments {
                            if instrument_scope.is_some_and(|scope| scope != inst_id) {
                                continue;
                            }
                            if let Some(&venue_signed) = venue_signed_by_inst.get(&inst_id) {
                                net_by_inst.insert(inst_id, venue_signed);
                            } else {
                                net_by_inst.remove(&inst_id);
                            }
                        }
                    } else {
                        net_by_inst.clear();
                    }
                    for (inst_id, venue_signed) in venue_signed_by_inst {
                        net_by_inst.insert(inst_id, venue_signed);
                    }
                } else {
                    for (inst_id, venue_signed) in venue_signed_by_inst {
                        net_by_inst.insert(inst_id, venue_signed);
                    }
                }
            }

            let mut out = Vec::new();
            let mut sorted_ids: Vec<InstrumentId> = net_by_inst.keys().copied().collect();
            sorted_ids.sort();
            for inst_id in sorted_ids {
                let signed = net_by_inst[&inst_id];
                if signed.is_zero() {
                    continue;
                }
                if open_order_insts.contains(&inst_id) {
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Skipping reduce-only close on {inst_id}: open order(s) still remain after canceling"
                        ),
                    );
                    continue;
                }
                let Some(inst) = cache.instrument(&inst_id).cloned() else {
                    push_unique(
                        &mut report.failure_reasons,
                        format!("Instrument {inst_id} not loaded in Cache for reduce-only close"),
                    );
                    continue;
                };
                let pos_side = if signed.is_sign_negative() {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                out.push((inst, pos_side, signed.abs()));
            }
            out
        };

        for (idx, (inst, pos_side, net_qty)) in targets.into_iter().enumerate() {
            let action_id = format!(
                "{}-close-{}-{}",
                report.task_id,
                inst.raw_symbol(),
                report.close_attempts.len() + idx + 1
            );
            let close_side = match pos_side {
                OrderSide::Buy => OrderSide::Sell,
                _ => OrderSide::Buy,
            };

            let quote = self.ctx.query_quote(&inst).await.ok();
            let mark_price = if quote.is_none() {
                if let Some(ext) = self.ctx.extension(Some(inst.id().venue)) {
                    timeout(VENUE_QUERY_TIMEOUT, ext.query_mark_price(&inst))
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .flatten()
                } else {
                    None
                }
            } else {
                None
            };

            let close_cmd = CompiledCommand {
                account_scope: false,
                action: Action::Close { amount: None },
                instrument: Some(inst.id().to_string()),
                condition: None,
                dependencies: vec![],
                required_capabilities: vec![],
                edge: false,
                reduce_only: true,
            };
            let plan_ctx = PlanContext {
                trader_id: self.ctx.trader_id,
                strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                instrument: &inst,
                quote,
                mark_price,
                available_quote_balance: None,
                open_position_qty: Some((pos_side, net_qty)),
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            };

            let (order, params, risk) = match OrderPlanner::plan(&close_cmd, &plan_ctx) {
                Ok(PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                }) => (order, params, risk),
                Ok(_) => {
                    let msg = "Unexpected close plan shape".to_owned();
                    push_unique(&mut report.failure_reasons, format!("{}: {msg}", inst.id()));
                    report.close_attempts.push(NukeCloseAttempt {
                        instrument: inst.id().to_string(),
                        action_id,
                        side: close_side.to_string(),
                        requested_qty: net_qty,
                        filled_qty: Decimal::ZERO,
                        status: "FAILED".into(),
                        venue_order_id: None,
                        message: Some(msg),
                    });
                    continue;
                }
                Err(err) => {
                    push_unique(
                        &mut report.failure_reasons,
                        format!("Failed to plan reduce-only close for {}: {err}", inst.id()),
                    );
                    report.close_attempts.push(NukeCloseAttempt {
                        instrument: inst.id().to_string(),
                        action_id,
                        side: close_side.to_string(),
                        requested_qty: net_qty,
                        filled_qty: Decimal::ZERO,
                        status: "FAILED".into(),
                        venue_order_id: None,
                        message: Some(err.to_string()),
                    });
                    continue;
                }
            };

            // Enforce per-leg submit rate quota (reduce_only bypasses pause/exposure limits).
            let gate_res = {
                let cache = self.ctx.cache.borrow();
                self.ctx.risk_gate.admit_with_leg_count(&cache, &risk, 1)
            };
            if let Err(err) = gate_res {
                push_unique(
                    &mut report.failure_reasons,
                    format!("Reduce-only close denied on {}: {err}", inst.id()),
                );
                report.close_attempts.push(NukeCloseAttempt {
                    instrument: inst.id().to_string(),
                    action_id,
                    side: close_side.to_string(),
                    requested_qty: net_qty,
                    filled_qty: Decimal::ZERO,
                    status: "DENIED".into(),
                    venue_order_id: None,
                    message: Some(err.to_string()),
                });
                continue;
            }

            let attempt = self
                .submit_and_await_terminal_close(
                    order,
                    params,
                    action_id,
                    close_side,
                    net_qty,
                    report.force_close_all,
                )
                .await;
            if attempt.filled_qty < attempt.requested_qty {
                push_unique(
                    &mut report.failure_reasons,
                    format!(
                        "Reduce-only close on {} filled {} of requested {} ({})",
                        attempt.instrument,
                        attempt.filled_qty,
                        attempt.requested_qty,
                        attempt.status
                    ),
                );
            }
            report.close_attempts.push(attempt);
            let _ = self.persist_report(report).await;
        }
    }

    /// Submits a `reduce-only` close order via `VeloManualDesk` and awaits its terminal
    /// lifecycle state (`Filled`, `Canceled`, `Expired`, `Rejected`, or `Denied`) so partial
    /// IOC fills are observed accurately before verification.
    async fn submit_and_await_terminal_close(
        &self,
        order: OrderAny,
        params: Option<nautilus_core::Params>,
        action_id: String,
        close_side: OrderSide,
        requested_qty: Decimal,
        force_close_all: bool,
    ) -> NukeCloseAttempt {
        let cid = order.client_order_id();
        let inst_str = order.instrument_id().to_string();

        let (term_tx, term_rx) = oneshot::channel::<()>();
        let term_tx = RefCell::new(Some(term_tx));
        let cache_rc = Rc::clone(&self.ctx.cache);
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            if event.client_order_id() != cid {
                return;
            }
            let closed = cache_rc.borrow().order(&cid).is_some_and(|o| o.is_closed());
            if closed && let Some(tx) = term_tx.borrow_mut().take() {
                let _ = tx.send(());
            }
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
        let _sub = OrderEventSubscription(handler);

        // In `--force-close-all` mode, the authoritative venue position may exceed Nautilus's
        // stale local Cache position (e.g., after an unobserved external fill). Nautilus's
        // `RiskEngine` in `TradingState::Reducing` denies any reduce-only order whose quantity
        // exceeds the stale local Cache position when the async runner processes `SubmitOrder`.
        // Because `opening_gate` is closed, `risk_gate.paused == true`, `nuke_in_progress == true`,
        // all strategy participants are already frozen, and the order itself carries
        // `reduce_only = true` on the wire, we hold an RAII guard that temporarily sets
        // `RiskEngine` to `Active` only while this reduce-only close order is dispatched and
        // unconditionally restores `TradingState::Reducing` on drop.
        struct RestoreReducingGuard<'a> {
            risk_engine: &'a RefCell<nautilus_risk::engine::RiskEngine>,
            restore: bool,
        }
        impl Drop for RestoreReducingGuard<'_> {
            fn drop(&mut self) {
                if self.restore {
                    self.risk_engine
                        .borrow_mut()
                        .set_trading_state(TradingState::Reducing);
                }
            }
        }
        let cache_abs_qty: Decimal = {
            let cache = self.ctx.cache.borrow();
            let inst_id = order.instrument_id();
            cache
                .positions_open(None, Some(&inst_id), None, None, None)
                .into_iter()
                .map(|p| p.quantity.as_decimal().abs())
                .fold(Decimal::ZERO, |a, b| a + b)
        };
        let restore_reducing = force_close_all
            && requested_qty > cache_abs_qty
            && self.ctx.risk_engine.borrow().trading_state() == TradingState::Reducing;
        if restore_reducing {
            self.ctx
                .risk_engine
                .borrow_mut()
                .set_trading_state(TradingState::Active);
        }
        let _restore_reducing_guard = RestoreReducingGuard {
            risk_engine: self.ctx.risk_engine.as_ref(),
            restore: restore_reducing,
        };

        let manual_rx = match self.ctx.submit_via_manual_desk(order, params) {
            Ok(rx) => rx,
            Err(err) => {
                return NukeCloseAttempt {
                    instrument: inst_str,
                    action_id,
                    side: close_side.to_string(),
                    requested_qty,
                    filled_qty: Decimal::ZERO,
                    status: "SUBMIT_FAILED".into(),
                    venue_order_id: None,
                    message: Some(err.to_string()),
                };
            }
        };

        let deadline = tokio::time::Instant::now() + CLOSE_CONFIRM_TIMEOUT;
        let mut early_error: Option<(String, String)> = None;

        // First check if already closed synchronously on submission.
        let already_closed = self
            .ctx
            .cache
            .borrow()
            .order(&cid)
            .is_some_and(|o| o.is_closed());

        if !already_closed {
            tokio::pin!(term_rx);
            tokio::pin!(manual_rx);
            let mut manual_done = false;
            loop {
                tokio::select! {
                    biased;
                    res = tokio::time::timeout_at(deadline, &mut term_rx) => {
                        if res.is_err() {
                            early_error = Some((
                                "UNKNOWN".into(),
                                "Close order timed out awaiting terminal state".into(),
                            ));
                        }
                        break;
                    }
                    res = &mut manual_rx, if !manual_done => {
                        manual_done = true;
                        match res {
                            Ok(ManualOrderAck::Denied { reason, .. }) => {
                                let cmd_err = denial_reason_to_cmd(&reason);
                                early_error = Some(("DENIED".into(), cmd_err.to_string()));
                                break;
                            }
                            Ok(ManualOrderAck::Rejected { reason, .. }) => {
                                early_error = Some(("REJECTED".into(), reason));
                                break;
                            }
                            Ok(ManualOrderAck::Filled { .. } | ManualOrderAck::Canceled { .. }) => {
                                if self.ctx.cache.borrow().order(&cid).is_some_and(|o| o.is_closed()) {
                                    break;
                                }
                            }
                            Ok(ManualOrderAck::Accepted { .. }) => {
                                // Wait for terminal Fill / Cancel of the IOC close order.
                            }
                            Err(_) => {
                                if self.ctx.cache.borrow().order(&cid).is_some_and(|o| o.is_closed()) {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        // Read final ground-truth state from Cache.
        let cache = self.ctx.cache.borrow();
        if let Some(o) = cache.order(&cid) {
            let filled = o.filled_qty().as_decimal();
            let status = if o.status() == OrderStatus::Canceled && filled > Decimal::ZERO {
                "PARTIALLY_FILLED_CANCELED".to_owned()
            } else {
                o.status().to_string()
            };
            let message = early_error.map(|(_, m)| m).or_else(|| {
                if filled < requested_qty {
                    Some(format!(
                        "Partial or zero close fill: filled {filled} of {requested_qty}"
                    ))
                } else {
                    None
                }
            });
            NukeCloseAttempt {
                instrument: inst_str,
                action_id,
                side: close_side.to_string(),
                requested_qty,
                filled_qty: filled,
                status,
                venue_order_id: o.venue_order_id().map(|v| v.to_string()),
                message,
            }
        } else {
            let (status, message) = early_error.unwrap_or_else(|| {
                (
                    "UNKNOWN".into(),
                    "Close order state unavailable in Cache".into(),
                )
            });
            NukeCloseAttempt {
                instrument: inst_str,
                action_id,
                side: close_side.to_string(),
                requested_qty,
                filled_qty: Decimal::ZERO,
                status,
                venue_order_id: None,
                message: Some(message),
            }
        }
    }

    async fn execute_verifying_phase(
        &self,
        report: &mut NukeReport,
        instrument_scope: Option<InstrumentId>,
        velo_cids: &HashSet<ClientOrderId>,
        velo_cloids: &HashSet<String>,
    ) {
        tokio::task::yield_now().await;
        if let Some(db) = self.ctx.intent_db.clone() {
            let flush_res = {
                let _guard = self.ctx.enter_blocking_db_op();
                tokio::task::spawn_blocking(move || db.flush_writes()).await
            };
            match flush_res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    push_unique(
                        &mut report.failure_reasons,
                        format!("Verification failed: intent journal flush failed: {err}"),
                    );
                }
                Err(join_err) => {
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Verification failed: intent journal flush task failed: {join_err}"
                        ),
                    );
                }
            }
        }

        // 1. Verify fail-closed latch is still active.
        let latched = self.ctx.risk_gate.settings().paused;
        report.latched = latched;
        if !latched {
            push_unique(
                &mut report.failure_reasons,
                "Account pause latch is not engaged during verification".to_owned(),
            );
        }

        // 2. Check for any remaining open orders in Cache AND authoritatively on the live venue
        //    (plus active native TWAPs on the live venue).
        let mut remaining_open_orders = 0usize;
        let mut cache_seen_venue_oids: HashSet<String> = HashSet::new();
        {
            let cache = self.ctx.cache.borrow();
            for order in cache.orders_open(
                None,
                instrument_scope.as_ref(),
                None,
                Some(&self.ctx.account_id),
                None,
            ) {
                remaining_open_orders += 1;
                if let Some(vid) = order.venue_order_id() {
                    cache_seen_venue_oids.insert(vid.to_string());
                }
                let is_velo = is_velo_owned_order(&order, velo_cids, velo_cloids);
                if !is_velo {
                    upsert_order_summary(
                        &mut report.external_orders_untouched,
                        NukeOrderSummary {
                            instrument: order.instrument_id().to_string(),
                            client_order_id: Some(order.client_order_id().to_string()),
                            venue_order_id: order.venue_order_id().map(|v| v.to_string()),
                            cloid: None,
                            side: order.order_side().to_string(),
                            quantity: order.quantity().as_decimal(),
                            filled_qty: order.filled_qty().as_decimal(),
                            status: order.status().to_string(),
                            message: Some("Open order still present during verification".into()),
                        },
                    );
                }
                push_unique(
                    &mut report.failure_reasons,
                    format!(
                        "Open order {} still active on {} during verification",
                        order.client_order_id(),
                        order.instrument_id()
                    ),
                );
            }
        }

        match self
            .fetch_authoritative_open_orders_if_live(instrument_scope)
            .await
        {
            Some(Ok(snapshot)) => {
                for vo in snapshot.orders {
                    if cache_seen_venue_oids.contains(&vo.venue_order_id) {
                        continue;
                    }
                    remaining_open_orders += 1;
                    let is_velo = is_velo_owned_venue_order(&vo, velo_cids, velo_cloids);
                    if !is_velo {
                        upsert_order_summary(
                            &mut report.external_orders_untouched,
                            NukeOrderSummary {
                                instrument: vo.instrument_id.to_string(),
                                client_order_id: None,
                                venue_order_id: Some(vo.venue_order_id.clone()),
                                cloid: vo.cloid.clone(),
                                side: vo.side.to_string(),
                                quantity: vo.quantity,
                                filled_qty: vo.filled_qty,
                                status: "OPEN".into(),
                                message: Some(
                                    "Open order still present on venue during verification".into(),
                                ),
                            },
                        );
                    }
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Venue open order {} still active on {} during verification",
                            vo.venue_order_id, vo.instrument_id
                        ),
                    );
                }
                for coverage_err in snapshot.coverage_errors {
                    push_unique(
                        &mut report.failure_reasons,
                        format!("Verification failed: {coverage_err}"),
                    );
                }
            }
            Some(Err(err)) => {
                push_unique(
                    &mut report.failure_reasons,
                    format!("Verification failed: {err}"),
                );
            }
            None => {}
        }

        match self
            .fetch_authoritative_twaps_if_live(instrument_scope)
            .await
        {
            Some(Ok(twaps)) => {
                for twap in reduce_latest_twap_states(twaps) {
                    if is_terminal_twap_status(twap.status) {
                        continue;
                    }
                    remaining_open_orders += 1;
                    let twap_label = twap
                        .twap_id
                        .map_or_else(|| "missing-id".to_owned(), |id| id.to_string());
                    let reason = match twap.status {
                        VenueTwapStatus::WaitingForTrigger => format!(
                            "Trigger-waiting native TWAP {} still queued on {} during verification",
                            twap_label, twap.instrument_id
                        ),
                        VenueTwapStatus::Unknown => format!(
                            "Unresolved native TWAP {} with unknown status on {} during verification",
                            twap_label, twap.instrument_id
                        ),
                        _ => format!(
                            "Active native TWAP {} still running on {} during verification",
                            twap_label, twap.instrument_id
                        ),
                    };
                    push_unique(&mut report.failure_reasons, reason);
                }
            }
            Some(Err(err)) => {
                push_unique(
                    &mut report.failure_reasons,
                    format!("Verification failed: {err}"),
                );
            }
            None => {}
        }

        // 3. Check residual positions in Cache AND authoritative venue snapshot (live mode).
        let mut residuals: Vec<NukeResidualPosition> = Vec::new();
        {
            let cache = self.ctx.cache.borrow();
            for pos in cache.positions_open(None, instrument_scope.as_ref(), None, None, None) {
                let qty = pos.quantity.as_decimal().abs();
                if qty.is_zero() {
                    continue;
                }
                let attributed = is_velo_attributed_position(&pos, &cache, velo_cids, velo_cloids);
                residuals.push(NukeResidualPosition {
                    instrument: pos.instrument_id.to_string(),
                    side: pos.side.to_string(),
                    quantity: qty,
                    unattributed: !attributed,
                });
            }
        }

        match self.fetch_authoritative_positions_if_live().await {
            Some(Ok(snap)) => {
                if !snap.failed_clearinghouses.is_empty() {
                    push_unique(
                        &mut report.failure_reasons,
                        format!(
                            "Verification failed: clearinghouse snapshot failed for {}",
                            snap.failed_clearinghouses.join(", ")
                        ),
                    );
                } else if report.force_close_all {
                    // When `--force-close-all` has a complete authoritative venue snapshot, drop
                    // stale Cache entries for covered instruments so the venue positions below
                    // act as the single source of truth (both for flat instruments and exact
                    // residual side/quantity).
                    let covered_strs: HashSet<String> = snap
                        .covered_instruments
                        .iter()
                        .map(ToString::to_string)
                        .collect();
                    if covered_strs.is_empty() {
                        residuals.clear();
                    } else {
                        residuals.retain(|r| !covered_strs.contains(&r.instrument));
                    }
                }
                for detail in &snap.positions {
                    let inst_id = detail.position.instrument_id;
                    if instrument_scope.is_some_and(|scope| scope != inst_id) {
                        continue;
                    }
                    let qty = detail.position.quantity.as_decimal().abs();
                    if qty.is_zero() {
                        continue;
                    }
                    let inst_str = inst_id.to_string();
                    if let Some(existing) = residuals.iter_mut().find(|r| r.instrument == inst_str)
                    {
                        if qty > existing.quantity {
                            existing.quantity = qty;
                        }
                    } else {
                        residuals.push(NukeResidualPosition {
                            instrument: inst_str,
                            side: detail.position.position_side.to_string(),
                            quantity: qty,
                            unattributed: !report.force_close_all,
                        });
                    }
                }
            }
            Some(Err(err)) => {
                push_unique(
                    &mut report.failure_reasons,
                    format!("Verification failed: {err}"),
                );
            }
            None => {}
        }

        for res in &residuals {
            push_unique(
                &mut report.failure_reasons,
                format!(
                    "Residual position remains on {}: {} {}",
                    res.instrument, res.side, res.quantity
                ),
            );
        }
        report.residual_positions = residuals;

        // 4. Clean up any `order_intents` rows that Nautilus Cache has positively confirmed
        //    terminal (`is_closed()`), then flush and inspect remaining pending intents.
        //    ANY SQLite read or flush error fails closed (preventing CompletedLatched).
        if let Some(db) = self.ctx.intent_db.clone() {
            let list_res = {
                let _guard = self.ctx.enter_blocking_db_op();
                let db_for_read = db.clone();
                tokio::task::spawn_blocking(move || db_for_read.list_order_intents()).await
            };
            match list_res {
                Ok(Ok(rows)) => {
                    let closed_cids: Vec<ClientOrderId> = {
                        let cache = self.ctx.cache.borrow();
                        rows.into_iter()
                            .filter(|row| {
                                cache
                                    .order(&row.client_order_id)
                                    .is_some_and(|o| o.is_closed())
                            })
                            .map(|row| row.client_order_id)
                            .collect()
                    };
                    if !closed_cids.is_empty() {
                        for cid in closed_cids {
                            if let Err(err) = db.remove_order_intent(&cid) {
                                push_unique(
                                    &mut report.failure_reasons,
                                    format!(
                                        "Verification failed: failed to remove closed intent {cid}: {err}"
                                    ),
                                );
                            }
                        }
                        let flush_res = {
                            let _guard = self.ctx.enter_blocking_db_op();
                            let db_for_flush = db.clone();
                            tokio::task::spawn_blocking(move || db_for_flush.flush_writes()).await
                        };
                        match flush_res {
                            Ok(Ok(())) => {}
                            Ok(Err(err)) => {
                                push_unique(
                                    &mut report.failure_reasons,
                                    format!(
                                        "Verification failed: intent journal flush after cleanup failed: {err}"
                                    ),
                                );
                            }
                            Err(join_err) => {
                                push_unique(
                                    &mut report.failure_reasons,
                                    format!(
                                        "Verification failed: intent journal flush task after cleanup failed: {join_err}"
                                    ),
                                );
                            }
                        }
                    }
                }
                Ok(Err(err)) => {
                    push_unique(
                        &mut report.failure_reasons,
                        format!("Verification failed: failed to read order_intents journal: {err}"),
                    );
                }
                Err(join_err) => {
                    push_unique(
                        &mut report.failure_reasons,
                        format!("Verification failed: order_intents read task failed: {join_err}"),
                    );
                }
            }
        }

        let scoped_pending = match self.ctx.try_pending_orders_async().await {
            Ok(pending) => filter_pending_intents_for_scope(pending.orders, instrument_scope),
            Err(err) => {
                push_unique(
                    &mut report.failure_reasons,
                    format!("Verification failed: {err}"),
                );
                Vec::new()
            }
        };
        for p in &scoped_pending {
            push_unique(
                &mut report.failure_reasons,
                format!(
                    "Pending/unknown intent {} remains unconfirmed",
                    p.request_id
                ),
            );
        }
        report.pending_intents = scoped_pending;

        // 5. Strict completion decision.
        let verified_clean = latched
            && remaining_open_orders == 0
            && report.external_orders_untouched.is_empty()
            && report.residual_positions.is_empty()
            && report.pending_intents.is_empty()
            && report.failure_reasons.is_empty();

        if verified_clean {
            report.state = NukeTaskState::CompletedLatched;
            report.verified_at_ms = Some(now_ms());
        } else {
            report.state = NukeTaskState::HaltedForManualReview;
            report.verified_at_ms = None;
        }
    }

    fn scoped_venue_instruments(
        &self,
        instrument_scope: Option<InstrumentId>,
    ) -> Vec<InstrumentAny> {
        let cache = self.ctx.cache.borrow();
        cache
            .instruments(&self.ctx.primary_venue, None)
            .into_iter()
            .filter(|i| instrument_scope.is_none_or(|scope| scope == i.id()))
            .cloned()
            .collect()
    }

    async fn fetch_authoritative_open_orders_if_live(
        &self,
        instrument_scope: Option<InstrumentId>,
    ) -> Option<Result<EmergencyOpenOrdersSnapshot, String>> {
        if !self.ctx.live_execution_enabled {
            return None;
        }
        let ext = self.ctx.extension(None)?;
        let instruments = self.scoped_venue_instruments(instrument_scope);
        match timeout(
            MULTI_DEX_SWEEP_TIMEOUT,
            ext.query_open_orders_for_emergency(&instruments),
        )
        .await
        {
            Ok(Ok(mut snapshot)) => {
                snapshot
                    .orders
                    .retain(|o| instrument_scope.is_none_or(|scope| scope == o.instrument_id));
                Some(Ok(snapshot))
            }
            Ok(Err(err)) => Some(Err(format!(
                "Authoritative venue open-orders query failed: {err}"
            ))),
            Err(_) => Some(Err(
                "Authoritative venue open-orders query timed out".to_owned()
            )),
        }
    }

    async fn fetch_authoritative_twaps_if_live(
        &self,
        instrument_scope: Option<InstrumentId>,
    ) -> Option<Result<Vec<VenueTwapHistoryEntry>, String>> {
        if !self.ctx.live_execution_enabled {
            return None;
        }
        let ext = self.ctx.extension(None)?;
        let instruments = self.scoped_venue_instruments(instrument_scope);
        match timeout(
            MULTI_DEX_SWEEP_TIMEOUT,
            ext.query_all_twap_history(&instruments),
        )
        .await
        {
            Ok(Ok(twaps)) => {
                let filtered = twaps
                    .into_iter()
                    .filter(|t| instrument_scope.is_none_or(|scope| scope == t.instrument_id))
                    .collect();
                Some(Ok(filtered))
            }
            Ok(Err(err)) => Some(Err(format!("Live TWAP history query failed: {err}"))),
            Err(_) => Some(Err("Live TWAP history query timed out".to_owned())),
        }
    }

    async fn fetch_authoritative_positions_if_live(
        &self,
    ) -> Option<Result<VenuePositionSnapshot, String>> {
        if !self.ctx.live_execution_enabled {
            return None;
        }
        let ext = self.ctx.extension(None)?;
        let instruments = self.scoped_venue_instruments(None);
        let sweep_budget = MULTI_DEX_SWEEP_TIMEOUT.max(
            crate::live_host::position_snapshot_timeout_for_instruments(&instruments),
        );
        match timeout(sweep_budget, ext.query_all_position_snapshots(&instruments)).await {
            Ok(Ok(snap)) => Some(Ok(snap)),
            Ok(Err(err)) => Some(Err(format!(
                "Authoritative venue position snapshot failed: {err}"
            ))),
            Err(_) => Some(Err(
                "Authoritative venue position snapshot timed out".to_owned()
            )),
        }
    }

    async fn try_load_velo_intent_index(
        &self,
    ) -> Result<(HashSet<ClientOrderId>, HashSet<String>), String> {
        let mut cids = HashSet::new();
        let mut cloids = HashSet::new();
        if let Some(db) = self.ctx.intent_db.clone() {
            let rows = {
                let _guard = self.ctx.enter_blocking_db_op();
                tokio::task::spawn_blocking(move || db.list_order_intents())
                    .await
                    .map_err(|e| {
                        format!("Failed to read order_intents journal (task failed): {e}")
                    })?
                    .map_err(|e| format!("Failed to read order_intents journal: {e}"))?
            };
            for row in rows {
                // Treat persisted intents in Velo's manual (`VELO-`) and Nautilus strategy
                // (`O-`) namespaces as provably Velo-owned; external venue OIDs (`777001`) or
                // third-party hex cloids must NEVER be misclassified as Velo.
                let cid_str = row.client_order_id.as_str();
                if cid_str.starts_with("VELO-") || cid_str.starts_with("O-") {
                    cids.insert(row.client_order_id);
                    cloids.insert(row.cloid.to_ascii_lowercase());
                }
            }
        }
        Ok((cids, cloids))
    }

    fn snapshot_velo_attributed_positions(
        &self,
        instrument_scope: Option<InstrumentId>,
        velo_cids: &HashSet<ClientOrderId>,
        velo_cloids: &HashSet<String>,
    ) -> BTreeMap<String, Decimal> {
        let cache = self.ctx.cache.borrow();
        let mut attributed: BTreeMap<String, Decimal> = BTreeMap::new();
        for pos in cache.positions_open(None, instrument_scope.as_ref(), None, None, None) {
            let qty = pos.quantity.as_decimal().abs();
            if qty.is_zero() {
                continue;
            }
            if is_velo_attributed_position(&pos, &cache, velo_cids, velo_cloids) {
                let signed = match pos.side {
                    PositionSide::Short => -qty,
                    _ => qty,
                };
                *attributed.entry(pos.instrument_id.to_string()).or_default() += signed;
            }
        }
        attributed.retain(|_, v| !v.is_zero());
        attributed
    }

    async fn persist_report(&self, report: &mut NukeReport) -> Result<(), CommandError> {
        report.updated_at_ms = now_ms();
        if let Some(db) = self.ctx.intent_db.clone() {
            let report_json = serde_json::to_string(report)
                .map_err(|e| CommandError::new("nuke_persist_failed", e.to_string()))?;
            let row = PersistedNukeTask {
                task_id: report.task_id.clone(),
                account_id: report.account_id.clone(),
                state: report.state,
                force_close_all: report.force_close_all,
                created_at_ms: report.created_at_ms,
                updated_at_ms: report.updated_at_ms,
                report_json: Some(report_json),
            };
            let _guard = self.ctx.enter_blocking_db_op();
            tokio::task::spawn_blocking(move || db.upsert_nuke_task(&row))
                .await
                .map_err(|e| {
                    CommandError::new(
                        "nuke_persist_failed",
                        format!("nuke report persistence task failed: {e}"),
                    )
                })?
                .map_err(|e| CommandError::new("nuke_persist_failed", e.to_string()))?;
        }
        *self.ctx.nuke_state.latest_report.borrow_mut() = Some(report.clone());
        Ok(())
    }
}

/// Returns `true` iff `order` is provably Velo-owned (matched in persisted `order_intents`
/// by `client_order_id` or `cloid`, or carrying Velo's `VELO-` client order ID prefix).
pub(crate) fn is_velo_owned_order(
    order: &OrderAny,
    velo_cids: &HashSet<ClientOrderId>,
    velo_cloids: &HashSet<String>,
) -> bool {
    let cid = order.client_order_id();
    if velo_cids.contains(&cid) {
        return true;
    }
    if cid.as_str().starts_with("VELO-") {
        return true;
    }
    if velo_cloids.contains(&cid.as_str().to_ascii_lowercase()) {
        return true;
    }
    let derived = derive_cloid_hex(cid).to_ascii_lowercase();
    velo_cloids.contains(&derived)
}

/// Returns `true` iff an authoritative live venue open order is provably Velo-owned via its
/// `cloid` matching persisted `order_intents` (`velo_cloids` / `velo_cids`) or Velo's `VELO-`
/// prefix.
fn is_velo_owned_venue_order(
    order: &VenueOpenOrder,
    velo_cids: &HashSet<ClientOrderId>,
    velo_cloids: &HashSet<String>,
) -> bool {
    let Some(cloid) = order.cloid.as_deref() else {
        return false;
    };
    if cloid.starts_with("VELO-") {
        return true;
    }
    if velo_cloids.contains(&cloid.to_ascii_lowercase()) {
        return true;
    }
    let cid = ClientOrderId::from(cloid);
    velo_cids.contains(&cid)
}

fn is_reconciliation_order(cache: &nautilus_common::cache::Cache, cid: ClientOrderId) -> bool {
    cache.order(&cid).is_some_and(|order| {
        order
            .tags()
            .is_some_and(|tags| tags.iter().any(|t| t.as_str() == "RECONCILIATION"))
    })
}

fn scope_from_instrument_id(instrument_scope: Option<InstrumentId>) -> NukeScope {
    match instrument_scope {
        None => NukeScope::All,
        Some(id) => NukeScope::Instrument {
            instrument: id.to_string(),
        },
    }
}

fn validate_report_scope(report: &NukeReport) -> Result<Option<InstrumentId>, String> {
    match &report.scope {
        NukeScope::All => {
            if let Some(raw) = report.instrument_scope.as_deref() {
                return Err(format!(
                    "Persisted nuke report scope mismatch: scope is All but instrument_scope is {raw:?}"
                ));
            }
            Ok(None)
        }
        NukeScope::Instrument { instrument } => {
            if instrument.trim().is_empty() {
                return Err(
                    "Persisted nuke report has empty instrument in scope discriminator".to_owned(),
                );
            }
            if report.instrument_scope.as_deref() != Some(instrument.as_str()) {
                return Err(format!(
                    "Persisted nuke report scope mismatch: scope instrument is {instrument:?} but instrument_scope is {:?}",
                    report.instrument_scope
                ));
            }
            let parsed = instrument.parse::<InstrumentId>().map_err(|err| {
                format!(
                    "Failed to parse persisted scope instrument {instrument:?} during crash recovery: {err}"
                )
            })?;
            Ok(Some(parsed))
        }
    }
}

fn is_terminal_twap_status(status: VenueTwapStatus) -> bool {
    matches!(
        status,
        VenueTwapStatus::Finished
            | VenueTwapStatus::Terminated
            | VenueTwapStatus::Stopped
            | VenueTwapStatus::Error
    )
}

fn twap_entry_is_newer(candidate: &VenueTwapHistoryEntry, current: &VenueTwapHistoryEntry) -> bool {
    match candidate.ts_event.cmp(&current.ts_event) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => match candidate.ts_created.cmp(&current.ts_created) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => {
                // Conservative tie-break: non-terminal/unknown beats terminal on equal timestamps.
                let cand_non_term = !is_terminal_twap_status(candidate.status);
                let curr_non_term = !is_terminal_twap_status(current.status);
                match cand_non_term.cmp(&curr_non_term) {
                    std::cmp::Ordering::Greater => true,
                    std::cmp::Ordering::Less => false,
                    std::cmp::Ordering::Equal => candidate.executed_qty > current.executed_qty,
                }
            }
        },
    }
}

/// Reduces raw venue TWAP history rows to the latest state per `twap_id`, preserving any
/// non-terminal rows missing a `twap_id` so they fail closed instead of being silently skipped.
fn reduce_latest_twap_states(entries: Vec<VenueTwapHistoryEntry>) -> Vec<VenueTwapHistoryEntry> {
    let mut latest_by_id: BTreeMap<u64, VenueTwapHistoryEntry> = BTreeMap::new();
    let mut without_id: Vec<VenueTwapHistoryEntry> = Vec::new();

    for entry in entries {
        let Some(twap_id) = entry.twap_id else {
            if !is_terminal_twap_status(entry.status) {
                without_id.push(entry);
            }
            continue;
        };
        match latest_by_id.get(&twap_id) {
            None => {
                latest_by_id.insert(twap_id, entry);
            }
            Some(current) => {
                if twap_entry_is_newer(&entry, current) {
                    latest_by_id.insert(twap_id, entry);
                }
            }
        }
    }

    let mut reduced: Vec<VenueTwapHistoryEntry> = latest_by_id.into_values().collect();
    reduced.extend(without_id);
    reduced
}

/// Returns `true` iff `pos` has continuous, authoritative in-process Velo fill provenance:
/// `pos.events` is non-empty, and `pos.opening_order_id` plus EVERY fill in `pos.events` is a
/// non-`RECONCILIATION`, provably Velo-owned order.
///
/// Any synthetic `RECONCILIATION` fill (e.g. reconstructed from a venue position snapshot after a
/// restart/downtime gap), any non-Velo fill, or empty `pos.events` returns `false` so conservative
/// mode (`!force_close_all`) halts in `HaltedForManualReview` with zero reduce-only orders.
fn is_velo_attributed_position(
    pos: &Position,
    cache: &nautilus_common::cache::Cache,
    velo_cids: &HashSet<ClientOrderId>,
    velo_cloids: &HashSet<String>,
) -> bool {
    if pos.events.is_empty() {
        return false;
    }
    let is_velo_non_recon = |cid: ClientOrderId| {
        if is_reconciliation_order(cache, cid) {
            return false;
        }
        velo_cids.contains(&cid)
            || cid.as_str().starts_with("VELO-")
            || velo_cloids.contains(&cid.as_str().to_ascii_lowercase())
            || velo_cloids.contains(&derive_cloid_hex(cid).to_ascii_lowercase())
    };

    if !is_velo_non_recon(pos.opening_order_id) {
        return false;
    }

    pos.events
        .iter()
        .all(|fill| is_velo_non_recon(fill.client_order_id))
}

fn try_report_from_persisted(
    task: &PersistedNukeTask,
    expected_account: &str,
) -> Result<NukeReport, String> {
    if task.account_id != expected_account {
        return Err(format!(
            "Persisted nuke task {} account_id mismatch (row {:?} vs active {:?})",
            task.task_id, task.account_id, expected_account
        ));
    }
    let Some(json) = task.report_json.as_deref() else {
        return Err(format!(
            "Persisted nuke task {} is missing report_json; cannot safely reconstruct scope or attribution",
            task.task_id
        ));
    };
    let mut parsed: NukeReport = serde_json::from_str(json).map_err(|err| {
        format!(
            "Failed to decode persisted nuke report_json for task {}: {err}",
            task.task_id
        )
    })?;
    if parsed.task_id != task.task_id {
        return Err(format!(
            "Persisted nuke report_json task_id mismatch ({:?} vs row {:?})",
            parsed.task_id, task.task_id
        ));
    }
    if parsed.account_id != task.account_id {
        return Err(format!(
            "Persisted nuke report_json account_id mismatch ({:?} vs row {:?})",
            parsed.account_id, task.account_id
        ));
    }
    if parsed.force_close_all != task.force_close_all {
        return Err(format!(
            "Persisted nuke report_json force_close_all mismatch ({} vs row {})",
            parsed.force_close_all, task.force_close_all
        ));
    }
    validate_report_scope(&parsed)?;
    parsed.state = task.state;
    parsed.created_at_ms = task.created_at_ms;
    parsed.updated_at_ms = task.updated_at_ms;
    Ok(parsed)
}

fn fallback_terminal_report(
    task: &PersistedNukeTask,
    owner_epoch: u64,
    state: NukeTaskState,
    reason: String,
) -> NukeReport {
    NukeReport {
        task_id: task.task_id.clone(),
        account_id: task.account_id.clone(),
        state,
        force_close_all: task.force_close_all,
        latched: true,
        owner_epoch,
        created_at_ms: task.created_at_ms,
        updated_at_ms: task.updated_at_ms,
        verified_at_ms: None,
        scope: NukeScope::All,
        instrument_scope: None,
        attributed_instruments: Vec::new(),
        attributed_positions: BTreeMap::new(),
        frozen_participants: Vec::new(),
        canceled_orders: Vec::new(),
        reconciled_fills: Vec::new(),
        close_attempts: Vec::new(),
        external_orders_untouched: Vec::new(),
        residual_positions: Vec::new(),
        pending_intents: Vec::new(),
        failure_reasons: vec![reason],
    }
}

fn filter_pending_intents_for_scope(
    orders: Vec<PendingOrder>,
    instrument_scope: Option<InstrumentId>,
) -> Vec<PendingOrder> {
    let Some(scope) = instrument_scope else {
        return orders;
    };
    let scope_str = scope.to_string();
    orders
        .into_iter()
        .filter(|p| match p.instrument.as_deref() {
            // Account-wide unknown intents (`instrument == None`) stay fail-closed.
            None => true,
            Some(inst) => inst == scope_str,
        })
        .collect()
}

fn push_unique(vec: &mut Vec<String>, item: String) {
    if !vec.contains(&item) {
        vec.push(item);
    }
}

fn upsert_participant_summary(
    list: &mut Vec<NukeParticipantSummary>,
    summary: NukeParticipantSummary,
) {
    if let Some(existing) = list
        .iter_mut()
        .find(|p| p.participant == summary.participant)
    {
        *existing = summary;
    } else {
        list.push(summary);
    }
}

fn upsert_order_summary(list: &mut Vec<NukeOrderSummary>, summary: NukeOrderSummary) {
    if let Some(existing) = list.iter_mut().find(|o| {
        (o.client_order_id.is_some() && o.client_order_id == summary.client_order_id)
            || (o.venue_order_id.is_some() && o.venue_order_id == summary.venue_order_id)
    }) {
        *existing = summary;
    } else {
        list.push(summary);
    }
}

fn upsert_reconciled_fill(list: &mut Vec<NukeReconciledFill>, fill: NukeReconciledFill) {
    if let Some(existing) = list
        .iter_mut()
        .find(|f| f.client_order_id == fill.client_order_id)
    {
        *existing = fill;
    } else {
        list.push(fill);
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_pending_intents_for_scope_drops_unrelated_instruments_and_keeps_account_wide_unknowns()
     {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let orders = vec![
            PendingOrder {
                request_id: "btc-1".into(),
                cloid: Some("0x01".into()),
                instrument: Some("BTC-USD-PERP.HYPERLIQUID".into()),
                intent: "LIMIT BUY 0.01".into(),
            },
            PendingOrder {
                request_id: "eth-1".into(),
                cloid: Some("0x02".into()),
                instrument: Some("ETH-USD-PERP.HYPERLIQUID".into()),
                intent: "LIMIT BUY 0.1".into(),
            },
            PendingOrder {
                request_id: "acct-unknown".into(),
                cloid: None,
                instrument: None,
                intent: "UNKNOWN NATIVE".into(),
            },
        ];

        let scoped = filter_pending_intents_for_scope(orders.clone(), Some(btc));
        let ids: Vec<&str> = scoped.iter().map(|o| o.request_id.as_str()).collect();
        assert_eq!(ids, vec!["btc-1", "acct-unknown"]);

        let unscoped = filter_pending_intents_for_scope(orders, None);
        assert_eq!(unscoped.len(), 3);
    }

    #[test]
    fn try_report_from_persisted_rejects_missing_corrupt_and_mismatched_rows() {
        let base = PersistedNukeTask {
            task_id: "nuke-1".into(),
            account_id: "HYPERLIQUID-001".into(),
            state: NukeTaskState::Canceling,
            force_close_all: true,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_010,
            report_json: None,
        };
        assert!(try_report_from_persisted(&base, "HYPERLIQUID-001").is_err());

        let corrupt = PersistedNukeTask {
            report_json: Some("{bad".into()),
            ..base.clone()
        };
        assert!(try_report_from_persisted(&corrupt, "HYPERLIQUID-001").is_err());

        let mismatched_task = PersistedNukeTask {
            report_json: Some(
                serde_json::to_string(&fallback_terminal_report(
                    &PersistedNukeTask {
                        task_id: "other-task".into(),
                        ..base.clone()
                    },
                    1,
                    NukeTaskState::Canceling,
                    String::new(),
                ))
                .unwrap(),
            ),
            ..base.clone()
        };
        assert!(try_report_from_persisted(&mismatched_task, "HYPERLIQUID-001").is_err());

        let valid = PersistedNukeTask {
            report_json: Some(
                serde_json::to_string(&fallback_terminal_report(
                    &base,
                    1,
                    NukeTaskState::Canceling,
                    String::new(),
                ))
                .unwrap(),
            ),
            ..base.clone()
        };
        assert!(try_report_from_persisted(&valid, "HYPERLIQUID-001").is_ok());
        assert!(try_report_from_persisted(&valid, "OTHER-ACCOUNT").is_err());

        // Missing mandatory `scope` field must fail decoding (never widen to All).
        let mut missing_scope_val: serde_json::Value =
            serde_json::from_str(valid.report_json.as_deref().unwrap()).unwrap();
        missing_scope_val.as_object_mut().unwrap().remove("scope");
        let missing_scope = PersistedNukeTask {
            report_json: Some(serde_json::to_string(&missing_scope_val).unwrap()),
            ..base.clone()
        };
        assert!(try_report_from_persisted(&missing_scope, "HYPERLIQUID-001").is_err());

        // Valid BTC-scoped report succeeds, but stripping `instrument_scope` or mismatching fails.
        let mut btc_report =
            fallback_terminal_report(&base, 1, NukeTaskState::Canceling, String::new());
        btc_report.scope = NukeScope::Instrument {
            instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
        };
        btc_report.instrument_scope = Some("BTC-USD-PERP.HYPERLIQUID".into());
        let valid_btc = PersistedNukeTask {
            report_json: Some(serde_json::to_string(&btc_report).unwrap()),
            ..base.clone()
        };
        assert!(try_report_from_persisted(&valid_btc, "HYPERLIQUID-001").is_ok());

        let mut stripped_inst_scope = serde_json::to_value(&btc_report).unwrap();
        stripped_inst_scope
            .as_object_mut()
            .unwrap()
            .remove("instrument_scope");
        let stripped_task = PersistedNukeTask {
            report_json: Some(serde_json::to_string(&stripped_inst_scope).unwrap()),
            ..base.clone()
        };
        assert!(try_report_from_persisted(&stripped_task, "HYPERLIQUID-001").is_err());

        // `scope: All` combined with `instrument_scope: Some(...)` must fail validation.
        let mut conflicting =
            fallback_terminal_report(&base, 1, NukeTaskState::Canceling, String::new());
        conflicting.scope = NukeScope::All;
        conflicting.instrument_scope = Some("BTC-USD-PERP.HYPERLIQUID".into());
        let conflicting_task = PersistedNukeTask {
            report_json: Some(serde_json::to_string(&conflicting).unwrap()),
            ..base.clone()
        };
        assert!(try_report_from_persisted(&conflicting_task, "HYPERLIQUID-001").is_err());

        // Empty or unparseable instrument in `NukeScope::Instrument` must fail validation.
        let mut empty_inst =
            fallback_terminal_report(&base, 1, NukeTaskState::Canceling, String::new());
        empty_inst.scope = NukeScope::Instrument {
            instrument: String::new(),
        };
        empty_inst.instrument_scope = Some(String::new());
        let empty_task = PersistedNukeTask {
            report_json: Some(serde_json::to_string(&empty_inst).unwrap()),
            ..base
        };
        assert!(try_report_from_persisted(&empty_task, "HYPERLIQUID-001").is_err());
    }

    #[test]
    fn is_velo_attributed_position_requires_continuous_non_reconciliation_velo_fills() {
        use nautilus_common::cache::Cache;
        use nautilus_model::{
            enums::{LiquiditySide, OrderType, TimeInForce},
            events::OrderFilled,
            identifiers::{AccountId, PositionId, TradeId, TraderId, VenueOrderId},
            instruments::{CryptoPerpetual, InstrumentAny},
            orders::MarketOrder,
            types::{Currency, Price, Quantity},
        };
        use ustr::Ustr;

        let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let inst = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(inst_id)
                .raw_symbol(nautilus_model::identifiers::Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.01"))
                .size_increment(Quantity::from("0.0001"))
                .ts_event(0.into())
                .ts_init(0.into())
                .build()
                .unwrap(),
        );

        let make_fill = |cid: &str, tid: &str, qty: &str| {
            OrderFilled::new(
                TraderId::from("TRADER-1"),
                StrategyId::from("VELO-MANUAL-001"),
                inst_id,
                ClientOrderId::from(cid),
                VenueOrderId::from(tid),
                AccountId::from("HYPERLIQUID-001"),
                TradeId::from(tid),
                OrderSide::Buy,
                OrderType::Market,
                Quantity::from(qty),
                Price::from("50000.00"),
                Currency::USDC(),
                LiquiditySide::Taker,
                UUID4::new(),
                0.into(),
                0.into(),
                false,
                Some(PositionId::from("P-1")),
                None,
                None,
            )
        };

        let mut cache = Cache::default();

        // 1. Pure continuous in-process Velo fills -> attributed.
        let mut pure_velo = Position::new(&inst, make_fill("VELO-MKT-1", "1", "0.0040"));
        assert!(is_velo_attributed_position(
            &pure_velo,
            &cache,
            &HashSet::new(),
            &HashSet::new(),
        ));

        // 2. Empty `pos.events` -> unattributed.
        pure_velo.events.clear();
        assert!(!is_velo_attributed_position(
            &pure_velo,
            &cache,
            &HashSet::new(),
            &HashSet::new(),
        ));

        // 3. Velo opening fill + external fill in `pos.events` -> unattributed.
        let mut mixed_pos = Position::new(&inst, make_fill("VELO-MKT-1", "1", "0.0040"));
        mixed_pos.apply(&make_fill("777999", "2", "0.0050"));
        assert!(!is_velo_attributed_position(
            &mixed_pos,
            &cache,
            &HashSet::new(),
            &HashSet::new(),
        ));

        // 4. Synthetic `RECONCILIATION` fill -> ALWAYS unattributed (no size-cap bypass!).
        let recon_cid = ClientOrderId::from("recon-synth-1");
        let recon_order = OrderAny::Market(MarketOrder::new(
            TraderId::from("TRADER-1"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            recon_cid,
            OrderSide::Buy,
            Quantity::from("0.0030"),
            TimeInForce::Gtc,
            UUID4::new(),
            0.into(),
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(vec![Ustr::from("RECONCILIATION")]),
        ));
        cache.add_order(recon_order, None, None, false).unwrap();

        let recon_pos = Position::new(&inst, make_fill("recon-synth-1", "10", "0.0030"));
        assert!(!is_velo_attributed_position(
            &recon_pos,
            &cache,
            &HashSet::new(),
            &HashSet::new(),
        ));

        // Even if a RECONCILIATION-tagged order carried a VELO- prefix, tag check rejects it.
        let recon_velo_cid = ClientOrderId::from("VELO-RECON-1");
        let recon_velo_order = OrderAny::Market(MarketOrder::new(
            TraderId::from("TRADER-1"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            recon_velo_cid,
            OrderSide::Buy,
            Quantity::from("0.0030"),
            TimeInForce::Gtc,
            UUID4::new(),
            0.into(),
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(vec![Ustr::from("RECONCILIATION")]),
        ));
        cache
            .add_order(recon_velo_order, None, None, false)
            .unwrap();
        let recon_velo_pos = Position::new(&inst, make_fill("VELO-RECON-1", "11", "0.0030"));
        assert!(!is_velo_attributed_position(
            &recon_velo_pos,
            &cache,
            &HashSet::new(),
            &HashSet::new(),
        ));
    }

    #[test]
    fn reduce_latest_twap_states_selects_latest_and_breaks_ties_conservatively() {
        use nautilus_core::UnixNanos;
        use nautilus_model::types::Quantity;

        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mk =
            |twap_id: Option<u64>, status: VenueTwapStatus, ts_event: u64| VenueTwapHistoryEntry {
                twap_id,
                instrument_id: btc,
                side: OrderSide::Buy,
                quantity: Quantity::from("0.0500"),
                executed_qty: Quantity::from("0.0100"),
                executed_notional: Decimal::from(500),
                minutes: 10,
                reduce_only: false,
                randomize: false,
                status,
                ts_created: UnixNanos::from(1_000),
                ts_event: UnixNanos::from(ts_event),
            };

        // Both [older Activated, newer Finished] and [newer Finished, older Activated] -> Finished.
        let older_first = reduce_latest_twap_states(vec![
            mk(Some(101), VenueTwapStatus::Activated, 1_000),
            mk(Some(101), VenueTwapStatus::Finished, 2_000),
        ]);
        assert_eq!(older_first.len(), 1);
        assert_eq!(older_first[0].status, VenueTwapStatus::Finished);

        let newer_first = reduce_latest_twap_states(vec![
            mk(Some(101), VenueTwapStatus::Finished, 2_000),
            mk(Some(101), VenueTwapStatus::Activated, 1_000),
        ]);
        assert_eq!(newer_first.len(), 1);
        assert_eq!(newer_first[0].status, VenueTwapStatus::Finished);

        // Equal timestamps: conservative tie-break keeps non-terminal over terminal in both orders!
        let tie_a = reduce_latest_twap_states(vec![
            mk(Some(202), VenueTwapStatus::Finished, 5_000),
            mk(Some(202), VenueTwapStatus::WaitingForTrigger, 5_000),
        ]);
        assert_eq!(tie_a[0].status, VenueTwapStatus::WaitingForTrigger);

        let tie_b = reduce_latest_twap_states(vec![
            mk(Some(202), VenueTwapStatus::WaitingForTrigger, 5_000),
            mk(Some(202), VenueTwapStatus::Finished, 5_000),
        ]);
        assert_eq!(tie_b[0].status, VenueTwapStatus::WaitingForTrigger);

        // Rows with `twap_id: None`: terminal dropped, non-terminal/unknown preserved fail-closed!
        let no_id = reduce_latest_twap_states(vec![
            mk(None, VenueTwapStatus::Finished, 1_000),
            mk(None, VenueTwapStatus::Stopped, 1_500),
            mk(None, VenueTwapStatus::WaitingForTrigger, 2_000),
            mk(None, VenueTwapStatus::Unknown, 3_000),
        ]);
        assert_eq!(no_id.len(), 2);
        assert_eq!(no_id[0].status, VenueTwapStatus::WaitingForTrigger);
        assert_eq!(no_id[1].status, VenueTwapStatus::Unknown);
        assert!(is_terminal_twap_status(VenueTwapStatus::Stopped));
    }
}
