use std::{
    cell::Cell,
    rc::Rc,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    messages::execution::{CancelOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard},
};
use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_live::node::NodeState;
use nautilus_model::{
    identifiers::{InstrumentId, StrategyId, Venue},
    orders::{Order, OrderAny},
};
use ustr::Ustr;
use velo_command::protocol::{
    CommandError, DbHealthSummary, PendingOrder, PendingOrders, RecoveryState, RecoveryStatus,
    RiskStatus,
};
use velo_venues::VenueExtension;

use crate::{
    intent_db::VeloIntentDatabase,
    manual_desk::{MANUAL_DESK_STRATEGY_ID, VeloManualDesk},
    risk_gate::{
        PauseApplyOutcome, PendingResumeArmOutcome, PreparedPauseTransition, RiskAdmissionGate,
    },
    risk_store::AccountRiskSettings,
};

use super::{ActiveStrategyInstance, LiveNodeContext};

/// RAII guard marking an in-flight blocking `VeloIntentDatabase` FIFO wait offloaded onto
/// `tokio::task::spawn_blocking` so control-plane queries immediately choose non-blocking WAL
/// read-only snapshots instead of stalling behind the FIFO writer.
pub(crate) struct BlockingDbOpGuard {
    counter: Rc<Cell<usize>>,
}

impl Drop for BlockingDbOpGuard {
    fn drop(&mut self) {
        self.counter.set(self.counter.get().saturating_sub(1));
    }
}

struct InFlightPauseOp {
    ctx: LiveNodeContext,
    transition: PreparedPauseTransition,
    paused: bool,
    _blocking_guard: BlockingDbOpGuard,
    db_wait: tokio::task::JoinHandle<anyhow::Result<(AccountRiskSettings, u64)>>,
}

impl InFlightPauseOp {
    fn finish_with_join_result(
        self,
        join_res: Result<anyhow::Result<(AccountRiskSettings, u64)>, tokio::task::JoinError>,
    ) -> Result<(RiskStatus, PauseApplyOutcome), CommandError> {
        let Self {
            ctx,
            transition,
            paused,
            _blocking_guard,
            db_wait: _,
        } = self;
        drop(_blocking_guard);
        let res = join_res
            .map_err(|e| {
                CommandError::new(
                    "risk_unavailable",
                    format!("risk persistence task failed: {e}"),
                )
            })
            .and_then(|inner| {
                inner.map_err(|e| CommandError::new("risk_unavailable", e.to_string()))
            });
        match res {
            Ok((_, commit_seq)) => {
                let (status, outcome) =
                    ctx.risk_gate
                        .finish_set_paused(transition, commit_seq, Some(&ctx.risk_engine));
                ctx.apply_pause_transition_outcome(paused, outcome);
                Ok((status, outcome))
            }
            Err(err) => {
                ctx.risk_gate
                    .abort_set_paused(transition, Some(&ctx.risk_engine));
                if !ctx.complete_pending_resume_if_ready() {
                    ctx.complete_deferred_smart_order_recovery_if_ready();
                }
                Err(err)
            }
        }
    }

    async fn complete_detached(mut self) {
        let join_res = (&mut self.db_wait).await;
        let _ = self.finish_with_join_result(join_res);
    }
}

/// Cancel-safety guard for [`LiveNodeContext::set_risk_paused_async`].
///
/// While the caller future is alive, it awaits the SQLite FIFO reply directly and disarms this
/// guard before applying `finish_set_paused` and all winning side effects. If the caller future
/// is dropped/cancelled after enqueueing onto SQLite's FIFO (including after SQLite has already
/// durably committed), `Drop` hands off [`InFlightPauseOp`] — together with its
/// [`PreparedPauseTransition`] and [`BlockingDbOpGuard`] — to a detached
/// `tokio::task::spawn_local` owner task instead of dropping `PreparedPauseTransition`
/// prematurely. That keeps the fail-closed `in_flight_halts` latch armed with zero gap and
/// ensures both commit application (`finish_set_paused` + `on_halt` / `on_resume` / deferred
/// resume) and write-failure rollback (`abort_set_paused` + recovery) complete independently of
/// the caller future's lifetime.
struct CancelSafePauseOp {
    op: Option<InFlightPauseOp>,
}

impl Drop for CancelSafePauseOp {
    fn drop(&mut self) {
        if let Some(op) = self.op.take() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                tokio::task::spawn_local(async move {
                    op.complete_detached().await;
                });
            }));
        }
    }
}

impl LiveNodeContext {
    pub(crate) fn enter_blocking_db_op(&self) -> BlockingDbOpGuard {
        let count = self.blocking_db_ops_in_flight.get();
        self.blocking_db_ops_in_flight.set(count.saturating_add(1));
        BlockingDbOpGuard {
            counter: Rc::clone(&self.blocking_db_ops_in_flight),
        }
    }

    /// Returns `true` when any startup cleanup or offloaded blocking FIFO wait is currently in
    /// flight on this node context.
    #[must_use]
    pub fn is_blocking_db_op_in_flight(&self) -> bool {
        self.is_startup_intent_cleanup_in_flight() || self.blocking_db_ops_in_flight.get() > 0
    }

    /// Halts or resumes opening orders without blocking the single-threaded `LocalSet` on
    /// SQLite's FIFO writer. Enqueues the pause update immediately in strict `LocalSet` FIFO
    /// order, keeps opening blocked fail-closed via the in-flight halt latch while `halt` is
    /// pending, applies the committed `paused` flag guarded by its monotonic FIFO commit
    /// sequence together with all winning side effects (`on_halt`, `on_resume`, deferred resume,
    /// and recovery), and hands off to a detached `LocalSet` owner task if the caller future is
    /// dropped/cancelled before completion so SQLite and in-memory state can never diverge.
    pub async fn set_risk_paused_async(
        &self,
        paused: bool,
    ) -> Result<(RiskStatus, PauseApplyOutcome), CommandError> {
        let transition = self
            .risk_gate
            .prepare_set_paused(paused, Some(&self.risk_engine))?;
        let Some(store) = transition.store() else {
            let (status, outcome) =
                self.risk_gate
                    .finish_set_paused(transition, 0, Some(&self.risk_engine));
            self.apply_pause_transition_outcome(paused, outcome);
            return Ok((status, outcome));
        };
        let rx = match store.enqueue_set_risk_paused_with_seq(paused) {
            Ok(rx) => rx,
            Err(e) => {
                self.risk_gate
                    .abort_set_paused(transition, Some(&self.risk_engine));
                if !self.complete_pending_resume_if_ready() {
                    self.complete_deferred_smart_order_recovery_if_ready();
                }
                return Err(CommandError::new("risk_unavailable", e.to_string()));
            }
        };
        let blocking_guard = self.enter_blocking_db_op();
        let db_wait = tokio::task::spawn_blocking(move || {
            rx.recv()
                .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
        });
        let mut cancel_safe = CancelSafePauseOp {
            op: Some(InFlightPauseOp {
                ctx: self.clone(),
                transition,
                paused,
                _blocking_guard: blocking_guard,
                db_wait,
            }),
        };
        let join_res = (&mut cancel_safe
            .op
            .as_mut()
            .expect("in-flight pause op present before await")
            .db_wait)
            .await;
        let op = cancel_safe
            .op
            .take()
            .expect("in-flight pause op present after await");
        op.finish_with_join_result(join_res)
    }

    pub(crate) fn apply_pause_transition_outcome(&self, paused: bool, outcome: PauseApplyOutcome) {
        match (paused, outcome) {
            (true, PauseApplyOutcome::Applied) => {
                if let Some(mgr) = self.smart_order_manager() {
                    mgr.on_halt();
                }
            }
            (false, PauseApplyOutcome::Applied) => {
                self.apply_resume_side_effects();
            }
            (
                false,
                PauseApplyOutcome::AppliedDeferred {
                    issue_seq,
                    commit_seq,
                },
            ) => match self.risk_gate.arm_pending_resume(issue_seq, commit_seq) {
                PendingResumeArmOutcome::ReadyNow => {
                    self.apply_resume_side_effects();
                }
                PendingResumeArmOutcome::Armed => {
                    if let Some(mgr) = self.smart_order_manager() {
                        if !self.risk_gate.is_paused_or_halting() && !self.is_nuke_in_progress() {
                            mgr.on_resume_parked_only();
                        }
                        mgr.wake_driver_for_pending_resume();
                    }
                }
                PendingResumeArmOutcome::Superseded => {}
            },
            (_, PauseApplyOutcome::Superseded) => {
                if !self.complete_pending_resume_if_ready() {
                    self.complete_deferred_smart_order_recovery_if_ready();
                }
            }
            (true, PauseApplyOutcome::AppliedDeferred { .. }) => {}
        }
    }

    pub(crate) fn complete_deferred_smart_order_recovery_if_ready(&self) {
        if !self.risk_gate.account_reconcile_blocking()
            && !self.risk_gate.is_paused_or_halting()
            && let Some(mgr) = self.smart_order_manager()
        {
            let _ = mgr.complete_deferred_startup_recovery(self);
        }
    }

    pub(crate) fn apply_resume_side_effects(&self) {
        self.risk_gate.sync_to_risk_engine(&self.risk_engine, &[]);
        self.nuke_state.sync_latched_flag(false);
        if let Some(mgr) = self.smart_order_manager() {
            mgr.on_resume();
            if !self.risk_gate.account_reconcile_blocking() {
                let _ = mgr.complete_deferred_startup_recovery(self);
            }
        }
    }

    /// Completes any deferred winning `resume` once earlier in-flight `halt` latches (or
    /// transient startup/restore blocks) have cleared and the `resume` is still the latest
    /// pause control command.
    pub(crate) fn complete_pending_resume_if_ready(&self) -> bool {
        if !self.risk_gate.take_ready_pending_resume() {
            return false;
        }
        self.apply_resume_side_effects();
        true
    }
    /// Returns `true` when `LiveNode` has completed startup connect + reconciliation.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.node_handle.state() == NodeState::Running
    }

    /// Waits until `LiveNode` reaches `NodeState::Running` (or fails/times out).
    pub async fn wait_until_running(&self, max_wait: Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + max_wait;
        loop {
            match self.node_handle.state() {
                NodeState::Running => return Ok(()),
                NodeState::ShuttingDown | NodeState::Stopped => {
                    anyhow::bail!("LiveNode stopped before reaching Running state");
                }
                _ => {
                    if tokio::time::Instant::now() >= deadline {
                        anyhow::bail!("Timed out waiting for LiveNode startup");
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    }

    /// Returns a cloned handle to the shared [`RiskAdmissionGate`].
    #[must_use]
    pub fn risk_gate(&self) -> RiskAdmissionGate {
        self.risk_gate.clone()
    }

    /// Returns the optional [`VeloIntentDatabase`] handle.
    #[must_use]
    pub fn intent_db(&self) -> Option<VeloIntentDatabase> {
        self.intent_db.clone()
    }

    /// Returns the persisted monotonic `owner_epoch` recorded for this node host.
    #[must_use]
    pub fn owner_epoch(&self) -> u64 {
        self.risk_gate.owner_epoch()
    }

    /// Validates that a caller's expected `owner_epoch` matches the active DB epoch.
    pub fn validate_owner_epoch(&self, expected_epoch: u64) -> Result<(), CommandError> {
        self.risk_gate.validate_owner_epoch(expected_epoch)
    }

    /// Registers a weak handle to a local [`crate::nuke_manager::EmergencyStopParticipant`]
    /// (e.g. `VeloStrategySupervisor` or `SmartOrderManager`).
    pub fn register_emergency_participant(
        &self,
        participant: std::rc::Weak<dyn crate::nuke_manager::EmergencyStopParticipant>,
    ) {
        self.nuke_state.register_participant(participant);
    }

    /// Registers a weak handle to the active [`crate::smart_order_manager::SmartOrderManager`]
    /// (zero `Rc` cycles).
    pub fn register_smart_order_manager(
        &self,
        manager: std::rc::Weak<crate::smart_order_manager::SmartOrderManager>,
    ) {
        *self.smart_order_manager.borrow_mut() = Some(manager);
    }

    /// Upgrades and returns the attached [`crate::smart_order_manager::SmartOrderManager`], if any.
    #[must_use]
    pub fn smart_order_manager(&self) -> Option<Rc<crate::smart_order_manager::SmartOrderManager>> {
        self.smart_order_manager
            .borrow()
            .as_ref()
            .and_then(std::rc::Weak::upgrade)
    }

    /// Returns the shared per-order `(owner_strategy_id, owner_epoch, run_epoch)` stamp map.
    #[must_use]
    pub fn order_instance_stamps(&self) -> crate::bridge::SharedOrderInstanceStamps {
        Rc::clone(&self.order_instance_stamps)
    }

    /// Registers an active strategy instance for strict 3-tuple fencing and smart-order event routing.
    pub fn register_strategy_instance(&self, instance: ActiveStrategyInstance) {
        self.active_strategy_instances
            .borrow_mut()
            .insert(instance.identity.owner_strategy_id, instance);
    }

    /// Updates the frozen flag on a registered strategy instance only if its `(owner_epoch, run_epoch)` matches.
    pub fn set_strategy_instance_frozen(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
        frozen: bool,
    ) {
        if let Some(inst) = self.active_strategy_instances.borrow().get(&strategy_id)
            && inst.identity.owner_epoch == owner_epoch
            && inst.identity.run_epoch == run_epoch
        {
            inst.frozen.store(frozen, Ordering::Release);
        }
    }

    /// Unregisters a strategy instance only if the slot still holds the matching `(owner_epoch, run_epoch)`
    /// (preventing a stale instance teardown from unregistering a same-name replacement).
    ///
    /// Returns `true` if the matching instance was removed, or `false` if the slot was already
    /// empty or held by a different `(owner_epoch, run_epoch)`.
    pub fn unregister_strategy_instance(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
    ) -> bool {
        let mut map = self.active_strategy_instances.borrow_mut();
        if map.get(&strategy_id).is_some_and(|inst| {
            inst.identity.owner_epoch == owner_epoch && inst.identity.run_epoch == run_epoch
        }) {
            map.remove(&strategy_id);
            true
        } else {
            false
        }
    }

    /// Returns `true` ONLY when `(strategy_id, owner_epoch, run_epoch)` matches the currently
    /// active AND unfrozen registered strategy instance (and current host `owner_epoch`).
    #[must_use]
    pub fn is_strategy_instance_active_unfrozen(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
    ) -> bool {
        if self.owner_epoch() != owner_epoch {
            return false;
        }
        self.active_strategy_instances
            .borrow()
            .get(&strategy_id)
            .is_some_and(|inst| {
                inst.identity.owner_strategy_id == strategy_id
                    && inst.identity.owner_epoch == owner_epoch
                    && inst.identity.run_epoch == run_epoch
                    && !inst.frozen.load(Ordering::Acquire)
            })
    }

    /// Emits a `SmartOrderUpdated` execution event to the owning strategy instance ONLY when:
    /// 1. `parent.owner_strategy_id` is `Some`,
    /// 2. `(owner_strategy_id, owner_epoch, run_epoch)` matches the active AND unfrozen instance,
    /// 3. `smart_orders` capability was negotiated for that instance.
    pub fn deliver_strategy_smart_order_event(&self, parent: &smart_orders::SmartOrderParent) {
        let Some(owner_sid) = parent.owner_strategy_id.as_deref() else {
            return;
        };
        if self.owner_epoch() != parent.owner_epoch {
            return;
        }
        let sid = StrategyId::from(owner_sid);
        let tx = {
            let map = self.active_strategy_instances.borrow();
            map.get(&sid)
                .filter(|inst| {
                    inst.identity.owner_strategy_id == sid
                        && inst.identity.owner_epoch == parent.owner_epoch
                        && inst.identity.run_epoch == parent.run_epoch
                        && !inst.frozen.load(Ordering::Acquire)
                        && inst.smart_orders_negotiated
                })
                .and_then(|inst| inst.exec_tx.clone())
        };
        if let Some(tx) = tx
            && let Ok(instrument_id) = parent.instrument_id.parse::<InstrumentId>()
        {
            let event = velo_command::strategy::StrategyExecutionEvent::SmartOrderUpdated(
                Box::new(velo_command::strategy::SmartOrderEvent {
                    strategy_id: sid,
                    instrument_id,
                    parent: velo_engine_core::smart_order_planner::parent_to_summary(parent),
                }),
            );
            let _ = tx.send(event);
        }
    }

    /// Submits a child order belonging to a strategy-owned smart order after strictly validating
    /// that `(strategy_id, owner_epoch, run_epoch)` is still active and unfrozen.
    pub(crate) fn submit_strategy_smart_order_child(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
        order: OrderAny,
        params: Option<Params>,
    ) -> Result<(), CommandError> {
        if !self.is_strategy_instance_active_unfrozen(strategy_id, owner_epoch, run_epoch) {
            return Err(CommandError::new(
                "strategy_fenced",
                format!(
                    "Strategy {strategy_id} (owner_epoch={owner_epoch}, run_epoch={run_epoch}) is frozen or inactive"
                ),
            ));
        }
        let position_id = if order.is_reduce_only() {
            let cache = self.cache.borrow();
            cache
                .positions_open(
                    None,
                    Some(&order.instrument_id()),
                    Some(&strategy_id),
                    None,
                    None,
                )
                .into_iter()
                .find(|p| !p.quantity.is_zero() && order.would_reduce_only(p.side, p.quantity))
                .map(|p| p.id)
        } else {
            None
        };
        let cid = order.client_order_id();
        self.order_instance_stamps.borrow_mut().insert(
            cid,
            crate::bridge::StrategyInstanceIdentity {
                owner_strategy_id: strategy_id,
                owner_epoch,
                run_epoch,
            },
        );
        let mut bridge =
            try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(&strategy_id.inner())
                .ok_or_else(|| {
                    CommandError::new(
                        "strategy_not_found",
                        format!("Strategy bridge {strategy_id} is not active"),
                    )
                })?;
        bridge
            .submit_smart_order_child(order, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
    }

    /// Cancels an open smart-order child (manual or strategy-owned), working even after a strategy
    /// bridge has been detached or across a daemon restart.
    pub(crate) fn cancel_order_for_smart_order(&self, order: &OrderAny) -> anyhow::Result<()> {
        let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
        if order.strategy_id() == manual_sid {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            match try_get_actor_unchecked::<VeloManualDesk>(&key) {
                Some(mut desk) => desk.cancel_manual_order(order, None).map(|_| ()),
                None => Err(anyhow::anyhow!(
                    "VeloManualDesk actor missing while canceling child {}",
                    order.client_order_id()
                )),
            }
        } else {
            let cmd = TradingCommand::CancelOrder(CancelOrder::new(
                self.trader_id,
                None,
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.venue_order_id(),
                nautilus_core::UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
                None,
                None,
            ));
            msgbus::send_trading_command(MessagingSwitchboard::exec_engine_queue_execute(), cmd);
            Ok(())
        }
    }

    /// Recovers any persisted active smart-order parents from SQLite after startup reconciliation
    /// and emergency nuke recovery complete.
    pub async fn recover_smart_orders_on_startup(&self) {
        if let Some(mgr) = self.smart_order_manager()
            && let Err(err) = mgr.recover_from_db().await
        {
            eprintln!("velod live_host: smart-order startup recovery failed closed: {err}");
        }
    }

    /// Returns a [`crate::nuke_manager::NukeManager`] handle bound to this context.
    #[must_use]
    pub fn nuke_manager(&self) -> crate::nuke_manager::NukeManager<'_> {
        crate::nuke_manager::NukeManager::new(self)
    }

    /// Returns `true` while a crash-recoverable emergency `nuke` task is actively executing.
    #[must_use]
    pub fn is_nuke_in_progress(&self) -> bool {
        self.nuke_state.is_in_progress() || self.risk_gate.is_nuke_in_progress()
    }

    /// Returns the latest structured [`velo_command::protocol::NukeReport`] if a nuke task has
    /// run or been loaded from SQLite.
    #[must_use]
    pub fn latest_nuke_report(&self) -> Option<velo_command::protocol::NukeReport> {
        self.nuke_state.latest_report()
    }

    /// Resumes any incomplete persisted nuke task on startup (or preserves a
    /// `HaltedForManualReview` latch across restarts).
    pub async fn recover_nuke_task_on_startup(&self) -> Option<velo_command::protocol::NukeReport> {
        self.nuke_manager().recover_on_startup().await
    }

    /// Returns a pure in-memory [`DbHealthSummary`] snapshot for live DB-backed environments,
    /// or `None` for in-memory environments (`paper` / `replay`).
    #[must_use]
    pub fn db_health(&self) -> Option<DbHealthSummary> {
        self.intent_db
            .as_ref()
            .map(VeloIntentDatabase::health_snapshot)
    }

    /// Dynamically creates and starts a [`crate::bridge::VeloStrategyBridge`] on this `LiveNode`
    /// via Nautilus `Controller::create_strategy(bridge, true)`.
    pub fn attach_strategy(
        &self,
        bridge: crate::bridge::VeloStrategyBridge,
    ) -> Result<(), CommandError> {
        self.controller
            .borrow_mut()
            .create_strategy(bridge, true)
            .map(|_| ())
            .map_err(|e| CommandError::new("strategy_attach_failed", e.to_string()))
    }

    /// Dynamically stops and removes a strategy from this `LiveNode` via Nautilus `Controller`.
    pub fn remove_strategy(&self, strategy_id: &StrategyId) -> Result<(), CommandError> {
        let ctrl = self.controller.borrow_mut();
        let _ = ctrl.stop_strategy(strategy_id);
        ctrl.remove_strategy(strategy_id)
            .map_err(|e| CommandError::new("strategy_detach_failed", e.to_string()))
    }

    /// Returns the `VenueExtension` for `venue` (or the primary venue).
    #[must_use]
    pub fn extension(&self, venue: Option<Venue>) -> Option<Arc<dyn VenueExtension>> {
        let v = venue.unwrap_or(self.primary_venue);
        self.extensions.get(&v).cloned()
    }

    /// Ensures `LiveNode` is in `NodeState::Running` before admitting trading commands.
    pub fn require_running(&self) -> Result<(), CommandError> {
        if !self.is_running() {
            return Err(CommandError::new(
                "execution_initializing",
                "Live trading node is still initializing and reconciling",
            ));
        }
        Ok(())
    }

    /// Returns live [`RecoveryStatus`] reflecting `LiveNode` state, `OrderGate`s, and `VeloIntentDatabase`.
    #[must_use]
    pub fn recovery_status(&self) -> RecoveryStatus {
        let state = match self.node_handle.state() {
            NodeState::Idle | NodeState::Starting => RecoveryState::Initializing,
            NodeState::Running => {
                let rec_ready = self.recovery_gate.as_ref().is_none_or(|g| g.state().ready);
                if rec_ready && !self.risk_gate.account_reconcile_blocking() {
                    RecoveryState::Ready
                } else {
                    RecoveryState::WaitingForReconciliation
                }
            }
            _ => RecoveryState::Disabled,
        };
        let execution_connected = self
            .connection_gate
            .as_ref()
            .is_some_and(|g| g.state().ready);
        let use_readonly = self.is_blocking_db_op_in_flight();
        let pending_count = self
            .intent_db
            .as_ref()
            .and_then(|db| {
                if use_readonly {
                    db.list_order_intents_readonly().ok()
                } else {
                    db.list_order_intents().ok()
                }
            })
            .map_or(0, |rows| rows.len() as u32);
        let native_unconfirmed_count = self
            .intent_db
            .as_ref()
            .and_then(|db| {
                if use_readonly {
                    db.pending_native_attempts_readonly().ok()
                } else {
                    db.pending_native_attempts().ok()
                }
            })
            .map_or(0, |rows| rows.len() as u32);
        let nuke_task = self
            .nuke_state
            .status_summary(self.risk_gate.settings().paused);
        RecoveryStatus {
            state,
            pending_count,
            native_unconfirmed_count,
            orphan_open_order_count: self.risk_gate.orphan_open_order_count(),
            account_configured: self.connection_gate.is_some(),
            execution_connected,
            last_error: self.last_reconcile_error.borrow().clone().or_else(|| {
                self.smart_order_manager()
                    .and_then(|mgr| mgr.last_deferred_recovery_error())
            }),
            db: self.db_health(),
            nuke_task,
        }
    }

    /// Non-blocking async variant of [`Self::recovery_status`] for IPC handlers on `LocalSet`:
    /// uses immediate WAL read-only snapshots whenever any blocking DB op is in flight, and
    /// offloads FIFO reads onto `spawn_blocking` otherwise so `LocalSet` never stalls.
    pub async fn recovery_status_async(&self) -> RecoveryStatus {
        let state = match self.node_handle.state() {
            NodeState::Idle | NodeState::Starting => RecoveryState::Initializing,
            NodeState::Running => {
                let rec_ready = self.recovery_gate.as_ref().is_none_or(|g| g.state().ready);
                if rec_ready && !self.risk_gate.account_reconcile_blocking() {
                    RecoveryState::Ready
                } else {
                    RecoveryState::WaitingForReconciliation
                }
            }
            _ => RecoveryState::Disabled,
        };
        let execution_connected = self
            .connection_gate
            .as_ref()
            .is_some_and(|g| g.state().ready);
        let (pending_count, native_unconfirmed_count) = match self.intent_db.clone() {
            Some(db) if self.is_blocking_db_op_in_flight() => (
                db.list_order_intents_readonly()
                    .ok()
                    .map_or(0, |rows| rows.len() as u32),
                db.pending_native_attempts_readonly()
                    .ok()
                    .map_or(0, |rows| rows.len() as u32),
            ),
            Some(db) => tokio::task::spawn_blocking(move || {
                let pending = db
                    .list_order_intents()
                    .ok()
                    .map_or(0, |rows| rows.len() as u32);
                let native = db
                    .pending_native_attempts()
                    .ok()
                    .map_or(0, |rows| rows.len() as u32);
                (pending, native)
            })
            .await
            .unwrap_or((0, 0)),
            None => (0, 0),
        };
        let nuke_task = self
            .nuke_state
            .status_summary(self.risk_gate.settings().paused);
        RecoveryStatus {
            state,
            pending_count,
            native_unconfirmed_count,
            orphan_open_order_count: self.risk_gate.orphan_open_order_count(),
            account_configured: self.connection_gate.is_some(),
            execution_connected,
            last_error: self.last_reconcile_error.borrow().clone().or_else(|| {
                self.smart_order_manager()
                    .and_then(|mgr| mgr.last_deferred_recovery_error())
            }),
            db: self.db_health(),
            nuke_task,
        }
    }

    /// Builds a strict [`velo_engine_core::risk_gate::OrderBookFreshness`] snapshot from the
    /// current realtime clock, market-data feed readiness gate, and two-sided quote.
    #[must_use]
    pub fn order_book_freshness(
        &self,
        _instrument_id: InstrumentId,
        quote: Option<nautilus_model::data::QuoteTick>,
    ) -> velo_engine_core::risk_gate::OrderBookFreshness {
        let feed_ready = self.market_gate.as_ref().is_none_or(|g| g.state().ready);
        velo_engine_core::risk_gate::OrderBookFreshness {
            quote,
            now_ns: get_atomic_clock_realtime().get_time_ns().as_u64(),
            feed_connected: feed_ready,
            sequence_recovered: feed_ready,
        }
    }

    /// Returns persisted pending order intents and unconfirmed `OutcomeUnknown` native attempts
    /// from `VeloIntentDatabase` (displayed by `query pending`).
    #[must_use]
    pub fn pending_orders(&self) -> PendingOrders {
        self.try_pending_orders().unwrap_or(PendingOrders {
            total: 0,
            orders: Vec::new(),
        })
    }

    /// Non-blocking async variant of [`Self::pending_orders`] for IPC handlers on `LocalSet`.
    pub async fn pending_orders_async(&self) -> PendingOrders {
        self.try_pending_orders_async()
            .await
            .unwrap_or(PendingOrders {
                total: 0,
                orders: Vec::new(),
            })
    }

    /// Fallible variant of [`Self::pending_orders`] that propagates SQLite intent-journal
    /// read errors instead of silently treating an unreadable journal as empty.
    pub fn try_pending_orders(&self) -> Result<PendingOrders, String> {
        let mut orders = Vec::new();
        if let Some(db) = &self.intent_db {
            let use_readonly = self.is_blocking_db_op_in_flight();
            let intent_rows = if use_readonly {
                db.list_order_intents_readonly()
            } else {
                db.list_order_intents()
            }
            .map_err(|e| format!("Failed to read order_intents journal: {e}"))?;
            for row in intent_rows {
                orders.push(PendingOrder {
                    request_id: row.client_order_id.to_string(),
                    cloid: Some(row.cloid),
                    instrument: Some(row.instrument_id.to_string()),
                    intent: format!("{} {} {}", row.order_type, row.side, row.qty),
                });
            }
            let native_rows = if use_readonly {
                db.pending_native_attempts_readonly()
            } else {
                db.pending_native_attempts()
            }
            .map_err(|e| format!("Failed to read native_order_attempts journal: {e}"))?;
            for row in native_rows {
                orders.push(PendingOrder {
                    request_id: format!("TWAP-UNKNOWN-{}", row.sequence),
                    cloid: None,
                    instrument: Some(row.instrument_id),
                    intent: row.intent,
                });
            }
        }
        Ok(PendingOrders {
            total: orders.len() as u32,
            orders,
        })
    }

    /// Non-blocking async variant of [`Self::try_pending_orders`] offloading FIFO reads onto
    /// `spawn_blocking` (or using immediate WAL read-only snapshots when a blocking DB op is in
    /// flight).
    pub async fn try_pending_orders_async(&self) -> Result<PendingOrders, String> {
        let Some(db) = self.intent_db.clone() else {
            return Ok(PendingOrders {
                total: 0,
                orders: Vec::new(),
            });
        };
        let (intent_rows, native_rows) = if self.is_blocking_db_op_in_flight() {
            let intents = db
                .list_order_intents_readonly()
                .map_err(|e| format!("Failed to read order_intents journal: {e}"))?;
            let native = db
                .pending_native_attempts_readonly()
                .map_err(|e| format!("Failed to read native_order_attempts journal: {e}"))?;
            (intents, native)
        } else {
            tokio::task::spawn_blocking(move || {
                let intents = db
                    .list_order_intents()
                    .map_err(|e| format!("Failed to read order_intents journal: {e}"))?;
                let native = db
                    .pending_native_attempts()
                    .map_err(|e| format!("Failed to read native_order_attempts journal: {e}"))?;
                Ok::<_, String>((intents, native))
            })
            .await
            .map_err(|e| format!("Failed to read intent journal task: {e}"))??
        };
        let mut orders = Vec::with_capacity(intent_rows.len() + native_rows.len());
        for row in intent_rows {
            orders.push(PendingOrder {
                request_id: row.client_order_id.to_string(),
                cloid: Some(row.cloid),
                instrument: Some(row.instrument_id.to_string()),
                intent: format!("{} {} {}", row.order_type, row.side, row.qty),
            });
        }
        for row in native_rows {
            orders.push(PendingOrder {
                request_id: format!("TWAP-UNKNOWN-{}", row.sequence),
                cloid: None,
                instrument: Some(row.instrument_id),
                intent: row.intent,
            });
        }
        Ok(PendingOrders {
            total: orders.len() as u32,
            orders,
        })
    }

    pub(super) fn require_extension(
        &self,
        venue: Venue,
    ) -> Result<Arc<dyn VenueExtension>, CommandError> {
        self.extensions.get(&venue).cloned().ok_or_else(|| {
            CommandError::new(
                "unsupported_venue",
                format!("No venue extension registered for {venue}"),
            )
        })
    }
}
