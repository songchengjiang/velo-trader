use std::{sync::Arc, time::Duration};

use nautilus_common::actor::registry::try_get_actor_unchecked;
use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_live::node::NodeState;
use nautilus_model::{
    identifiers::{InstrumentId, StrategyId, Venue},
    orders::{Order, OrderAny},
};
use ustr::Ustr;
use velo_command::protocol::{
    CommandError, DbHealthSummary, PendingOrders, RecoveryState, RecoveryStatus, RiskStatus,
};
use velo_venues::VenueExtension;

use crate::{
    manual_desk::{MANUAL_DESK_STRATEGY_ID, VeloManualDesk},
    risk_gate::{
        PauseApplyOutcome, PendingResumeArmOutcome, PreparedPauseTransition, RiskAdmissionGate,
    },
    risk_store::AccountRiskSettings,
};

use super::LiveNodeContext;

struct InFlightPauseOp {
    ctx: LiveNodeContext,
    transition: PreparedPauseTransition,
    paused: bool,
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
            db_wait: _,
        } = self;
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
                ctx.complete_pending_resume_if_ready();
                Err(err)
            }
        }
    }

    async fn complete_detached(mut self) {
        let join_res = (&mut self.db_wait).await;
        let _ = self.finish_with_join_result(join_res);
    }
}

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
        let db_wait = tokio::task::spawn_blocking(move || store.set_risk_paused_with_seq(paused));
        let mut cancel_safe = CancelSafePauseOp {
            op: Some(InFlightPauseOp {
                ctx: self.clone(),
                transition,
                paused,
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
            (true, PauseApplyOutcome::Applied) => {}
            (false, PauseApplyOutcome::Applied) => {
                self.apply_resume_side_effects();
            }
            (
                false,
                PauseApplyOutcome::AppliedDeferred {
                    issue_seq,
                    commit_seq,
                },
            ) => {
                if let PendingResumeArmOutcome::ReadyNow =
                    self.risk_gate.arm_pending_resume(issue_seq, commit_seq)
                {
                    self.apply_resume_side_effects();
                }
            }
            (_, PauseApplyOutcome::Superseded) => {
                self.complete_pending_resume_if_ready();
            }
            (true, PauseApplyOutcome::AppliedDeferred { .. }) => {}
        }
    }

    pub(crate) fn apply_resume_side_effects(&self) {
        self.risk_gate.sync_to_risk_engine(&self.risk_engine, &[]);
        self.nuke_state.sync_latched_flag(false);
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

    /// Submits a reduce-only emergency close order through `VeloManualDesk`.
    pub(crate) fn submit_emergency_close_order(
        &self,
        order: OrderAny,
        params: Option<Params>,
    ) -> Result<(), CommandError> {
        let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
        let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
            CommandError::new("desk_unavailable", "VeloManualDesk actor is not registered")
        })?;
        let position_id = {
            let cache = self.cache.borrow();
            cache
                .positions_open(None, Some(&order.instrument_id()), None, None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero() && order.would_reduce_only(p.side, p.quantity))
                .map(|p| p.id)
        };
        desk.submit_manual_order(order, position_id, None, params)
            .map(|_| ())
            .map_err(|e| CommandError::new("close_submit_failed", e.to_string()))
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
    /// (e.g. `VeloStrategySupervisor`).
    pub fn register_emergency_participant(
        &self,
        participant: std::rc::Weak<dyn crate::nuke_manager::EmergencyStopParticipant>,
    ) {
        self.nuke_state.register_participant(participant);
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

    /// Returns `None` (SQLite intent DB has been removed).
    #[must_use]
    pub fn db_health(&self) -> Option<DbHealthSummary> {
        None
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

    /// Returns live [`RecoveryStatus`] reflecting `LiveNode` state and `OrderGate`s.
    #[must_use]
    pub fn recovery_status(&self) -> RecoveryStatus {
        self.recovery_status_with_counts(0, 0)
    }

    /// Async variant of [`Self::recovery_status`] for IPC handlers on `LocalSet`.
    pub async fn recovery_status_async(&self) -> RecoveryStatus {
        self.recovery_status_with_counts(0, 0)
    }

    // Sample readiness and diagnostics together, after any asynchronous SQLite reads.
    fn recovery_status_with_counts(
        &self,
        pending_count: u32,
        native_unconfirmed_count: u32,
    ) -> RecoveryStatus {
        let state = match self.node_handle.state() {
            NodeState::Idle | NodeState::Starting => RecoveryState::Initializing,
            NodeState::Running => {
                let rec_ready = self.recovery_gate.as_ref().is_none_or(|g| g.state().ready);
                // The TWAP and open-order futures can clear their individual latches
                // before their joined retry publishes its result and syncs RiskEngine.
                let retry_pending = self.last_reconcile_error.borrow().is_some()
                    && self.reconcile_lock.try_lock().is_err();
                if rec_ready && !retry_pending && !self.risk_gate.account_reconcile_blocking() {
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
            last_error: self.last_reconcile_error.borrow().clone(),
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

    /// Returns in-flight pending orders (empty now that SQLite intent journaling is removed).
    #[must_use]
    pub fn pending_orders(&self) -> PendingOrders {
        PendingOrders {
            total: 0,
            orders: Vec::new(),
        }
    }

    pub async fn pending_orders_async(&self) -> PendingOrders {
        self.pending_orders()
    }

    pub fn try_pending_orders(&self) -> Result<PendingOrders, String> {
        Ok(self.pending_orders())
    }

    pub async fn try_pending_orders_async(&self) -> Result<PendingOrders, String> {
        Ok(self.pending_orders())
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
