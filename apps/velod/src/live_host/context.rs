use std::{sync::Arc, time::Duration};

use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_live::node::NodeState;
use nautilus_model::{
    enums::TradingState,
    events::AccountState,
    identifiers::{InstrumentId, PositionId, StrategyId},
    orders::{Order, OrderAny},
    types::Currency,
};
use rust_decimal::Decimal;
use velo_command::protocol::{CommandError, RecoveryState, RecoveryStatus, RiskStatus};
use velo_live_core::risk_supervisor::{PreparedResume, ResumeEpoch};
use velo_storage::{AuditEvent, AuditRecord};
use velo_venues::HyperliquidAdapter;

use crate::{manual_desk::MANUAL_DESK_STRATEGY_ID, risk_guard::LiveRiskSupervisor};

use super::LiveNodeContext;

fn persistence_error(error: tokio::task::JoinError) -> CommandError {
    CommandError::new(
        "risk_unavailable",
        format!("Risk persistence task failed: {error}"),
    )
}

impl LiveNodeContext {
    /// Scope diagnostic strategy history to the actual venue account where available.
    pub fn strategy_account_scope(&self) -> String {
        self.venue
            .adapter
            .as_ref()
            .and_then(|adapter| adapter.account_address())
            .unwrap_or_else(|| self.account_id.to_string())
    }

    pub fn state_version(&self) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
        self.execution.state_version.clone()
    }
    fn check_resume(&self) -> Result<(), CommandError> {
        if self.is_nuke_in_progress() || self.execution.nuke_state.blocks_resume() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Emergency cancellation is still in progress",
            ));
        }
        if self.require_current_account().is_err() || self.execution.risk_gate.reconcile_blocking()
        {
            return Err(CommandError::new(
                "reconciliation_required",
                "Account reconciliation has not completed; cannot resume opening orders.",
            ));
        }
        Ok(())
    }

    fn sync_current_trading_state(&self) {
        // A late receipt may belong to a previous command. Never project the
        // requested state or release a report latch from a receipt.
        let state = if self.execution.risk_gate.is_paused()
            || self.execution.nuke_state.blocks_opening()
            || self.execution.risk_gate.reconcile_blocking()
            || self.require_current_account().is_err()
        {
            TradingState::Reducing
        } else {
            TradingState::Active
        };
        let mut engine = self.node.risk_engine.borrow_mut();
        if engine.trading_state() != state {
            engine.set_trading_state(state);
        }
    }

    pub async fn set_risk_paused_async(&self, paused: bool) -> Result<RiskStatus, CommandError> {
        let result = if paused {
            self.halt_trading().await
        } else {
            self.resume_trading().await
        };
        self.sync_current_trading_state();
        result
    }

    async fn halt_trading(&self) -> Result<RiskStatus, CommandError> {
        let halt = self
            .execution
            .risk_gate
            .begin_halt(Some(&self.node.risk_engine));
        #[cfg(test)]
        let mut hook = super::tests::resume_races::take_hook();
        #[cfg(test)]
        let sync_hook = hook.take_if(|h| h.before_sync());
        let result = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(h) = hook {
                return h.run_blocked(|| halt.persist());
            }
            halt.persist()
        })
        .await
        .map_err(persistence_error)?;
        #[cfg(test)]
        if let Some(h) = sync_hook {
            h.wait().await;
        }
        result.map(|_| self.execution.risk_gate.status())
    }

    async fn resume_trading(&self) -> Result<RiskStatus, CommandError> {
        // No yield between sampling, account checks and accepting the command.
        let gate = self.execution.risk_gate.clone();
        self.check_resume()?;
        let expected = gate.resume_epoch()?;
        #[cfg(test)]
        let mut hook = super::tests::resume_races::take_hook();
        #[cfg(test)]
        let sync_hook = hook.take_if(|h| h.before_sync());
        #[cfg(test)]
        let publish_hook = hook.take_if(|h| h.before_publish());
        let mut staged = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(h) = hook.take_if(|h| h.before_persist()) {
                h.run_blocked(|| ());
            }
            let staged = gate.prepare_resume(expected)?;
            #[cfg(test)]
            if let Some(h) = hook {
                h.run_blocked(|| ());
            }
            staged.verify()?;
            Ok::<_, CommandError>(staged)
        })
        .await
        .map_err(persistence_error)??;
        #[cfg(test)]
        if let Some(h) = sync_hook {
            h.wait().await;
        }

        self.check_resume()?;
        staged.commit()?;
        // Before commit, cancellation just drops the staged state. Afterwards
        // the node owns publication and its LocalSet acknowledgement, even if
        // the IPC client disconnects. Never hold a slow lock on this thread.
        let ctx = self.clone();
        let status = tokio::task::spawn_local(async move {
            #[cfg(test)]
            let done = match publish_hook {
                Some(h) => Some(h.wait().await),
                None => None,
            };
            let result = ctx.publish_resume(staged, expected).await;
            ctx.sync_current_trading_state();
            #[cfg(test)]
            if let Some(done) = done {
                let _ = done.send(());
            }
            result
        })
        .await
        .map_err(persistence_error)??;
        self.execution.risk_gate.check_resume_receipt(expected)?;
        Ok(status)
    }

    async fn publish_resume(
        &self,
        mut staged: PreparedResume,
        expected: ResumeEpoch,
    ) -> Result<RiskStatus, CommandError> {
        let staged = tokio::task::spawn_blocking(move || {
            staged.publish()?;
            Ok::<_, CommandError>(staged)
        })
        .await
        .map_err(persistence_error)??;
        if self.is_nuke_in_progress() || self.execution.nuke_state.blocks_resume() {
            return Err(CommandError::new(
                "resume_superseded",
                "Resume was published but a newer emergency freeze superseded it",
            ));
        }
        let status = staged.finish_if_ready(self.require_current_account().is_ok())?;
        self.execution.risk_gate.check_resume_receipt(expected)?;
        self.execution.nuke_state.sync_latched_flag(false);
        Ok(status)
    }

    /// Returns `true` when `LiveNode` has completed startup connect + reconciliation.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.node.node_handle.state() == NodeState::Running
    }

    /// Waits until `LiveNode` reaches `NodeState::Running` (or fails/times out).
    pub async fn wait_until_running(&self, max_wait: Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + max_wait;
        loop {
            match self.node.node_handle.state() {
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

    #[must_use]
    pub fn risk_gate(&self) -> LiveRiskSupervisor {
        self.execution.risk_gate.clone()
    }

    pub(crate) fn submit_emergency_close_order(
        &self,
        order: OrderAny,
        position_id: PositionId,
        params: Option<Params>,
    ) -> Result<(), CommandError> {
        let owner = order.strategy_id();
        if !order.is_reduce_only()
            || owner.is_external()
            || !self
                .node
                .cache
                .borrow()
                .position(&position_id)
                .is_some_and(|p| {
                    p.account_id == self.account_id
                        && p.strategy_id == owner
                        && p.instrument_id == order.instrument_id()
                        && order.would_reduce_only(p.side, p.quantity)
                })
        {
            return Err(CommandError::new(
                "invalid_close_target",
                "Position changed or owner unknown",
            ));
        }
        if owner.as_str() == MANUAL_DESK_STRATEGY_ID {
            super::actors::manual(|desk| {
                desk.submit_manual_order(order, Some(position_id), None, params)
                    .map(|_| ())
            })
            .ok_or_else(|| {
                CommandError::new("desk_unavailable", "VeloManualDesk actor is not registered")
            })?
        } else {
            super::actors::strategy(owner, |bridge| {
                bridge.submit_strategy_order_ff(order, Some(position_id), None, params)
            })
            .ok_or_else(|| {
                CommandError::new(
                    "strategy_not_found",
                    format!("Inactive position owner {owner}"),
                )
            })?
        }
        .map_err(|e| CommandError::new("close_submit_failed", e.to_string()))
    }

    pub fn register_emergency_participant(
        &self,
        participant: std::rc::Weak<dyn crate::nuke_manager::EmergencyStopParticipant>,
    ) {
        self.execution.nuke_state.register_participant(participant);
    }

    #[must_use]
    pub fn nuke_manager(&self) -> crate::nuke_manager::NukeManager<'_> {
        crate::nuke_manager::NukeManager::new(self)
    }

    #[must_use]
    pub fn is_nuke_in_progress(&self) -> bool {
        self.execution.nuke_state.is_in_progress()
    }

    #[must_use]
    pub fn latest_nuke_report(&self) -> Option<velo_command::protocol::NukeReport> {
        self.execution.nuke_state.latest_report()
    }

    pub fn attach_strategy(
        &self,
        bridge: crate::bridge::VeloStrategyBridge,
    ) -> Result<(), CommandError> {
        self.ensure_fault_cleanup_complete(bridge.strategy_id())?;
        self.node
            .controller
            .borrow_mut()
            .create_strategy(bridge, true)
            .map(|_| ())
            .map_err(|e| CommandError::new("strategy_attach_failed", e.to_string()))
    }

    pub fn remove_strategy(&self, strategy_id: &StrategyId) -> Result<(), CommandError> {
        let ctrl = self.node.controller.borrow_mut();
        let _ = ctrl.stop_strategy(strategy_id);
        // Stop dispatch immediately. A forced close still needs the registered
        // owner until the account sweep has finished, including on cancellation.
        if self.execution.nuke_state.defer_removal(*strategy_id) {
            return Ok(());
        }
        ctrl.remove_strategy(strategy_id)
            .map_err(|e| CommandError::new("strategy_detach_failed", e.to_string()))
    }

    pub fn require_running(&self) -> Result<(), CommandError> {
        if !self.is_running() {
            return Err(CommandError::new(
                "execution_initializing",
                "Live trading node is still initializing and reconciling",
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn recovery_status(&self) -> RecoveryStatus {
        let dms_blocked = self
            .venue
            .opening_gate
            .as_ref()
            .is_some_and(|g| !g.dms_ready());
        let state = match self.node.node_handle.state() {
            NodeState::Idle | NodeState::Starting => RecoveryState::Initializing,
            NodeState::Running => {
                let last_error = self.execution.last_reconcile_error.borrow();
                let retry_pending =
                    last_error.is_some() && self.execution.reconcile_lock.try_lock().is_err();
                // A failed Paper consumer cannot be repaired by account reconciliation.
                let paper_failed =
                    self.venue.paper_funding_unsettled.is_some() && last_error.is_some();
                if !dms_blocked
                    && !paper_failed
                    && self.venue.recovery_ready()
                    && !retry_pending
                    && !self.execution.risk_gate.reconcile_blocking()
                {
                    RecoveryState::Ready
                } else {
                    RecoveryState::WaitingForReconciliation
                }
            }
            _ => RecoveryState::Disabled,
        };
        let execution_connected = self
            .venue
            .connection_gate
            .as_ref()
            .is_some_and(|g| g.state().ready);
        let nuke_task = self
            .execution
            .nuke_state
            .status_summary(self.execution.risk_gate.is_paused());
        RecoveryStatus {
            state,
            pending_count: 0,
            native_unconfirmed_count: self.execution.twaps.borrow().unconfirmed_count(),
            orphan_open_order_count: 0,
            unverified_fault_orders: self.execution.fault_orders.borrow().unverified_count(),
            account_configured: self.venue.connection_gate.is_some(),
            funding_unsettled: self
                .venue
                .paper_funding_unsettled
                .as_ref()
                .is_some_and(|s| s.load(std::sync::atomic::Ordering::Acquire)),
            execution_connected,
            execution_health: self
                .venue
                .adapter
                .as_ref()
                .and_then(|a| a.execution_health()),
            last_error: self
                .execution
                .last_reconcile_error
                .borrow()
                .clone()
                .or_else(|| {
                    dms_blocked.then(|| "DMS unconfirmed or expired, opening orders blocked".into())
                }),
            nuke_task,
        }
    }

    /// Await the completion of account reconciliation after a dirty event.
    /// The permit is released after both the ledger and status have been published.
    pub async fn wait_for_reconciliation(&self) {
        while !matches!(self.recovery_status().state, RecoveryState::Ready) {
            self.execution.reconcile_lock.released.notified().await;
        }
    }

    pub async fn recovery_status_async(&self) -> RecoveryStatus {
        self.recovery_status()
    }

    #[must_use]
    pub fn order_book_freshness(
        &self,
        _instrument_id: InstrumentId,
        quote: Option<nautilus_model::data::QuoteTick>,
    ) -> velo_engine_core::risk_guard::OrderBookFreshness {
        let feed_ready = self
            .venue
            .market_gate
            .as_ref()
            .is_none_or(|g| g.state().ready);
        velo_engine_core::risk_guard::OrderBookFreshness {
            quote,
            now_ns: get_atomic_clock_realtime().get_time_ns().as_u64(),
            feed_connected: feed_ready,
            sequence_recovered: feed_ready,
        }
    }

    fn simulated_equity_usdc(&self, state: Option<&AccountState>) -> Option<Decimal> {
        let base = state
            .and_then(|s| {
                s.balances
                    .iter()
                    .find(|b| b.currency == Currency::USDC())
                    .map(|b| b.total.as_decimal())
            })
            .or_else(|| {
                self.node
                    .cache
                    .borrow()
                    .account_for_venue(&self.primary_venue)
                    .and_then(|a| a.balance(Some(Currency::USDC())).copied())
                    .map(|b| b.total.as_decimal())
            })?;
        if self.node.cache.borrow().positions_open_count(
            Some(&self.primary_venue),
            None,
            None,
            Some(&self.account_id),
            None,
        ) == 0
        {
            return Some(base);
        }
        // Missing portfolio data must not silently erase an unrealized loss.
        let mut portfolio = self.node.portfolio.try_borrow_mut().ok()?;
        let pnls = portfolio.unrealized_pnls(&self.primary_venue, Some(&self.account_id), None)?;
        Some(base + pnls.get(&Currency::USDC())?.as_decimal())
    }

    // Account callbacks and the recovery watcher run on the same LocalSet.
    // Re-read the latch here: a queued notification can outlive its recovery.
    pub(super) fn observe_valuation_overflow(&self) {
        const REASON: &str =
            "Account valuation queue overflow (64 unread reports), full reconciliation required";
        let Some(handle) = self
            .venue
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
        else {
            return;
        };
        let gates = &handle.gates;
        let mut alert = gates.take_valuation_overflow_alert();
        if gates.valuation_overflow() {
            if !self.execution.risk_gate.reconcile_blocking() {
                self.execution.risk_gate.set_reconcile_blocking(true);
            }
            self.sync_current_trading_state();
            let mut error = self.execution.last_reconcile_error.borrow_mut();
            if alert || error.is_none() {
                *error = Some(REASON.to_owned());
            }
        }
        while alert {
            if !self
                .execution
                .audit_log
                .try_record(AuditRecord::now(AuditEvent::RiskBreach {
                    rule: "valuation_overflow".into(),
                    detail: REASON.into(),
                    strategy_id: None,
                }))
            {
                // The next watcher tick can retry a saturated audit sink.
                gates.retry_valuation_overflow_alert();
                break;
            }
            alert = gates.take_valuation_overflow_alert();
        }
    }

    pub(super) fn update_risk_equity(&self, state: Option<&AccountState>, event_ms: u64) {
        if self.venue.live_execution_enabled && self.venue.adapter.is_some() {
            let Some(handle) = self
                .venue
                .adapter
                .as_ref()
                .and_then(|a| a.execution_handle())
            else {
                return;
            };
            let Some(report) = state else {
                self.observe_valuation_overflow();
                return;
            };
            // Inspect the gap before requiring a current account: overflow
            // synchronously revokes that very snapshot on the socket thread.
            let (equity, basis) = match handle.gates.take_account_valuation(
                report.ts_event,
                &self.node.cache.borrow(),
                self.account_id,
                self.primary_venue,
            ) {
                Err(_) => return self.observe_valuation_overflow(),
                Ok(Some(value)) if self.require_current_account().is_ok() => value,
                Ok(_) => return,
            };
            self.execution
                .risk_gate
                .on_account_valuation(equity, basis.ts_ns, &basis.marks);
        } else if let Some(eq) = self.simulated_equity_usdc(state) {
            self.execution.risk_gate.on_equity_at(eq, event_ms);
        }
        if self.execution.risk_gate.is_paused()
            && self.node.risk_engine.borrow().trading_state()
                != nautilus_model::enums::TradingState::Reducing
        {
            self.execution
                .risk_gate
                .sync_to_risk_engine(&self.node.risk_engine);
        }
    }
}

impl super::VenueRuntime {
    // Simulation has no external connection or recovery gate. When a gate is
    // present its generation must have its own reconciled account snapshot.
    pub(crate) fn account_snapshot_current(&self) -> bool {
        self.opening_gate
            .as_ref()
            .is_none_or(|g| g.account_snapshot_current())
    }

    pub(super) fn recovery_ready(&self) -> bool {
        self.recovery_gate.as_ref().is_none_or(|g| g.state().ready)
            && self.account_snapshot_current()
    }

    pub(super) fn disconnected(&self) -> bool {
        self.connection_gate
            .as_ref()
            .is_some_and(|g| !g.state().ready)
    }

    pub(super) fn require_adapter(
        &self,
        venue: nautilus_model::identifiers::Venue,
    ) -> Result<Arc<HyperliquidAdapter>, CommandError> {
        self.adapter.clone().ok_or_else(|| {
            CommandError::new(
                "unsupported_venue",
                format!("No Hyperliquid adapter configured for {}", venue),
            )
        })
    }
}
