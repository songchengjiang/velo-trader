use std::{sync::Arc, time::Duration};

use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_live::node::NodeState;
use nautilus_model::{
    events::AccountState,
    identifiers::{InstrumentId, PositionId, StrategyId},
    orders::{Order, OrderAny},
    types::Currency,
};
use rust_decimal::Decimal;
use velo_command::protocol::{CommandError, RecoveryState, RecoveryStatus, RiskStatus};
use velo_venues::HyperliquidAdapter;

use crate::{manual_desk::MANUAL_DESK_STRATEGY_ID, risk_guard::VeloRiskGuard};

use super::LiveNodeContext;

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
    /// Persists global pause state (off-thread via `spawn_blocking`) and syncs Nautilus `RiskEngine`.
    pub async fn set_risk_paused_async(&self, paused: bool) -> Result<RiskStatus, CommandError> {
        let gate = self.execution.risk_gate.clone();
        let status = tokio::task::spawn_blocking(move || gate.set_paused(paused, None))
            .await
            .map_err(|e| {
                CommandError::new(
                    "risk_unavailable",
                    format!("risk persistence task failed: {e}"),
                )
            })??;
        self.execution
            .risk_gate
            .sync_to_risk_engine(&self.node.risk_engine);
        if !paused {
            self.execution.nuke_state.sync_latched_flag(false);
        }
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
    pub fn risk_gate(&self) -> VeloRiskGuard {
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

    pub(super) fn update_risk_equity(&self, state: Option<&AccountState>, event_ms: u64) {
        if self.venue.live_execution_enabled && self.venue.adapter.is_some() {
            if self.require_current_account().is_err() {
                return;
            }
            let Some((equity, basis)) = state.and_then(|report| {
                self.venue
                    .adapter
                    .as_ref()?
                    .execution_handle()?
                    .gates
                    .take_account_valuation(
                        report.ts_event,
                        &self.node.cache.borrow(),
                        self.account_id,
                        self.primary_venue,
                    )
            }) else {
                return;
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
    pub(super) fn account_snapshot_current(&self) -> bool {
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
