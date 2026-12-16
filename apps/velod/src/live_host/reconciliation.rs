use std::time::Duration;

use nautilus_core::Params;
use nautilus_execution::reconciliation::create_incremental_inferred_fill;
use nautilus_model::{
    data::QuoteTick,
    events::OrderEventAny,
    identifiers::ClientId,
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
};
use tokio::time::{Instant, timeout};
use velo_command::protocol::CommandError;
use velo_engine_core::risk_gate::{ProposedRiskOrder, extract_opening_price_checks};

use super::{LiveNodeContext, VENUE_QUERY_TIMEOUT};

const READY_SIGNAL_HEADROOM: Duration = Duration::from_secs(1);

pub(crate) fn compute_effective_reconcile_grace(
    configured_grace: Duration,
    startup_deadline: Option<Instant>,
    now: Instant,
) -> Duration {
    let Some(deadline) = startup_deadline else {
        return configured_grace;
    };
    let remaining = deadline.saturating_duration_since(now);
    if remaining <= READY_SIGNAL_HEADROOM {
        return Duration::ZERO;
    }
    configured_grace.min(remaining.saturating_sub(READY_SIGNAL_HEADROOM.min(remaining / 4)))
}

impl LiveNodeContext {
    pub(super) fn admit_with_price_guard(
        &self,
        inst: &InstrumentAny,
        orders: &[OrderAny],
        params: Option<&Params>,
        quote: Option<QuoteTick>,
        risk: &[ProposedRiskOrder],
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let price_checks = extract_opening_price_checks(orders, params, inst, quote);
        if self
            .connection_gate
            .as_ref()
            .is_some_and(|g| !g.state().ready)
        {
            return Err(CommandError::new(
                "execution_disconnected",
                "Execution client is disconnected; refusing order submission.",
            ));
        }
        let book = self.order_book_freshness(inst.id(), quote);
        self.risk_gate
            .admit_with_price_guard(risk, &price_checks, Some(&book), leg_count)
    }

    pub async fn reconcile_account_recovery(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        self.run_account_recovery_locked().await
    }

    pub(super) async fn reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        if !self.risk_gate.reconcile_blocking() {
            return Ok(());
        }
        self.run_account_recovery_locked().await
    }

    async fn run_account_recovery_locked(&self) -> Result<(), String> {
        if !self.live_execution_enabled || self.adapter.is_none() {
            self.risk_gate.set_reconcile_blocking(false);
            return Ok(());
        }
        self.risk_gate.set_reconcile_blocking(true);
        let result = self.sync_reconciled_account().await;
        self.risk_gate.set_reconcile_blocking(result.is_err());
        self.risk_gate.sync_to_risk_engine(&self.risk_engine);
        *self.last_reconcile_error.borrow_mut() = result.as_ref().err().cloned();
        result
    }

    // Hyperliquid reports resting partials as open. Their cumulative fills are
    // already in the venue net position, so project only onto the native order.
    fn project_startup_partial(&self, report: &OrderStatusReport) -> Result<(), String> {
        let oid = report.venue_order_id;
        let event = {
            let cache = self.cache.borrow();
            let order = cache
                .client_order_id(&oid)
                .and_then(|id| cache.order(id))
                .ok_or_else(|| format!("Missing startup order {oid}"))?;
            if order.account_id() != Some(self.account_id)
                || order.instrument_id() != report.instrument_id
            {
                return Err(format!("Unexpected startup order {oid}"));
            }
            if order.filled_qty() >= report.filled_qty {
                return Ok(());
            }
            let instrument = cache
                .instrument(&report.instrument_id)
                .ok_or_else(|| format!("Missing instrument for startup order {oid}"))?;
            create_incremental_inferred_fill(
                &order,
                report,
                &self.account_id,
                instrument,
                report.ts_init,
                None,
            )
        };
        let Some(OrderEventAny::Filled(fill)) = event else {
            return Err(format!("Cannot restore filled quantity for {oid}"));
        };
        self.exec_engine
            .borrow_mut()
            .project_reconciliation_fill(&fill);
        if self
            .cache
            .borrow()
            .order(&fill.client_order_id)
            .is_none_or(|o| o.filled_qty() != report.filled_qty)
        {
            return Err(format!("Unresolved startup order {oid}"));
        }
        Ok(())
    }

    async fn sync_reconciled_account(&self) -> Result<(), String> {
        if !self.is_running() {
            return Err("Waiting for Nautilus startup reconciliation".into());
        }
        let handle = self
            .adapter
            .as_ref()
            .and_then(|a| a.execution_handle())
            .ok_or("Missing execution client")?;
        let gates = &handle.gates;
        let connection = gates.connection.state();
        if !connection.ready {
            return Err("Execution disconnected before account reconciliation".into());
        }
        let generation = connection.generation;
        let current = || {
            let state = gates.connection.state();
            state.ready && state.generation == generation
        };

        // LiveNode has already applied the startup mass status before entering Running.
        // A new connection first replays missed executions via the private stream.
        if let Some(partials) = gates.startup_partials(generation) {
            for report in partials {
                self.project_startup_partial(&report)?;
            }
        } else if !gates.opening.account_snapshot_current() {
            let recovery = gates.recovery.state();
            if !recovery.ready {
                return Err("Waiting for private stream recovery".into());
            }
            let revision = self.execution_revision.get();
            let (mass, account, equity) = timeout(
                VENUE_QUERY_TIMEOUT,
                handle.reconnect_snapshot(ClientId::from(self.primary_venue.as_str())),
            )
            .await
            .map_err(|_| "Reconnect snapshot timed out")?
            .map_err(|e| format!("Reconnect snapshot failed: {e:#}"))?;
            let recovered = gates.recovery.state();
            if !current()
                || !recovered.ready
                || recovered.generation != recovery.generation
                || self.execution_revision.get() != revision
            {
                return Err("Execution changed during reconnect, retrying".into());
            }
            if mass.venue != self.primary_venue
                || mass.account_id != self.account_id
                || account.account_id != self.account_id
                || account.balances.is_empty()
            {
                return Err("Invalid reconnect account snapshot".into());
            }
            self.exec_engine
                .borrow_mut()
                .reconcile_execution_mass_status(&mass);
            handle
                .check_reconnect_cache(&self.cache.borrow(), &mass)
                .map_err(|e| e.to_string())?;
            self.portfolio.borrow_mut().update_account(&account);
            if let Some(equity) = equity {
                gates.set_latest_equity_usdc(equity);
            }
        }
        {
            let cache = self.cache.borrow();
            if cache
                .account(&self.account_id)
                .is_none_or(|a| a.balances().is_empty())
            {
                return Err("Waiting for Nautilus account balances".into());
            }
            self.risk_gate.sync_account_from_cache(
                &cache,
                &self.primary_venue,
                &self.account_id,
            )?;
        }
        self.update_risk_equity(None);
        if !current() {
            return Err("Connection changed during risk initialization".into());
        }
        gates.confirm_account_snapshot(generation);
        Ok(())
    }
}
