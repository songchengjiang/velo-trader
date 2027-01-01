use std::time::Duration;

use nautilus_core::Params;
use nautilus_execution::reconciliation::create_incremental_inferred_fill;
use nautilus_live::execution::manager::ExecutionManager;
use nautilus_model::{
    data::QuoteTick,
    enums::PositionSide,
    events::OrderEventAny,
    identifiers::ClientId,
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{ExecutionMassStatus, OrderStatusReport, PositionStatusReport},
    types::Quantity,
};
use tokio::time::{Instant, timeout};
use velo_command::protocol::CommandError;
use velo_engine_core::risk_guard::{ProposedRiskOrder, extract_opening_price_checks};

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

// Each DEX stamps its own clearinghouse image. The later unified-account
// bracket cannot advance the time of an earlier position observation.
fn snapshot_bound_ms(image: &velo_venues::hyperliquid::AccountSnapshot) -> Option<u64> {
    let mut oldest = image.clearinghouse_ns;
    for position in image.mass.position_reports().values().flatten() {
        if !position.quantity.is_zero() {
            oldest = oldest.min(*image.liquidation_times_ns.get(&position.instrument_id)?);
        }
    }
    (oldest != 0).then_some(oldest / 1_000_000)
}

impl LiveNodeContext {
    /// Carry the admission quote through Nautilus's command queue. This local
    /// guard is independent of the venue's expiresAfter and order time in force.
    pub(super) fn bind_opening_quote(
        &self,
        params: &mut Option<Params>,
        quote: Option<QuoteTick>,
    ) -> Result<(), CommandError> {
        if !self.venue.live_execution_enabled {
            return Ok(());
        }
        if let Some(market) = &self.venue.market_gate {
            let opening = self.venue.opening_gate.as_ref().ok_or_else(|| {
                CommandError::new("execution_disconnected", "Missing account opening gate")
            })?;
            let quote = quote.ok_or_else(|| {
                CommandError::new("quote_unavailable", "Opening requires a current quote")
            })?;
            market
                .bind_opening_quote(
                    opening,
                    params,
                    quote.ts_init,
                    self.execution.risk_gate.opening_quote_deadline(&quote),
                )
                .map_err(|err| CommandError::new(err.code(), err.to_string()))?;
        }
        Ok(())
    }

    pub(super) fn check_dex_scope(
        &self,
        inst: &InstrumentAny,
        opens: bool,
    ) -> Result<(), CommandError> {
        if let InstrumentAny::CryptoPerpetual(_) = inst
            && let Some(handle) = self
                .venue
                .adapter
                .as_ref()
                .and_then(|a| a.execution_handle())
            && let Some(dex) =
                velo_venues::hyperliquid::perp_dex_from_coin(inst.raw_symbol().as_str())
        {
            if opens && !handle.perp_dex_scope.allows_dex(Some(&dex)) {
                return Err(CommandError::new(
                    "dex_out_of_scope",
                    format!("Perp DEX '{dex}' is outside configured --perp-dexes scope"),
                ));
            }
            handle.ws_client.record_touched_dex(Some(&dex));
        }
        Ok(())
    }

    pub(super) fn admit_with_price_guard(
        &self,
        inst: &InstrumentAny,
        orders: &[OrderAny],
        params: &mut Option<Params>,
        quote: Option<QuoteTick>,
        risk: &[ProposedRiskOrder],
        leg_count: usize,
    ) -> Result<(), CommandError> {
        self.check_dex_scope(inst, orders.iter().any(|o| !o.is_reduce_only()))?;
        let price_checks = extract_opening_price_checks(orders, params.as_ref(), inst, quote);
        if self.venue.disconnected() {
            return Err(CommandError::new(
                "execution_disconnected",
                "Execution client is disconnected; refusing order submission.",
            ));
        }
        if orders.iter().any(|o| !o.is_reduce_only()) {
            self.bind_opening_quote(params, quote)?;
        }
        let book = self.order_book_freshness(inst.id(), quote);
        self.execution
            .risk_gate
            .admit_with_price_guard(risk, &price_checks, Some(&book), leg_count)
    }

    pub async fn reconcile_account_recovery(&self) -> Result<(), String> {
        // A queued permit may belong to TWAP admission, a cancelled
        // waiter, or a background check that finds nothing left to do.
        // Share a result only if an actual recovery finished while we waited.
        let completed = self.execution.twaps.borrow().completed_recoveries;
        let observation = self.twap_observation();
        let requested = self.execution.risk_gate.reconcile_dirty_seq();
        let _guard = self.execution.reconcile_lock.lock().await;
        // A waiter arriving after a cancellation must not inherit the
        // result of a read that started before the cancellation.
        let share = {
            let book = self.execution.twaps.borrow();
            // Dirty sequences alone do not fence reconnects. The new
            // socket can be ready before its watch notification is drained.
            book.completed_recoveries != completed
                && book.completed_target >= requested
                // A failed read that predates new child evidence cannot
                // settle a waiter arriving after the child was observed.
                && (self.execution.last_reconcile_error.borrow().is_none()
                    || book.completed_start_observation >= observation)
                && book.completed_generation
                    == crate::nuke_manager::AccountGeneration::capture(self)
        };
        if share {
            if let Some(error) = self.execution.last_reconcile_error.borrow().clone() {
                return Err(error);
            }
            if self.venue.live_execution_enabled
                && self.venue.adapter.is_some()
                && (self.execution.risk_gate.reconcile_blocking()
                    || !self.venue.account_snapshot_current())
            {
                return Err("Account recovery has not completed on this connection".into());
            }
            return Ok(());
        }
        self.run_account_recovery_locked().await
    }

    pub(crate) async fn reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let _guard = self.execution.reconcile_lock.lock().await;
        if self.is_nuke_in_progress() {
            return Err("Emergency verification in progress".into());
        }
        if !self.execution.risk_gate.reconcile_blocking() {
            return Ok(());
        }
        self.run_account_recovery_locked().await?;
        if self.execution.twaps.borrow().has_unclaimed_active() {
            return Err("Waiting for identity of observed active TWAP".into());
        }
        Ok(())
    }

    async fn run_account_recovery_locked(&self) -> Result<(), String> {
        if !self.venue.live_execution_enabled || self.venue.adapter.is_none() {
            self.execution.risk_gate.set_reconcile_blocking(false);
            self.service_fault_orders(true);
            return Ok(());
        }
        let risk = &self.execution.risk_gate;
        if !risk.reconcile_pending() {
            risk.mark_reconcile_dirty();
        }
        let mut observation = self.twap_observation();
        let target_seq = risk.reconcile_dirty_seq();
        let generation = crate::nuke_manager::AccountGeneration::capture(self);
        let _queries = super::twap::RecoveryQueries(self);
        let result =
            velo_venues::hyperliquid::critical(self.sync_reconciled_account(&mut observation))
                .await;
        // A verified account image can still leave a missing, ambiguous
        // ACK candidate. Never reopen risk until all observed active IDs
        // are accounted for, including ones absent from the latest history.
        let blocked = result.is_err() || self.execution.twaps.borrow().has_unclaimed_active();
        if !blocked {
            self.service_fault_orders(true);
            risk.confirm_reconcile_seq(target_seq);
        }
        self.execution
            .risk_gate
            .sync_to_risk_engine(&self.node.risk_engine);
        *self.execution.last_reconcile_error.borrow_mut() = result.as_ref().err().cloned();
        // Publish both success and failure under the same permit. A
        // cancelled read never gets here and cannot certify its successor.
        let mut book = self.execution.twaps.borrow_mut();
        book.completed_recoveries += 1;
        book.completed_target = target_seq;
        book.completed_generation = generation;
        book.completed_start_observation = observation;
        result
    }

    // Hyperliquid reports resting partials as open. Their cumulative fills are
    // already in the venue net position, so project only onto the native order.
    fn project_resting_partial(&self, report: &OrderStatusReport) -> Result<(), String> {
        let oid = report.venue_order_id;
        let event = {
            let cache = self.node.cache.borrow();
            let order = cache
                .client_order_id(&oid)
                .and_then(|id| cache.order(id))
                .ok_or_else(|| format!("Missing resting order {oid}"))?;
            if order.account_id() != Some(self.account_id)
                || order.instrument_id() != report.instrument_id
            {
                return Err(format!("Unexpected resting order {oid}"));
            }
            if order.filled_qty() >= report.filled_qty {
                return Ok(());
            }
            let instrument = cache
                .instrument(&report.instrument_id)
                .ok_or_else(|| format!("Missing instrument for resting order {oid}"))?;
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
        self.node
            .exec_engine
            .borrow_mut()
            .project_reconciliation_fill(&fill);
        if self
            .node
            .cache
            .borrow()
            .order(&fill.client_order_id)
            .is_none_or(|o| o.filled_qty() != report.filled_qty)
        {
            return Err(format!("Unresolved resting order {oid}"));
        }
        self.execution
            .twaps
            .borrow_mut()
            .record_projection(&fill, report);
        Ok(())
    }

    // The live node owns its manager while run() borrows the node. Use the same
    // native reconciliation routine against the existing cache and engine, with
    // no independent event loop, order store, or connection.
    fn apply_current_snapshot(&self, mass: &mut ExecutionMassStatus) -> anyhow::Result<()> {
        anyhow::ensure!(
            mass.reports_complete()
                && mass.lookback_start() == Some(mass.ts_init)
                && mass.venue == self.primary_venue
                && mass.account_id == self.account_id,
            "Incomplete or foreign account snapshot"
        );
        let positions = mass.position_reports();
        let mut flat = std::collections::HashMap::new();
        {
            let cache = self.node.cache.borrow();
            for p in cache.positions_open_refs(
                Some(&self.primary_venue),
                None,
                None,
                Some(&self.account_id),
                None,
            ) {
                if !positions.contains_key(&p.instrument_id)
                    && matches!(
                        cache.instrument(&p.instrument_id),
                        Some(InstrumentAny::CryptoPerpetual(_))
                    )
                {
                    flat.entry(p.instrument_id).or_insert_with(|| {
                        PositionStatusReport::new(
                            self.account_id,
                            p.instrument_id,
                            PositionSide::Flat,
                            Quantity::zero(p.quantity.precision),
                            mass.ts_init,
                            mass.ts_init,
                            None,
                            None,
                            None,
                        )
                    });
                }
            }
        }
        mass.add_position_reports(flat.into_values().collect());
        let mut manager = ExecutionManager::new(
            self.node.clock.clone(),
            self.node.cache.clone(),
            nautilus_live::execution::config::ExecutionManagerConfig {
                trader_id: self.trader_id,
                ..Default::default()
            },
        )?;
        self.project_covered_voids(mass)?;
        let result = manager.reconcile_execution_mass_status(mass, &self.node.exec_engine);
        // Keep the report that actually caused each order correction. A
        // retry with the same quantity is not evidence of its cause.
        self.execution
            .twaps
            .borrow_mut()
            .record_projection_reports(&self.node.cache.borrow(), mass);
        let engine = self.node.exec_engine.borrow();
        let client = engine
            .get_client(&mass.client_id)
            .ok_or_else(|| anyhow::anyhow!("Unknown execution client"))?;
        for order in result.external_orders {
            client.register_external_order(
                order.client_order_id,
                order.venue_order_id,
                order.instrument_id,
                order.strategy_id,
                order.ts_init,
            );
        }
        anyhow::ensure!(
            result.unresolved_positions.is_empty(),
            "{}",
            result.unresolved_positions.join("; ")
        );
        Ok(())
    }

    async fn sync_reconciled_account(&self, observation: &mut u64) -> Result<(), String> {
        if !self.is_running() {
            return Err("Waiting for startup execution reconciliation".into());
        }
        let handle = self
            .venue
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
        let recovery = gates.recovery.state();
        // A healthy stream signals when the exposure disappears. If the
        // stream failed, let this recovery rebuild it before checking again.
        if let Some(position) = gates.out_of_scope_position()
            && matches!(
                handle.ws_client.mirror_status(),
                velo_venues::hyperliquid::MirrorStatus::Ready { .. }
            )
        {
            return Err(position.to_string());
        }
        let (starting, mut initial) = gates.take_startup_snapshot(generation);
        // The first private stream is opened by the host after this function.
        if !starting && !recovery.ready {
            return Err("Waiting for private stream recovery".into());
        }
        // Account reports and executions can arrive during the very first
        // network read, before the venue stamps its position snapshot.
        let collection_start = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        let revision = self.execution.execution_revision.get();
        let private = gates.private_revision();
        // A plan's terminal event must precede the position snapshot that releases its hold.
        let evidence = initial
            .as_mut()
            .and_then(|(_, _, evidence)| evidence.take())
            .filter(|e| e.generation == generation && e.private_revision == private);
        let mut twaps = Box::pin(self.twap_snapshot(observation, evidence))
            .await
            .map_err(|e| e.message)?;
        let initial = initial.filter(|(_, image, _)| {
            !twaps.needs_fresh_positions(
                snapshot_bound_ms(image),
                image
                    .mass
                    .position_reports()
                    .values()
                    .flatten()
                    .all(|p| p.quantity.is_zero()),
                image
                    .mass
                    .order_reports()
                    .values()
                    .any(|order| !order.order_status.is_closed()),
            )
        });
        let current = || {
            let state = gates.connection.state();
            let recovered = gates.recovery.state();
            state.ready
                && state.generation == generation
                && recovered.generation == recovery.generation
                && recovered.ready == recovery.ready
                && gates.private_revision() == private
        };
        let (mut snapshot, startup) = match initial {
            Some((source, snapshot, _))
                if source == private
                    && current()
                    && self.execution.execution_revision.get() == revision =>
            {
                (snapshot, true)
            }
            _ => {
                let collect = async {
                    let mut snapshot = handle
                        .reconnect_snapshot(ClientId::from(self.primary_venue.as_str()))
                        .await?;
                    let open = snapshot.mass.order_reports();
                    let missing = {
                        let cache = self.node.cache.borrow();
                        cache
                            .orders_open_refs(
                                Some(&self.primary_venue),
                                None,
                                None,
                                Some(&self.account_id),
                                None,
                            )
                            .into_iter()
                            .filter_map(|o| {
                                o.venue_order_id()
                                    .filter(|id| !open.contains_key(id))
                                    .map(|id| {
                                        (id, o.instrument_id(), o.client_order_id(), o.order_side())
                                    })
                            })
                            .collect::<Vec<_>>()
                    };
                    // A missing order is not proof of cancellation. Resolve only
                    // discrepancies and leave the reservation intact on failure.
                    let mut terminals = Vec::new();
                    for (oid, instrument, cid, side) in missing {
                        let mut report = handle
                            .http_client
                            .request_order_status_by_key(&handle.account_address, oid.as_str())
                            .await?
                            .ok_or_else(|| {
                                anyhow::anyhow!("Waiting for terminal status for {oid}")
                            })?;
                        anyhow::ensure!(
                            report.account_id == self.account_id
                                && report.venue_order_id == oid
                                && report.instrument_id == instrument
                                && report.order_side == Some(side)
                                && report.order_status.is_closed(),
                            "Unconfirmed order {oid}"
                        );
                        report.client_order_id = Some(cid);
                        terminals.push(report);
                    }
                    snapshot.mass.add_order_reports(terminals);
                    Ok::<_, anyhow::Error>(snapshot)
                };
                let collected = timeout(VENUE_QUERY_TIMEOUT, Box::pin(collect))
                    .await
                    .map_err(|_| "Account snapshot timed out")?
                    .map_err(|e| format!("Account snapshot failed: {e:#}"))?;
                (collected, false)
            }
        };
        let boundary = snapshot.account.ts_event.min(collection_start);
        let read = snapshot.verification(generation, private, boundary);
        let mass = &mut snapshot.mass;
        if !self.twap_snapshot_current(&twaps) {
            return Err("TWAP progress changed during account verification, retrying".into());
        }
        if !current() || self.execution.execution_revision.get() != revision {
            return Err("Execution changed during account recovery, retrying".into());
        }
        if mass.venue != self.primary_venue
            || mass.account_id != self.account_id
            || snapshot.account.account_id != self.account_id
            || snapshot.account.balances.is_empty()
            || !mass.reports_complete()
            || mass.lookback_start() != Some(mass.ts_init)
        {
            return Err("Invalid current account snapshot".into());
        }
        gates
            .check_overfilled_positions(&self.node.cache.borrow(), mass, private)
            .map_err(|e| e.to_string())?;
        // A fresh REST image may also replace the initial startup image.
        // Neither cold-start path can grant this session closing authority.
        let mut before = (!startup && !starting).then(|| self.before_twap_repairs(&twaps));
        if let Some(before) = before.as_mut() {
            Box::pin(self.restore_twap_openings(&twaps, before, mass, || {
                current() && self.execution.execution_revision.get() == revision
            }))
            .await?;
        }
        if !startup {
            let applied = self.apply_current_snapshot(mass);
            if let Some(before) = &before
                && current()
            {
                self.remember_twap_repairs(before, generation);
            }
            applied.map_err(|e| e.to_string())?;
        }
        for row in mass
            .order_reports()
            .into_values()
            .filter(|r| !r.filled_qty.is_zero() && !r.order_status.is_closed())
        {
            self.project_resting_partial(&row)?;
        }
        handle
            .check_reconnect_cache(&self.node.cache.borrow(), mass)
            .map_err(|e| e.to_string())?;
        // Include ordinary fills recovered by the same account image before
        // attributing any remaining signed change to native plans.
        self.verify_twap_positions(&mut twaps, mass)?;
        if let Some(before) = before {
            Box::pin(self.stage_twap_repairs(&mut twaps, mass, before, current)).await;
            if !current() || !self.twap_snapshot_current(&twaps) || !twaps.revision_current(self) {
                return Err("Execution changed during TWAP repair verification".into());
            }
        }
        gates.check_reconciled_account(&read, &self.node.cache.borrow())?;
        if !current() {
            return Err("Private stream changed during account verification".into());
        }
        {
            let mut cache = self.node.cache.borrow_mut();
            for &mark in &snapshot.marks {
                if cache
                    .mark_price(&mark.instrument_id)
                    .is_none_or(|m| m.ts_init <= mark.ts_init)
                {
                    cache.add_mark_price(mark).map_err(|e| e.to_string())?;
                }
            }
        }
        // Preserve a later private valuation after the ledger and positions
        // agree. A newer equity alone is not an execution boundary.
        let newer = self
            .node
            .cache
            .borrow()
            .account(&self.account_id)
            .and_then(|a| a.last_event())
            .filter(|s| s.ts_event > boundary);
        if let Some(cached) = &newer
            && (!cached.is_reported
                || !snapshot.account.is_reported
                || cached.account_id != snapshot.account.account_id
                || cached.account_type != snapshot.account.account_type
                || cached.base_currency != snapshot.account.base_currency
                || cached.info != snapshot.account.info)
        {
            return Err("Account identity changed during snapshot collection, retrying".into());
        }
        if let Some(cached) = &newer
            && !gates.has_private_valuation(&read, cached.ts_event)
            && (!cached.has_same_balances_and_margins(&snapshot.account)
                || gates.latest_equity_usdc() != Some(snapshot.equity))
        {
            return Err(
                "Cached account state diverged during snapshot collection, retrying".into(),
            );
        }
        if newer.is_none() {
            self.node
                .portfolio
                .borrow_mut()
                .update_account(&snapshot.account);
        }
        {
            let cache = self.node.cache.borrow();
            if cache
                .account(&self.account_id)
                .is_none_or(|a| a.balances().is_empty())
            {
                return Err("Waiting for initial account balances".into());
            }
            if !current() || !self.twap_snapshot_current(&twaps) {
                return Err("Account changed during risk initialization".into());
            }
            // Repeat the private checks under the publication lock. An account
            // callback may still be queued even after this cache was verified.
            gates.commit_reconciled_account(&read, &cache, |equity, update| {
                if let Some(update) = update {
                    for mark in &mut snapshot.marks {
                        let id = mark.instrument_id;
                        if let Some(&px) = update.marks.get(&id) {
                            let value = nautilus_model::types::Price::from_decimal_dp(
                                px,
                                mark.value.precision,
                            )
                            .map_err(|e| e.to_string())?;
                            if value.raw() <= 0 {
                                return Err("Missing private mark".into());
                            }
                            mark.value = value;
                            if update.ts_ns != 0 {
                                mark.ts_event = update.ts_ns.into();
                                snapshot.liquidation_times_ns.insert(id, update.ts_ns);
                            }
                            if let Some(&price) = update
                                .prices
                                .get(&id)
                                .filter(|p| p.is_sign_positive() && !p.is_zero())
                            {
                                snapshot.liquidation_prices.insert(id, price);
                            } else {
                                snapshot.liquidation_prices.remove(&id);
                            }
                        }
                    }
                }
                self.execution.risk_gate.sync_verified_account(
                    &cache,
                    &self.primary_venue,
                    &self.account_id,
                    snapshot.account.ts_event.as_millis(),
                    equity,
                    &snapshot.marks,
                )?;
                self.execution.risk_gate.set_liquidation_prices_with_times(
                    snapshot.liquidation_prices,
                    &snapshot.liquidation_times_ns,
                );
                if !current() || !self.twap_snapshot_current(&twaps) {
                    return Err("Execution changed before confirming account snapshot".into());
                }
                Ok(())
            })?;
        }
        // A concurrent corrective cancel can revoke the snapshot while this
        // task is committing it. Keep risk blocked and repeat verification.
        if !current()
            || !self.twap_snapshot_current(&twaps)
            || !gates.opening.account_snapshot_current()
        {
            return Err("Execution changed while confirming account snapshot".into());
        }
        // Keep the previous reservations intact on every failed verification.
        // Opening risk remains blocked until this commit returns.
        // AccountSnapshot records clearinghouseState.time per non-flat market.
        // Publish it only with this verified image, never as its own lower bound.
        twaps.clearinghouse_times_ns = snapshot.liquidation_times_ns;
        self.apply_twap_snapshot(twaps);
        // The venue timestamps the request before HTTP. Only this successful
        // publication establishes the completion day, even if TWAP still blocks.
        self.execution.risk_gate.confirm_reset_publication(
            snapshot.account.ts_event.as_millis(),
            nautilus_core::time::get_atomic_clock_realtime()
                .get_time_ns()
                .as_millis(),
        );
        Ok(())
    }
}
