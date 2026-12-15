use std::{collections::{HashMap, HashSet}, time::Duration};

use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::QuoteTick, enums::OrderStatus,
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::OrderAny, reports::OrderStatusReport, types::{Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::time::{Instant, timeout};
use velo_command::protocol::CommandError;
use velo_engine_core::risk_gate::{
    AccountOrderCursor, AccountPositionSync, ProposedRiskOrder, StartupPositionLagInput,
    extract_opening_price_checks,
};

use super::{LiveNodeContext, VENUE_QUERY_TIMEOUT};

const READY_SIGNAL_HEADROOM: Duration = Duration::from_secs(1);

pub(crate) fn compute_effective_reconcile_grace(
    configured_grace: Duration,
    startup_deadline: Option<Instant>,
    now: Instant,
) -> Duration {
    let Some(deadline) = startup_deadline else { return configured_grace };
    let remaining = deadline.saturating_duration_since(now);
    if remaining <= READY_SIGNAL_HEADROOM {
        return Duration::ZERO;
    }
    configured_grace.min(remaining.saturating_sub(READY_SIGNAL_HEADROOM.min(remaining / 4)))
}

impl LiveNodeContext {
    pub(super) async fn admit_with_price_guard_and_reconcile(
        &self,
        inst: &InstrumentAny,
        orders: &[OrderAny],
        params: Option<&Params>,
        quote: Option<QuoteTick>,
        risk: &[ProposedRiskOrder],
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let price_checks = extract_opening_price_checks(orders, params, inst, quote);
        let opening = risk.iter().any(|r| !r.reduce_only);
        let try_admit = || {
            if self.connection_gate.as_ref().is_some_and(|g| !g.state().ready) {
                return Err(CommandError::new(
                    "execution_disconnected",
                    "Execution client is disconnected; refusing order submission.",
                ));
            }
            let book = self.order_book_freshness(inst.id(), quote);
            self.risk_gate.admit_with_price_guard(&self.cache.borrow(), risk, &price_checks, &book, leg_count)
        };
        match try_admit() {
            Ok(()) => Ok(()),
            Err(err) if err.code == "reconciliation_required" && opening && self.live_execution_enabled => {
                let _ = self.try_reconcile_account_recovery_if_needed().await;
                try_admit()
            }
            Err(err) => Err(err),
        }
    }

    pub async fn reconcile_account_recovery(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        self.run_account_recovery_locked(false).await
    }

    pub(super) async fn reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        if !self.risk_gate.account_reconcile_blocking() {
            return Ok(());
        }
        self.run_account_recovery_locked(false).await
    }

    pub(super) async fn try_reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let Ok(_guard) = self.reconcile_lock.try_lock() else {
            return Err("Account reconciliation is currently in progress".to_owned());
        };
        if !self.risk_gate.account_reconcile_blocking() {
            return Ok(());
        }
        self.run_account_recovery_locked(true).await
    }

    async fn run_account_recovery_locked(&self, interactive: bool) -> Result<(), String> {
        if !self.live_execution_enabled {
            return Ok(());
        }
        let generation = self.connection_gate.as_ref().map(|g| g.state().generation);
        if self.connection_gate.as_ref().is_some_and(|g| !g.state().ready) {
            self.risk_gate.set_orphan_reconcile_required(true);
            return Err("Execution disconnected before account reconciliation".into());
        }
        let cursor = AccountOrderCursor::capture(&self.cache.borrow());
        let all_instruments: Vec<InstrumentAny> = self
            .cache
            .borrow()
            .instruments(&self.primary_venue, None)
            .into_iter()
            .cloned()
            .collect();
        let all_ids: Vec<InstrumentId> = all_instruments.iter().map(Instrument::id).collect();
        let collect = async {
            tokio::join!(
                self.reconcile_open_orders(&all_instruments),
                self.reconcile_positions(&all_instruments),
                self.fetch_account_balance(),
            )
        };
        let (orders, positions, account) = if interactive {
            timeout(Duration::from_secs(5), collect)
                .await
                .map_err(|_| "Account read exceeded interactive retry budget".to_owned())?
        } else {
            collect.await
        };
        let complete = orders.and_then(|orders| {
            let (positions, account) = (positions?, account?);
            if self.connection_gate.as_ref().is_some_and(|g| !g.state().ready || Some(g.state().generation) != generation) {
                return Err("Connection changed during account reconciliation".into());
            }
            if let (Some(gate), Some(generation)) = (&self.opening_gate, generation) {
                gate.confirm_account_snapshot(generation);
            }
            if !self.risk_gate.apply_account_snapshot(&self.cache.borrow(), cursor, orders, positions) {
                return Err("Local position cache drifted during reconciliation snapshot".into());
            }
            Ok(account)
        });
        match complete {
            Ok(account) => {
                if let Some(state) = account {
                    self.portfolio.borrow_mut().update_account(&state);
                }
                self.risk_gate.set_restored_reconcile_required(false);
                self.risk_gate.sync_to_risk_engine(&self.risk_engine, &all_ids);
                *self.last_reconcile_error.borrow_mut() = None;
                let _ = self.complete_pending_resume_if_ready();
                Ok(())
            }
            Err(err) => {
                self.risk_gate.set_orphan_reconcile_required(true);
                self.risk_gate.sync_to_risk_engine(&self.risk_engine, &all_ids);
                *self.last_reconcile_error.borrow_mut() = Some(err.clone());
                Err(err)
            }
        }
    }

    pub(super) async fn fetch_account_balance(
        &self,
    ) -> Result<Option<nautilus_model::events::AccountState>, String> {
        if self.extensions.is_empty() {
            return Ok(None);
        }
        let ext = self.require_extension(self.primary_venue).map_err(|e| e.to_string())?;
        let state = timeout(VENUE_QUERY_TIMEOUT, ext.query_account_state())
            .await.map_err(|_| "Account balance query timed out".to_owned())?
            .map_err(|e| format!("Account balance query failed: {e}"))?;
        if state.account_id != self.account_id || state.balances.is_empty() {
            return Err("Missing or mismatched account balance snapshot".into());
        }
        Ok(Some(state))
    }

    async fn reconcile_open_orders(&self, instruments: &[InstrumentAny]) -> Result<Vec<OrderStatusReport>, String> {
        let Ok(ext) = self.require_extension(self.primary_venue) else { return Ok(Vec::new()) };
        let open_orders = timeout(VENUE_QUERY_TIMEOUT, ext.query_open_orders(instruments))
            .await.map_err(|_| "Venue open-order query timed out".to_owned())?
            .map_err(|e| format!("Venue open-order query failed: {e}"))?;
        let cache = self.cache.borrow();
        let (mut seen, mut reports, mut orphans) = (HashSet::new(), Vec::with_capacity(open_orders.len()), 0u32);
        let now = get_atomic_clock_realtime().get_time_ns();
        for o in open_orders {
            let oid = VenueOrderId::new_checked(&o.venue_order_id).map_err(|e| format!("Invalid venue order ID: {e}"))?;
            if !seen.insert(oid) {
                return Err(format!("Duplicate open order {oid}"));
            }
            let Some(inst) = cache.instrument(&o.instrument_id) else { orphans += 1; continue; };
            let rem = o.quantity.checked_sub(o.filled_qty).ok_or_else(|| format!("Invalid remaining qty for {oid}"))?;
            let priced = o.limit_price.max(o.trigger_price).is_some_and(|p| p > Decimal::ZERO && rem.checked_mul(p).is_some());
            if o.filled_qty < Decimal::ZERO || rem < Decimal::ZERO || (!o.reduce_only && (!priced || rem.is_zero())) {
                orphans += 1;
                continue;
            }
            let cid = cache.client_order_id(&oid).copied().or_else(|| o.cloid.as_deref().and_then(|s| ClientOrderId::new_checked(s).ok()));
            let status = if o.filled_qty.is_zero() { OrderStatus::Accepted } else { OrderStatus::PartiallyFilled };
            let mut report = OrderStatusReport::new(
                self.account_id, o.instrument_id, cid, oid, Some(o.side), o.order_type, o.time_in_force, status,
                Quantity::from_decimal_dp(o.quantity, inst.size_precision()).map_err(|e| e.to_string())?,
                Quantity::from_decimal_dp(o.filled_qty, inst.size_precision()).map_err(|e| e.to_string())?,
                o.ts_accepted, now, now, None,
            ).with_reduce_only(o.reduce_only).with_post_only(o.post_only);
            report.price = o.limit_price.map(|v| Price::from_decimal_dp(v, inst.price_precision()).map_err(|e| e.to_string())).transpose()?;
            report.trigger_price = o.trigger_price.map(|v| Price::from_decimal_dp(v, inst.price_precision()).map_err(|e| e.to_string())).transpose()?;
            reports.push(report);
        }
        if orphans > 0 {
            self.risk_gate.apply_authoritative_orphan_open_orders(orphans);
            return Err(format!("Unresolved open orders detected on venue (reason=orphan_open_orders count={orphans})"));
        }
        Ok(reports)
    }

    async fn reconcile_positions(&self, instruments: &[InstrumentAny]) -> Result<Option<AccountPositionSync>, String> {
        if self.extensions.is_empty() { return Ok(None); }
        let ext = self.require_extension(self.primary_venue).map_err(|e| e.to_string())?;
        let cache_before: HashMap<InstrumentId, Decimal> = {
            let cache = self.cache.borrow();
            instruments.iter().map(|i| (i.id(), self.risk_gate.observed_signed_position_qty(&cache, i.id()))).collect()
        };
        let snapshot = timeout(VENUE_QUERY_TIMEOUT, ext.query_all_position_snapshots(instruments))
            .await.map_err(|_| "Venue position snapshot timed out".to_owned())?
            .map_err(|e| format!("Venue position snapshot failed: {e}"))?;
        if !snapshot.failed_clearinghouses.is_empty() {
            return Err(format!("Incomplete clearinghouse position snapshot: {}", snapshot.failed_clearinghouses.join(", ")));
        }
        let venue_by_inst: HashMap<_, _> = snapshot.positions.into_iter().map(|d| {
            let px = d.mark_price.map(|p| p.as_decimal()).or(d.position.avg_px_open).filter(|p| *p > Decimal::ZERO);
            (d.position.instrument_id, (d.position.signed_decimal_qty, px))
        }).collect();
        let cache = self.cache.borrow();
        let differences = instruments.iter().filter_map(|inst| {
            let id = inst.id();
            let before_qty = cache_before.get(&id).copied().unwrap_or(Decimal::ZERO);
            let (venue_qty, venue_px) = venue_by_inst.get(&id).copied().unwrap_or((Decimal::ZERO, None));
            (before_qty != venue_qty).then(|| StartupPositionLagInput {
                instrument_id: id, venue_qty,
                fallback_ref_px: venue_px
                    .or_else(|| cache.quote(&id).map(|q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO))
                    .unwrap_or(Decimal::ZERO),
            })
        }).collect();
        Ok(Some(AccountPositionSync { cache_before, synced_targets: HashMap::new(), differences }))
    }
}
