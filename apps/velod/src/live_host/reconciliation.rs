use std::time::Duration;

use nautilus_core::Params;
use nautilus_model::{
    data::QuoteTick,
    enums::TimeInForce,
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::Price,
};
use rust_decimal::Decimal;
use tokio::time::{Instant, timeout};
use velo_command::protocol::CommandError;
use velo_engine_core::risk_gate::{
    OpenOrderSnapshot, ProposedRiskOrder, extract_opening_price_checks,
};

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
    // LiveNode reconciles its execution cache before Running. Confirm that the
    // independent venue read agrees before exposing that cache to account reads.
    pub(super) fn verify_cached_positions(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
    ) -> Result<(), String> {
        let cache = self.cache.borrow();
        let mut net = std::collections::HashMap::<_, Decimal>::new();
        for p in cache.positions_open_refs(
            Some(&self.primary_venue),
            None,
            None,
            Some(&self.account_id),
            None,
        ) {
            let Some(instrument) = cache.instrument(&p.instrument_id) else {
                return Err(format!(
                    "Nautilus is missing the instrument for {}",
                    p.instrument_id
                ));
            };
            if matches!(instrument, InstrumentAny::CryptoPerpetual(_)) {
                *net.entry(p.instrument_id).or_default() += p.signed_decimal_qty();
            }
        }
        let mut seen = std::collections::HashSet::new();
        for &(id, qty, _) in positions {
            if !seen.insert(id) || net.remove(&id).unwrap_or_default() != qty {
                return Err(format!(
                    "Nautilus position and venue snapshot disagree for {id}"
                ));
            }
        }
        if let Some((id, _)) = net.into_iter().find(|(_, qty)| !qty.is_zero()) {
            return Err(format!(
                "Nautilus has a position absent from the venue snapshot for {id}"
            ));
        }
        Ok(())
    }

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
        };
        match try_admit() {
            Ok(()) => Ok(()),
            Err(err)
                if err.code == "recovery_in_progress" && opening && self.live_execution_enabled =>
            {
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
        if !self.risk_gate.reconcile_blocking() {
            return Ok(());
        }
        self.run_account_recovery_locked(false).await
    }

    pub(super) async fn try_reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let Ok(_guard) = self.reconcile_lock.try_lock() else {
            return Err("Account reconciliation is currently in progress".to_owned());
        };
        if !self.risk_gate.reconcile_blocking() {
            return Ok(());
        }
        self.run_account_recovery_locked(true).await
    }

    async fn run_account_recovery_locked(&self, interactive: bool) -> Result<(), String> {
        if !self.live_execution_enabled {
            return Ok(());
        }
        let Some(adapter) = self.adapter.clone() else {
            self.risk_gate.set_reconcile_blocking(false);
            return Ok(());
        };
        let generation = self.connection_gate.as_ref().map(|g| g.state().generation);
        if self
            .connection_gate
            .as_ref()
            .is_some_and(|g| !g.state().ready)
        {
            self.risk_gate.set_reconcile_blocking(true);
            return Err("Execution disconnected before account reconciliation".into());
        }

        let revision = self.execution_revision.get();
        let collect = async {
            tokio::join!(
                timeout(VENUE_QUERY_TIMEOUT, adapter.query_recovery_snapshot()),
                self.fetch_account_balance(),
            )
        };
        let (snapshot_res, account_res) = if interactive {
            timeout(Duration::from_secs(5), collect)
                .await
                .map_err(|_| "Account read exceeded interactive retry budget".to_owned())?
        } else {
            collect.await
        };

        let result: Result<(), String> = (|| {
            let (venue_orders, positions) = snapshot_res
                .map_err(|_| "Venue account snapshot timed out".to_owned())?
                .map_err(|e| format!("Venue account snapshot failed: {e}"))?;
            let account = account_res?;
            if self
                .connection_gate
                .as_ref()
                .is_some_and(|g| !g.state().ready || Some(g.state().generation) != generation)
            {
                return Err("Connection changed during account reconciliation".into());
            }

            if self.execution_revision.get() != revision {
                return Err("Execution changed during account read, retrying snapshot".into());
            }
            let cache = self.cache.borrow();
            if positions.iter().any(|d| {
                d.position.account_id != self.account_id
                    || d.position.instrument_id.venue != self.primary_venue
            }) {
                return Err("Unexpected account or venue in position snapshot".into());
            }
            let pos_entries: Vec<_> = positions
                .iter()
                .map(|d| {
                    let px = d
                        .mark_price
                        .map(|p| p.as_decimal())
                        .or(d.position.avg_px_open)
                        .or_else(|| {
                            cache.quote(&d.position.instrument_id).map(|q| {
                                (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
                            })
                        })
                        .unwrap_or(Decimal::ZERO);
                    (d.position.instrument_id, d.position.signed_decimal_qty, px)
                })
                .collect();

            if pos_entries
                .iter()
                .any(|(_, q, p)| !q.is_zero() && *p <= Decimal::ZERO)
            {
                return Err("Missing price for non-flat venue position".into());
            }
            let handle = adapter.execution_handle();
            let order_entries: Vec<OpenOrderSnapshot> = venue_orders
                .iter()
                .filter_map(|o| {
                    let inst = cache.instrument(&o.instrument_id)?;
                    let rem = (o.quantity - o.filled_qty).max(Decimal::ZERO);
                    let raw_px = o.limit_price.or(o.trigger_price).unwrap_or(Decimal::ZERO);
                    let price = Price::from_decimal_dp(raw_px, inst.price_precision())
                        .unwrap_or_else(|_| Price::from("0"));
                    let vid = VenueOrderId::from(o.venue_order_id.as_str());
                    let mapped = o.cloid.as_deref().and_then(|cloid| {
                        handle.as_ref()?.ws_client.get_cloid_mapping(&cloid.into())
                    });
                    let by_venue = cache.client_order_id(&vid).copied();
                    if matches!((by_venue,mapped), (Some(a),Some(b)) if a != b) {
                        return None;
                    }
                    let local = by_venue.or(mapped);
                    if local
                        .and_then(|cid| cache.order(&cid))
                        .is_some_and(|order| order.instrument_id() != o.instrument_id)
                    {
                        return None;
                    }
                    let cid = local
                        .unwrap_or_else(|| ClientOrderId::from(format!("VENUE-{vid}").as_str()));
                    Some(OpenOrderSnapshot {
                        client_order_id: cid,
                        instrument_id: o.instrument_id,
                        strategy_id: local
                            .and_then(|id| cache.order(&id))
                            .map(|ord| ord.strategy_id()),
                        side: o.side,
                        price,
                        remaining_qty: rem,
                        reduce_only: o.reduce_only,
                        is_resting_limit: o.limit_price.is_some()
                            && !matches!(o.time_in_force, TimeInForce::Ioc | TimeInForce::Fok),
                    })
                })
                .collect();
            let mut seen = std::collections::HashSet::new();
            if order_entries
                .iter()
                .any(|o| !seen.insert(o.client_order_id))
                || order_entries.len() != venue_orders.len()
                || order_entries
                    .iter()
                    .any(|o| o.price.raw() <= 0 && !o.reduce_only)
            {
                return Err("Incomplete venue order snapshot".into());
            }
            self.verify_cached_positions(&pos_entries)?;
            self.risk_gate
                .reconcile_snapshot(&pos_entries, &order_entries, Some(&cache));
            drop(cache);
            if let Some(state) = account {
                self.portfolio.borrow_mut().update_account(&state);
                self.update_risk_equity(Some(&state));
            }
            if let (Some(gate), Some(generation_id)) = (&self.opening_gate, generation) {
                gate.confirm_account_snapshot(generation_id);
            }
            Ok(())
        })();

        match result {
            Ok(()) => {
                self.risk_gate.set_reconcile_blocking(false);
                self.risk_gate.sync_to_risk_engine(&self.risk_engine);
                *self.last_reconcile_error.borrow_mut() = None;
                Ok(())
            }
            Err(err) => {
                self.risk_gate.set_reconcile_blocking(true);
                self.risk_gate.sync_to_risk_engine(&self.risk_engine);
                *self.last_reconcile_error.borrow_mut() = Some(err.clone());
                Err(err)
            }
        }
    }

    pub(super) async fn fetch_account_balance(
        &self,
    ) -> Result<Option<nautilus_model::events::AccountState>, String> {
        let Some(adapter) = self.adapter.clone() else {
            return Ok(None);
        };
        let state = timeout(VENUE_QUERY_TIMEOUT, adapter.query_account_state())
            .await
            .map_err(|_| "Account balance query timed out".to_owned())?
            .map_err(|e| format!("Account balance query failed: {e}"))?;
        if state.account_id != self.account_id || state.balances.is_empty() {
            return Err("Missing or mismatched account balance snapshot".into());
        }
        Ok(Some(state))
    }
}
