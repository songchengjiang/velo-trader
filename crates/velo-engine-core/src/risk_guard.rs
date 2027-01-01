// SPDX-License-Identifier: LGPL-3.0-or-later
//! Risk gate shared by live, paper and backtest.
//!
//! Admission, amendments and cache reconciliation commit under one lock.
//! Publish the account revision before releasing it so readers can reject
//! snapshots that straddle a change. The market fast path can skip a flat gate.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    hash::Hash,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use nautilus_common::cache::Cache;
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, PositionSide},
    events::OrderFilled,
    identifiers::PositionId,
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::Price,
};
use rust_decimal::Decimal;
use velo_command::{
    PersistedRiskConfig, StrategyRiskState,
    protocol::{
        CommandError, DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS, RiskStatus,
        StrategyRiskStatus,
    },
};

#[doc(hidden)]
pub mod kernel;
use kernel::{
    BPS_DENOMINATOR, GateInner, GateSignals, OpenOrderEntry, RiskRuntimeExt, SECS_PER_DAY,
    build_status, effective_notional, rerr, utc_day_index,
};
mod admission;
mod amendments;
mod policy;
mod projection;
mod rate_limits;
mod reserve;
mod strategy;
mod valuation;

use amendments::AmendChain;
use projection::ExposureView;
use reserve::OpenOrderReserve;

pub use policy::{
    OpeningPriceCheck, OrderBookFreshness, extract_opening_price_checks, quote_budget_remaining,
};
use reserve::ReservedOrder;

pub const DEFAULT_QUOTE_FRESHNESS_BUDGET: Duration = Duration::from_secs(10);

/// Called under the admission lock. Implementations must not re-enter the
/// guard, perform blocking I/O or modify reservations.
pub type ExternalAdmissionHook =
    Arc<dyn Fn(&[ProposedRiskOrder]) -> Result<(), CommandError> + Send + Sync>;

#[derive(Clone, Debug)]
pub struct ProposedRiskOrder {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub strategy_id: Option<StrategyId>,
    pub side: OrderSide,
    pub price: Price,
    pub quantity: Decimal,
    pub reduce_only: bool,
    pub notional: Option<Decimal>,
    pub is_resting_limit: bool,
}

fn sub_decimal<K: Eq + Hash, S: std::hash::BuildHasher>(
    map: &mut HashMap<K, Decimal, S>,
    key: &K,
    delta: Decimal,
) {
    if let Some(v) = map.get_mut(key) {
        *v = (*v - delta).max(Decimal::ZERO);
        if v.is_zero() {
            map.remove(key);
        }
    }
}

/// Thread-safe incremental risk admission gate shared across Live, Paper and Backtest.
#[derive(Clone)]
pub struct VeloRiskGuard {
    inner: Arc<Mutex<GateInner>>,
    signals: Arc<GateSignals>,
    observer: Option<Arc<dyn RiskRuntimeExt>>,
}
impl fmt::Debug for VeloRiskGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VeloRiskGuard").finish_non_exhaustive()
    }
}
impl VeloRiskGuard {
    #[must_use]
    pub fn with_external_admission_hook(self, hook: ExternalAdmissionHook) -> Self {
        self.set_external_admission_hook(Some(hook));
        self
    }
    pub fn set_external_admission_hook(&self, hook: Option<ExternalAdmissionHook>) {
        // Drop captured resources only after releasing the admission lock.
        let previous = std::mem::replace(
            &mut self.inner.lock().unwrap().external_admission_hook,
            hook,
        );
        drop(previous);
    }

    #[must_use]
    pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistedRiskConfig::default())
            .expect("default risk config must be valid")
    }
    pub fn in_memory_with_config(config: PersistedRiskConfig) -> Result<Self, String> {
        let inner = GateInner::from_config(config)?;
        let gate = Self::from_kernel(Arc::new(Mutex::new(inner)), None);
        gate.refresh_strategy_limits(&mut gate.inner.lock().unwrap(), None, None);
        Ok(gate)
    }

    #[doc(hidden)]
    pub fn from_kernel(
        inner: Arc<Mutex<GateInner>>,
        observer: Option<Arc<dyn RiskRuntimeExt>>,
    ) -> Self {
        let signals = inner.lock().unwrap().signals.clone();
        Self {
            inner,
            signals,
            observer,
        }
    }
    #[must_use]
    pub fn state_version(&self) -> Arc<AtomicU64> {
        self.signals.state_version.clone()
    }

    // Publish under the projection lock. The host verifies the revision
    // before and after reading, including concurrent configuration updates.
    #[doc(hidden)]
    pub fn publish_change(&self) {
        self.signals.state_version.fetch_add(1, Ordering::Release);
    }

    pub fn set_global_event_sync(&self, enabled: bool) {
        self.signals
            .global_event_sync
            .store(enabled, Ordering::Release);
    }
    #[must_use]
    pub fn has_global_event_sync(&self) -> bool {
        self.signals.global_event_sync.load(Ordering::Acquire)
    }

    #[doc(hidden)]
    pub fn audit_breach(&self, err: &CommandError, sid: Option<StrategyId>) {
        if let Some(r) = &self.observer {
            r.on_breach(err, sid);
        }
    }
    #[doc(hidden)]
    pub fn checkpoint_changed(&self, inner: &mut GateInner) {
        if let Some(r) = &self.observer
            && self.signals.simulated_time().is_none()
        {
            r.on_state_dirty(inner);
        }
    }
    #[doc(hidden)]
    pub fn refresh_opening_limits(&self, inner: &mut GateInner) {
        if let Some(r) = &self.observer {
            r.refresh_opening_limits(inner);
        }
    }
    fn position_changed(&self, inner: &mut GateInner, id: InstrumentId, qty: Decimal) {
        if let Some(r) = &self.observer {
            r.on_position_qty_changed(inner, id, qty);
        } else if inner.config.min_liquidation_buffer_bps.is_some() && !qty.is_zero() {
            inner.invalidate_openings();
        }
    }
    #[doc(hidden)]
    pub fn maybe_drawdown_halt(&self, inner: &mut GateInner) -> Result<(), CommandError> {
        let Some((rule, detail)) = policy::check_drawdown_breach(&inner.config, &inner.ledger)
        else {
            return Ok(());
        };
        inner.close_opening_gates();
        let err = rerr("risk_breach_halted", detail);
        if inner.breach.is_none() {
            inner.invalidate_openings();
            inner.ledger.account_loss_day = inner
                .ledger
                .day_utc_index
                .filter(|_| rule == "max_daily_loss");
            inner.breach = Some(err.clone());
            self.checkpoint_changed(inner);
            self.publish_change();
            self.audit_breach(&err, None);
        }
        Err(err)
    }

    #[must_use]
    pub fn config(&self) -> PersistedRiskConfig {
        self.inner.lock().unwrap().config.clone()
    }
    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.inner.lock().unwrap().paused()
    }
    #[must_use]
    pub fn status(&self) -> RiskStatus {
        build_status(&self.inner.lock().unwrap())
    }

    pub fn set_price_freshness_budget(&self, budget: Option<Duration>) {
        let mut inner = self.inner.lock().unwrap();
        inner.price_freshness_budget = budget;
        if let Some(r) = &self.observer {
            r.on_budget_changed(&mut inner);
        }
    }
    #[must_use]
    pub fn price_freshness_budget(&self) -> Option<Duration> {
        self.inner.lock().unwrap().price_freshness_budget
    }
    pub fn on_order_canceled(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn on_order_rejected(&self, cid: &ClientOrderId) {
        self.record_rejection(cid);
    }
    pub fn on_order_denied(&self, cid: &ClientOrderId) {
        self.record_rejection(cid);
    }
    pub fn on_order_expired(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn release(&self, cid: &ClientOrderId) {
        let mut inner = self.inner.lock().unwrap();
        inner.pending_decisions.remove(cid);
        inner.amendments.remove(cid);
        if inner.ledger.reserve.remove_open_order(cid).is_some() {
            self.publish_change();
        }
    }

    /// Reuse operator configuration, never a previous job's positions, latch or budget.
    pub fn begin_simulation(&self, initial_equity: Decimal, from_ms: u64) {
        if let Some(r) = &self.observer
            && self.signals.simulated_time().is_none()
        {
            r.before_simulation();
        }
        let mut inner = self.inner.lock().unwrap();
        let day = from_ms / 1000 / SECS_PER_DAY;
        inner.ledger = ExposureView::for_simulation(initial_equity, day);
        inner.amendments.clear();
        inner.strategy_state.clear();
        if let Some(r) = &mut inner.runtime {
            r.on_begin_simulation();
        }
        inner.pending_decisions.clear();
        self.refresh_strategy_limits(&mut inner, None, None);
        inner.awaiting_equity = false;
        inner.breach = None;
        inner.invalidate_openings();
        self.signals.refresh_positions(&inner.ledger);
        self.signals.simulation_ns.store(
            from_ms.saturating_mul(1_000_000).saturating_add(1),
            Ordering::Relaxed,
        );
        inner.rates.reset_simulation();
        inner.sync_gates();
    }
    pub fn advance_simulation(&self, ts_ns: u64) {
        let next = ts_ns.saturating_add(1);
        if next > self.signals.simulation_ns.load(Ordering::Relaxed) {
            self.signals.simulation_ns.store(next, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests;
