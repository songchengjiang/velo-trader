// SPDX-License-Identifier: LGPL-3.0-or-later
//! Low-level host integration. Keep the handle returned at construction private.
//! All state callbacks run under the projection lock. They must not re-enter the guard.
use super::*;
pub use super::{
    amendments::AmendChain,
    policy::check_drawdown_breach,
    projection::{ExposureView, OwnerProof, PositionOwnership},
    rate_limits::RateLimits,
    reserve::{OpenOrderReserve, ReservedOrder},
};

/// Host state with the same lifetime and lock as the order ledger.
pub trait RiskRuntimeState: std::any::Any + Send + Sync {
    fn check_opening_allowed(&self) -> Result<(), CommandError>;
    fn can_dispatch_opening(&self) -> bool;
    fn is_paused(&self) -> bool;
    fn is_recovering(&self) -> bool;
    fn pending(&self) -> bool;
    fn override_halt_error(&self) -> Option<&CommandError>;
    fn audit_dropped(&self) -> u64;
    fn on_halt_transition(&self, halted: bool);
    fn on_invalidate(&self, epoch: u64);
    fn on_strategy_gate_changed(&self, sid: &str, paused: bool);
    fn on_unverified_change(&mut self);
    fn on_begin_simulation(&mut self);
}

/// Services are held by guard clones, never by the ledger. A background
/// consumer may own a ledger handle without creating a reference cycle.
pub trait RiskRuntimeExt: std::any::Any + Send + Sync {
    fn refresh_opening_limits(&self, state: &mut GateInner);
    fn on_budget_changed(&self, state: &mut GateInner);
    fn on_position_qty_changed(&self, state: &mut GateInner, id: InstrumentId, qty: Decimal);
    fn on_mark(&self, state: &mut GateInner, id: InstrumentId, price: Decimal, ts_ns: u64);
    fn on_state_dirty(&self, state: &mut GateInner);
    fn on_breach(&self, error: &CommandError, strategy: Option<StrategyId>);
    /// Runs before acquiring the projection lock.
    fn before_simulation(&self);
}

pub const BPS_DENOMINATOR: i64 = 10_000;
pub const SECS_PER_DAY: u64 = 86_400;

pub fn rerr(code: &str, msg: impl Into<String>) -> CommandError {
    CommandError::new(code, msg)
}

#[derive(Clone, Debug)]
pub struct OpenOrderEntry {
    pub instrument_id: InstrumentId,
    pub strategy_id: Option<StrategyId>,
    pub side: OrderSide,
    pub price: Price,
    pub remaining_qty: Decimal,
    pub notional: Decimal,
    pub unit_budget: Option<Decimal>,
    pub identity: Option<Arc<dyn std::any::Any + Send + Sync>>,
    pub reduce_only: bool,
    pub is_resting_limit: bool,
}

pub struct GateInner {
    pub(super) external_admission_hook: Option<ExternalAdmissionHook>,
    pub runtime: Option<Box<dyn RiskRuntimeState>>,
    pub amendments: HashMap<ClientOrderId, AmendChain>,
    pub signals: Arc<GateSignals>,
    pub instance_id: u64,
    pub halt_epoch: u64,
    // Separate from dispatch leases. Clear must never reset or recycle a
    // counter while an older command still refers to this strategy.
    pub strategy_halt_epoch: Arc<AtomicU64>,
    pub strategy_halt_epochs: HashMap<String, Arc<AtomicU64>>,
    pub(super) dispatch_epoch: u64,
    pub(super) strategy_resume_epoch: HashMap<StrategyId, u64>,
    pub breach: Option<CommandError>,
    pub strategy_state: BTreeMap<String, StrategyRiskState>,
    pub pending_decisions: HashMap<ClientOrderId, StrategyId>,
    pub awaiting_equity: bool,
    pub config: PersistedRiskConfig,
    pub ledger: ExposureView,
    pub rates: RateLimits,
    pub price_freshness_budget: Option<Duration>,
}

impl GateInner {
    pub fn reconcile_pending(&self) -> bool {
        self.runtime.as_ref().is_some_and(|r| r.pending())
    }
    pub(super) fn mark_reconcile_dirty(&mut self) {
        if let Some(r) = &mut self.runtime {
            r.on_unverified_change();
        }
    }
    pub fn close_opening_gates(&self) {
        if let Some(r) = &self.runtime {
            r.on_halt_transition(true);
        }
    }
    pub fn sync_gates(&self) {
        if let Some(r) = &self.runtime {
            r.on_halt_transition(self.paused() || self.recovering() || !r.can_dispatch_opening());
        }
    }
    pub(super) fn check_opening_allowed(&self) -> Result<(), CommandError> {
        if let Some(r) = &self.runtime {
            return r.check_opening_allowed();
        }
        // Without a provider, a configured price buffer cannot be verified.
        if self.config.min_liquidation_buffer_bps.is_some()
            && let Some(id) = self.ledger.net_position_qty.keys().next()
        {
            return Err(rerr(
                "liquidation_price_unavailable",
                format!("Missing mark or liquidation price for {id}"),
            ));
        }
        Ok(())
    }
    pub fn paused(&self) -> bool {
        self.config.paused
            || self.breach.is_some()
            || self.runtime.as_ref().is_some_and(|r| r.is_paused())
    }
    pub fn recovering(&self) -> bool {
        self.awaiting_equity || self.runtime.as_ref().is_some_and(|r| r.is_recovering())
    }
    pub(super) fn halt_error(&self) -> Option<&CommandError> {
        self.runtime
            .as_ref()
            .and_then(|r| r.override_halt_error())
            .or(self.breach.as_ref())
    }
    pub fn invalidate_openings(&mut self) {
        self.dispatch_epoch += 1;
        self.halt_epoch = self.dispatch_epoch;
        if let Some(r) = &self.runtime {
            r.on_invalidate(self.halt_epoch);
        }
        self.strategy_resume_epoch.clear();
    }

    // Resume permits new orders only. Invalidate the affected strategy's
    // unsent commands without disturbing a sibling's backtest queue.
    pub fn invalidate_resumed_strategies(
        &mut self,
        candidate: &PersistedRiskConfig,
        resume: Option<&str>,
    ) {
        for sid in self.config.per_strategy.keys() {
            if (resume == Some(sid.as_str()) || !candidate.per_strategy.contains_key(sid))
                && self.strategy_paused(sid)
                && let Ok(id) = StrategyId::new_checked(sid.as_str())
            {
                self.dispatch_epoch += 1;
                self.strategy_resume_epoch.insert(id, self.dispatch_epoch);
            }
        }
    }
    pub fn from_config(config: PersistedRiskConfig) -> Result<Self, String> {
        config.validate()?;
        let rates = RateLimits::parse(&config)?;
        // Allocate only at construction. Counter addresses may be reused
        // after a guard is dropped, while its Copy receipts still exist.
        static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
        let instance_id = NEXT_INSTANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| "risk guard instance IDs exhausted")?;
        Ok(Self {
            amendments: HashMap::new(),
            external_admission_hook: None,
            runtime: None,
            signals: Arc::default(),
            instance_id,
            halt_epoch: 0,
            strategy_halt_epoch: Arc::default(),
            strategy_halt_epochs: HashMap::new(),
            dispatch_epoch: 0,
            strategy_resume_epoch: HashMap::new(),
            breach: None,
            strategy_state: BTreeMap::new(),
            pending_decisions: HashMap::new(),
            awaiting_equity: false,
            config,
            ledger: ExposureView::default(),
            rates,
            price_freshness_budget: Some(DEFAULT_QUOTE_FRESHNESS_BUDGET),
        })
    }
}

// Shared atomics let the market path skip locking when flat. Simulation time has
// a single writer (the engine thread), independent of wall-clock pacing.
#[derive(Default)]
pub struct GateSignals {
    // Shared with the node's account/order handlers and ordered ingress.
    pub state_version: Arc<AtomicU64>,
    pub global_event_sync: AtomicBool,
    pub has_positions: AtomicBool,
    pub simulation_ns: AtomicU64,
}

impl GateSignals {
    pub fn simulated_time(&self) -> Option<u64> {
        self.simulation_ns.load(Ordering::Relaxed).checked_sub(1)
    }
    pub fn refresh_positions(&self, ledger: &ExposureView) {
        self.has_positions.store(
            !ledger.net_position_qty.is_empty() || !ledger.holders.is_empty(),
            Ordering::Release,
        );
    }
}

pub fn utc_day_index() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() / SECS_PER_DAY)
}
pub fn effective_notional(o: &ProposedRiskOrder) -> Decimal {
    let base = o.quantity.abs() * o.price.as_decimal();
    o.notional.map_or(base, |n| n.max(base))
}

pub fn build_status(inner: &GateInner) -> RiskStatus {
    let per_strategy: BTreeMap<_, _> = inner
        .config
        .per_strategy
        .iter()
        .map(|(sid, limit)| {
            let state = inner.strategy_state.get(sid);
            let open_notional = StrategyId::new_checked(sid.as_str())
                .ok()
                .and_then(|id| inner.ledger.reserve.strategy_open_notional.get(&id))
                .copied()
                .unwrap_or(Decimal::ZERO);
            (
                sid.clone(),
                StrategyRiskStatus {
                    halt_reason: state.and_then(|s| s.breach.clone()),
                    paused: inner.strategy_paused(sid),
                    max_daily_loss: limit.max_daily_loss,
                    max_consecutive_rejections: limit.max_consecutive_rejections,
                    daily_pnl: state.map_or(Decimal::ZERO, |s| s.daily_pnl),
                    consecutive_rejections: state.map_or(0, |s| s.consecutive_rejections),
                    max_order_notional: limit.max_order_notional,
                    max_market_exposure: limit.max_market_exposure,
                    max_open_orders: limit.max_open_orders,
                    open_notional,
                },
            )
        })
        .collect();
    let c = &inner.config;
    RiskStatus {
        halt_reason: inner.halt_error().map(|e| e.message.clone()),
        recovering: inner.recovering(),
        paused: inner.paused(),
        max_order_notional: c.max_order_notional,
        max_market_exposure: c.max_market_exposure,
        max_account_exposure: c.max_account_exposure,
        max_adverse_price_bps: Some(
            c.max_adverse_price_bps
                .unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS),
        ),
        max_spread_bps: Some(c.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS)),
        min_liquidation_buffer_bps: c.min_liquidation_buffer_bps,
        max_daily_loss: c.max_daily_loss,
        max_drawdown_pct: c.max_drawdown_pct,
        max_open_orders: c.max_open_orders,
        max_order_submit_rate: c.max_order_submit_rate.clone(),
        max_cancel_rate: c.max_cancel_rate.clone(),
        open_orders_count: inner.ledger.reserve.open_orders_count,
        total_open_notional: inner.ledger.reserve.total_open_notional,
        current_equity: inner.ledger.current_equity,
        peak_equity: inner.ledger.peak_equity,
        day_start_equity: inner.ledger.day_start_equity,
        audit_dropped: inner.runtime.as_ref().map_or(0, |r| r.audit_dropped()),
        per_strategy,
    }
}
