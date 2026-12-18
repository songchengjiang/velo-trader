//! Operator controls, configuration persistence and their status projection.
use super::*;
use nautilus_model::enums::TradingState;
use nautilus_risk::engine::RiskEngine;
use std::{cell::RefCell, rc::Rc};
use velo_command::protocol::{
    DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS, RiskStatus, StrategyRiskStatus,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RiskLimitUpdate {
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
    pub min_liquidation_buffer_bps: Option<u32>,
    pub max_daily_loss: Option<Decimal>,
    pub max_consecutive_rejections: Option<u32>,
    pub max_drawdown_pct: Option<Decimal>,
    pub max_open_orders: Option<usize>,
    pub max_order_submit_rate: Option<String>,
    pub max_cancel_rate: Option<String>,
    pub strategy: Option<String>,
}

impl RiskLimitUpdate {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.max_order_notional.is_none()
            && self.max_market_exposure.is_none()
            && self.max_account_exposure.is_none()
            && self.max_adverse_price_bps.is_none()
            && self.max_spread_bps.is_none()
            && self.min_liquidation_buffer_bps.is_none()
            && self.max_daily_loss.is_none()
            && self.max_consecutive_rejections.is_none()
            && self.max_drawdown_pct.is_none()
            && self.max_open_orders.is_none()
            && self.max_order_submit_rate.is_none()
            && self.max_cancel_rate.is_none()
    }
}

impl VeloRiskGuard {
    fn mutate_config(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        refresh_limiters: bool,
        sync_gates: bool,
        resume_strategy: Option<&str>,
        f: impl FnOnce(&mut PersistedRiskConfig) -> Result<(), CommandError>,
    ) -> Result<RiskStatus, CommandError> {
        let _persist_guard = self.persist_lock.lock().unwrap();
        let (mut candidate, limiters, epoch) = {
            let inner = self.inner.lock().unwrap();
            let mut candidate = inner.config.clone();
            f(&mut candidate)?;
            if sync_gates && !candidate.paused || resume_strategy.is_some() {
                if let Some(err) = &inner.persistence_error {
                    return Err(err.clone());
                }
                if inner.recovering() {
                    return Err(rerr(
                        "recovery_in_progress",
                        "Verify the account before resuming trading",
                    ));
                }
                if let Some(sid) = resume_strategy {
                    inner.check_strategy_resume(sid)?;
                } else if let Some((_, detail)) =
                    policy::check_drawdown_breach(&candidate, &inner.ledger)
                {
                    return Err(rerr("risk_breach_halted", detail));
                }
            }
            let limiters = if refresh_limiters {
                candidate
                    .validate()
                    .map_err(|m| rerr("invalid_argument", m))?;
                Some(RateLimits::parse(&candidate).map_err(|m| rerr("invalid_argument", m))?)
            } else {
                None
            };
            (candidate, limiters, inner.halt_epoch)
        };
        if let Some(store) = &self.store
            && self.signals.simulated_time().is_none()
        {
            store
                .save(&candidate)
                .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        }
        let status = {
            let mut inner = self.inner.lock().unwrap();
            let superseded = inner.halt_epoch != epoch;
            if !sync_gates || superseded {
                candidate.paused = inner.config.paused;
            }
            // Only an explicit pause/resume can replace the session latch.
            if sync_gates && !superseded {
                if candidate.paused && !inner.config.paused {
                    inner.invalidate_openings();
                }
                inner.session_paused = false;
                if !candidate.paused && !inner.recovering() {
                    inner.breach = None;
                }
            }
            inner.invalidate_resumed_strategies(&candidate, resume_strategy);
            // Removed limits also release the run, but cannot resurrect leases
            // issued before the pause.
            for sid in inner.config.per_strategy.keys() {
                if !candidate.per_strategy.contains_key(sid) && inner.strategy_paused(sid) {
                    for gate in &inner.opening_gates {
                        gate.set_strategy_paused(sid, false);
                    }
                }
            }
            inner.config = candidate;
            inner.refresh_liquidation_buffer();
            self.refresh_strategy_limits(&mut inner, resume_strategy);
            for sid in inner.config.per_strategy.keys() {
                inner.sync_strategy_gate(sid);
            }
            if inner.breach.is_none() {
                let _ = self.maybe_drawdown_halt(&mut inner);
            }
            self.publish_change();
            if let Some(next) = limiters {
                // Orders may have consumed tokens while persistence was in progress.
                let now = self.signals.simulated_time();
                inner.rates.reconfigure(next, now);
            }
            if sync_gates {
                inner.sync_gates();
            }
            build_status(&inner, self.audit.as_deref())
        };
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        self.sync_checkpoint()?;
        Ok(status)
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
        build_status(&self.inner.lock().unwrap(), self.audit.as_deref())
    }

    pub fn sync_to_risk_engine(&self, risk_engine: &Rc<RefCell<RiskEngine>>) {
        risk_engine
            .borrow_mut()
            .set_trading_state(if self.is_paused() {
                TradingState::Reducing
            } else {
                TradingState::Active
            });
    }
    pub fn set_paused_in_memory(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) {
        {
            let mut i = self.inner.lock().unwrap();
            i.invalidate_openings();
            i.session_paused = paused;
            self.publish_change();
            i.sync_gates();
        }
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
    }
    pub fn set_paused(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(risk_engine, false, true, None, |c| {
            c.paused = paused;
            Ok(())
        })
    }
    pub fn set_strategy_paused(
        &self,
        strategy_id: &str,
        paused: bool,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, (!paused).then_some(strategy_id), |c| {
            c.per_strategy
                .entry(strategy_id.to_owned())
                .or_default()
                .paused = paused;
            Ok(())
        })
    }
    pub fn configure(
        &self,
        u: RiskLimitUpdate,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        if u.is_empty() {
            return Err(rerr(
                "invalid_argument",
                "Specify at least one risk limit to set",
            ));
        }
        self.mutate_config(risk_engine, true, false, None, |c| {
            if let Some(sid) = u.strategy {
                if u.max_account_exposure.is_some()
                    || u.max_adverse_price_bps.is_some()
                    || u.max_spread_bps.is_some()
                    || u.max_drawdown_pct.is_some()
                    || u.min_liquidation_buffer_bps.is_some()
                    || u.max_order_submit_rate.is_some()
                    || u.max_cancel_rate.is_some()
                {
                    return Err(rerr(
                        "invalid_argument",
                        "Account-only limits cannot be set with --strategy",
                    ));
                }
                let e = c.per_strategy.entry(sid).or_default();
                e.max_order_notional = u.max_order_notional.or(e.max_order_notional);
                e.max_market_exposure = u.max_market_exposure.or(e.max_market_exposure);
                e.max_open_orders = u.max_open_orders.or(e.max_open_orders);
                e.max_daily_loss = u.max_daily_loss.or(e.max_daily_loss);
                e.max_consecutive_rejections = u
                    .max_consecutive_rejections
                    .or(e.max_consecutive_rejections);
            } else {
                if u.max_consecutive_rejections.is_some() {
                    return Err(rerr(
                        "invalid_argument",
                        "--max-consecutive-rejections requires --strategy",
                    ));
                }
                c.max_order_notional = u.max_order_notional.or(c.max_order_notional);
                c.max_market_exposure = u.max_market_exposure.or(c.max_market_exposure);
                c.max_account_exposure = u.max_account_exposure.or(c.max_account_exposure);
                c.max_adverse_price_bps = u.max_adverse_price_bps.or(c.max_adverse_price_bps);
                c.max_spread_bps = u.max_spread_bps.or(c.max_spread_bps);
                c.min_liquidation_buffer_bps = u
                    .min_liquidation_buffer_bps
                    .or(c.min_liquidation_buffer_bps);
                c.max_daily_loss = u.max_daily_loss.or(c.max_daily_loss);
                c.max_drawdown_pct = u.max_drawdown_pct.or(c.max_drawdown_pct);
                c.max_open_orders = u.max_open_orders.or(c.max_open_orders);
                if u.max_order_submit_rate.is_some() {
                    c.max_order_submit_rate = u.max_order_submit_rate;
                }
                if u.max_cancel_rate.is_some() {
                    c.max_cancel_rate = u.max_cancel_rate;
                }
            }
            Ok(())
        })
    }
    pub fn reset_drawdown_watermarks(&self) -> Result<RiskStatus, CommandError> {
        let _persist_guard = self.persist_lock.lock().unwrap();
        let mut inner = self.inner.lock().unwrap();
        if let Some(error) = &inner.persistence_error {
            return Err(error.clone());
        }
        if inner.recovering() || inner.ledger.current_equity.is_none() {
            return Err(rerr(
                "recovery_in_progress",
                "A current account valuation is required before resetting watermarks",
            ));
        }
        let ledger = &mut inner.ledger;
        ledger.day_start_equity = ledger.current_equity;
        ledger.peak_equity = ledger.current_equity;
        self.publish_change();
        drop(inner);
        self.sync_checkpoint()?;
        Ok(self.status())
    }
    pub fn clear_limits(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(risk_engine, true, false, None, |c| {
            *c = PersistedRiskConfig {
                paused: c.paused,
                ..Default::default()
            };
            Ok(())
        })
    }
    pub fn clear_strategy_limits(&self, strategy_id: &str) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, None, |c| {
            c.per_strategy.remove(strategy_id);
            Ok(())
        })
    }
}

fn build_status(inner: &GateInner, audit: Option<&AuditLog>) -> RiskStatus {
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
        halt_reason: inner
            .persistence_error
            .as_ref()
            .or(inner.breach.as_ref())
            .map(|e| e.message.clone()),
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
        audit_dropped: audit.map_or(0, AuditLog::dropped_count),
        per_strategy,
    }
}
