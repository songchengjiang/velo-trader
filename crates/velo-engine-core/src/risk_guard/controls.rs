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

/// Captured on the command thread before queueing any persistence work.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ResumeEpoch {
    halt: u64,
    emergency: bool,
}

impl GateInner {
    fn resume_epoch(&self) -> ResumeEpoch {
        ResumeEpoch {
            halt: self.halt_epoch,
            emergency: self.emergency_latched,
        }
    }

    fn check_resume(&self, expected: ResumeEpoch) -> Result<(), CommandError> {
        if self.resume_epoch() != expected {
            return Err(rerr("resume_superseded", "A newer halt superseded resume"));
        }
        if let Some(err) = &self.persistence_error {
            return Err(err.clone());
        }
        if self.recovering() {
            return Err(rerr(
                "recovery_in_progress",
                "Verify the account before resuming trading",
            ));
        }
        if let Some((_, detail)) = policy::check_drawdown_breach(&self.config, &self.ledger) {
            return Err(rerr("risk_breach_halted", detail));
        }
        Ok(())
    }
}

/// Disk has been staged but no opening permission has been granted. The host
/// must either commit on the command thread or roll back on a blocking thread.
#[must_use]
pub struct PreparedResume {
    gate: VeloRiskGuard,
    expected: ResumeEpoch,
    previous_breach: Option<CommandError>,
    restore_config: bool,
    committed: bool,
}

impl PreparedResume {
    /// Last blocking step. A halt during save or checkpoint must win.
    pub fn verify(&self) -> Result<(), CommandError> {
        self.gate.sync_checkpoint()?;
        self.gate.inner.lock().unwrap().check_resume(self.expected)
    }

    /// No disk I/O. This is the only point that can release the emergency latch.
    pub fn commit(&mut self) -> Result<RiskStatus, CommandError> {
        let mut inner = self.gate.inner.lock().unwrap();
        if self.committed || !inner.resume_pending {
            return Err(rerr("resume_superseded", "Resume is no longer pending"));
        }
        inner.check_resume(self.expected)?;
        if let Some(breach) = &inner.breach {
            return Err(breach.clone());
        }
        inner.config.paused = false;
        inner.session_paused = false;
        inner.emergency_latched = false;
        inner.resume_pending = false;
        self.committed = true;
        self.gate.publish_change();
        inner.sync_gates();
        Ok(build_status(&inner, self.gate.audit.as_deref()))
    }

    pub fn rollback(self) -> Result<(), CommandError> {
        if self.committed {
            return Ok(());
        }
        let gate = self.gate;
        let _persist = gate.persist_lock.lock().unwrap();
        let restore = if self.restore_config {
            gate.save_config(&gate.config())
        } else {
            Ok(())
        };
        {
            let mut inner = gate.inner.lock().unwrap();
            if inner.breach.is_none() {
                inner.breach = self.previous_breach;
            }
            if let Err(err) = &restore {
                inner.persistence_error = Some(err.clone());
                inner.invalidate_openings();
                gate.audit_breach(err, None);
            }
            inner.resume_pending = false;
            inner.sync_gates();
            gate.publish_change();
        }
        restore?;
        gate.sync_checkpoint()
    }
}

impl VeloRiskGuard {
    fn save_config(&self, config: &PersistedRiskConfig) -> Result<(), CommandError> {
        if let Some(store) = &self.store
            && self.signals.simulated_time().is_none()
        {
            store
                .save(config)
                .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        }
        Ok(())
    }

    #[must_use]
    pub fn resume_epoch(&self) -> ResumeEpoch {
        self.inner.lock().unwrap().resume_epoch()
    }

    #[must_use]
    pub fn resume_is_current(&self, expected: ResumeEpoch) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.halt_epoch == expected.halt && !inner.paused() && !inner.recovering()
    }

    #[must_use]
    pub fn emergency_latched(&self) -> bool {
        self.inner.lock().unwrap().emergency_latched
    }

    pub fn latch_emergency(&self, risk_engine: &Rc<RefCell<RiskEngine>>) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.invalidate_openings();
            inner.emergency_latched = true;
            inner.close_opening_gates();
            self.publish_change();
        }
        risk_engine
            .borrow_mut()
            .set_trading_state(TradingState::Reducing);
    }

    pub fn prepare_resume(&self, expected: ResumeEpoch) -> Result<PreparedResume, CommandError> {
        let persist = self.persist_lock.lock().unwrap();
        let (mut candidate, previous_breach) = {
            let mut inner = self.inner.lock().unwrap();
            inner.check_resume(expected)?;
            if inner.resume_pending {
                return Err(rerr(
                    "resume_pending",
                    "Another resume is awaiting confirmation",
                ));
            }
            inner.resume_pending = true;
            inner.close_opening_gates();
            self.publish_change();
            (inner.config.clone(), inner.breach.take())
        };
        let prepared = PreparedResume {
            gate: self.clone(),
            expected,
            previous_breach,
            restore_config: candidate.paused,
            committed: false,
        };
        // A session-only nuke never changes the operator's on-disk pause.
        if candidate.paused {
            candidate.paused = false;
            if let Err(err) = self.save_config(&candidate) {
                drop(persist);
                prepared.rollback()?;
                return Err(err);
            }
        }
        Ok(prepared)
    }

    fn mutate_config(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        refresh_limiters: bool,
        halt: bool,
        resume_strategy: Option<&str>,
        f: impl FnOnce(&mut PersistedRiskConfig) -> Result<(), CommandError>,
    ) -> Result<RiskStatus, CommandError> {
        let _persist_guard = self.persist_lock.lock().unwrap();
        let (candidate, limiters) = {
            let inner = self.inner.lock().unwrap();
            // Do not overwrite a staged operator config. Halt is always allowed
            // and invalidates the outstanding resume even if already paused.
            if inner.resume_pending && !halt {
                return Err(rerr("resume_pending", "Resume is awaiting confirmation"));
            }
            let mut candidate = inner.config.clone();
            f(&mut candidate)?;
            if let Some(sid) = resume_strategy {
                if let Some(err) = &inner.persistence_error {
                    return Err(err.clone());
                }
                if inner.recovering() {
                    return Err(rerr(
                        "recovery_in_progress",
                        "Verify the account before resuming trading",
                    ));
                }
                inner.check_strategy_resume(sid)?;
            }
            let limiters = if refresh_limiters {
                candidate
                    .validate()
                    .map_err(|m| rerr("invalid_argument", m))?;
                Some(RateLimits::parse(&candidate).map_err(|m| rerr("invalid_argument", m))?)
            } else {
                None
            };
            (candidate, limiters)
        };
        self.save_config(&candidate)?;
        let status = {
            let mut inner = self.inner.lock().unwrap();
            if halt {
                inner.invalidate_openings();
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
            if halt {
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
        if paused {
            self.set_paused_in_memory(true, risk_engine);
            return self.mutate_config(risk_engine, false, true, None, |c| {
                c.paused = true;
                Ok(())
            });
        }
        let expected = self.resume_epoch();
        if expected.emergency {
            return Err(rerr(
                "emergency_latched",
                "Resume through the emergency controller",
            ));
        }
        let mut prepared = self.prepare_resume(expected)?;
        let result = prepared.verify().and_then(|()| prepared.commit());
        if result.is_err() {
            prepared.rollback()?;
        }
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        result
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

#[cfg(test)]
mod resume_tests {
    use super::*;

    #[test]
    fn renewed_operator_halt_invalidates_staged_resume_even_if_already_paused() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
        let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        gate.on_equity_update(100.into());
        gate.set_paused(true, None).unwrap();
        let mut staged = gate.prepare_resume(gate.resume_epoch()).unwrap();
        staged.verify().unwrap();
        assert!(gate.is_paused() && !store.load().unwrap().paused);
        gate.set_paused(true, None).unwrap();
        assert_eq!(staged.commit().unwrap_err().code, "resume_superseded");
        staged.rollback().unwrap();
        assert!(gate.is_paused() && store.load().unwrap().paused);
        gate.set_paused(false, None).unwrap();
        assert!(!gate.is_paused() && !store.load().unwrap().paused);
    }

    #[test]
    fn failed_checkpoint_after_config_write_restores_operator_pause() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
        let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        gate.on_equity_update(100.into());
        gate.set_paused(true, None).unwrap();
        std::fs::remove_file(store.checkpoint_path()).unwrap();
        std::fs::create_dir(store.checkpoint_path()).unwrap();
        assert_eq!(
            gate.set_paused(false, None).unwrap_err().code,
            "risk_persist_failed"
        );
        assert!(gate.is_paused() && gate.config().paused && store.load().unwrap().paused);
        assert!(gate.set_paused(false, None).is_err());
    }
}
