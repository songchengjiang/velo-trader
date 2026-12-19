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
    recovery: u64,
    connection: Option<SnapshotEpoch>,
}

impl GateInner {
    fn resume_epoch(&self) -> ResumeEpoch {
        ResumeEpoch {
            halt: self.halt_epoch,
            emergency: self.emergency_latched,
            recovery: self.recovery_epoch,
            connection: self.account_snapshot.as_ref().and_then(|s| (s.read)()),
        }
    }

    // Read the connection generation last. A fresh snapshot on a new socket
    // must not validate a decision made before the disconnect.
    fn account_current(&self, expected: ResumeEpoch) -> bool {
        !self.recovering()
            && self.recovery_epoch == expected.recovery
            && self
                .opening_gates
                .iter()
                .all(|g| g.account_snapshot_current())
            && self
                .account_snapshot
                .as_ref()
                .is_none_or(|s| expected.connection.is_some() && (s.read)() == expected.connection)
    }

    // persist_lock -> inner -> confirmation -> connection watch. Never call
    // back into a gate, save configuration or flush under the venue guards.
    // A close, revocation or halt must fall on one side of the unlink.
    fn retire_marker(
        &self,
        expected: ResumeEpoch,
        path: &std::path::Path,
    ) -> Result<(), CommandError> {
        let Some(snapshot) = &self.account_snapshot else {
            return retire(path);
        };
        let mut unlink = || std::fs::remove_file(path);
        expected
            .connection
            .and_then(|epoch| (snapshot.retire)(epoch, &mut unlink))
            .ok_or_else(stale_account)?
            .map_err(|e| rerr("risk_persist_failed", e.to_string()))
    }

    fn check_recovery(&self, expected: ResumeEpoch) -> Result<(), CommandError> {
        if self.halt_epoch != expected.halt || self.emergency_latched != expected.emergency {
            return Err(rerr("resume_superseded", "A newer halt superseded resume"));
        }
        if self.pending_halts != 0 {
            return Err(halt_pending());
        }
        if let Some(err) = &self.persistence_error {
            return Err(err.clone());
        }
        if !self.account_current(expected) {
            return Err(stale_account());
        }
        Ok(())
    }

    fn check_resume(&self, expected: ResumeEpoch) -> Result<(), CommandError> {
        self.check_recovery(expected)?;
        if let Some((_, detail)) = policy::check_drawdown_breach(&self.config, &self.ledger) {
            return Err(rerr("risk_breach_halted", detail));
        }
        Ok(())
    }
}

fn stale_account() -> CommandError {
    rerr(
        "recovery_in_progress",
        "Verify the account before resuming trading",
    )
}

fn halt_pending() -> CommandError {
    rerr("halt_pending", "An accepted halt is still being persisted")
}

fn committed_recovery() -> CommandError {
    rerr(
        "resume_committed_reconciling",
        "Operator resume was committed, but account verification changed. Check recovery and pause status before trading.",
    )
}

// The operator pause belongs to the environment. Never key this marker by the
// wallet-specific checkpoint path. Even an unreadable marker is a veto.
fn resume_marker(store: &RiskConfigStore) -> std::path::PathBuf {
    store.path().with_extension("resume-pending")
}

// Strategy recovery (including clear) can remove entire limit entries. Keep
// the preimage until the post-write check has authorized that exact change.
fn strategy_backup(store: &RiskConfigStore) -> RiskConfigStore {
    RiskConfigStore::new(store.path().with_extension("strategy-pending"))
}

fn retire(path: &std::path::Path) -> Result<(), CommandError> {
    std::fs::remove_file(path).map_err(|e| rerr("risk_persist_failed", e.to_string()))
}

pub(super) fn load_operator_config(
    store: &RiskConfigStore,
    on_repair: impl FnOnce(&std::path::Path),
) -> anyhow::Result<PersistedRiskConfig> {
    let mut config = store.load()?;
    let backup = strategy_backup(store);
    if backup.path().try_exists()? {
        let mut previous = backup.load()?;
        // A halt may have persisted after a failed rollback.
        previous.paused |= config.paused;
        store.save(&previous)?;
        std::fs::remove_file(backup.path())?;
        config = previous;
    }
    if resume_marker(store).try_exists()? && !config.paused {
        config.paused = true;
        on_repair(store.path());
        store.save(&config)?;
    }
    Ok(config)
}

/// Acquired on the command thread, owned by the blocking job until the halt
/// finishes. Disconnecting the client cannot release the fence early.
#[must_use]
pub struct PendingHalt(VeloRiskGuard);

#[derive(Clone, Copy, PartialEq)]
enum ConfigChange<'a> {
    Edit,
    Halt,
    Resume(&'a str, ResumeEpoch),
    Clear(ResumeEpoch),
}

impl PendingHalt {
    pub fn persist(self) -> Result<RiskStatus, CommandError> {
        self.0.mutate_config(None, false, ConfigChange::Halt, |c| {
            c.paused = true;
            Ok(())
        })
    }
}

impl Drop for PendingHalt {
    fn drop(&mut self) {
        self.0.inner.lock().unwrap().pending_halts -= 1;
    }
}

#[derive(PartialEq)]
enum ResumePhase {
    Staged,
    Committed,
    Published,
    Finished,
}

/// Only a committed operator decision can publish a new configuration.
/// The separate session and opening latches stay closed through publication.
#[must_use]
pub struct PreparedResume {
    gate: VeloRiskGuard,
    expected: ResumeEpoch,
    previous_breach: Option<CommandError>,
    operator_paused: bool,
    phase: ResumePhase,
}

impl PreparedResume {
    pub fn verify(&self) -> Result<(), CommandError> {
        self.gate.sync_checkpoint()?;
        self.gate.inner.lock().unwrap().check_resume(self.expected)
    }

    /// Commit the operator decision on the command thread, without disk I/O.
    pub fn commit(&mut self) -> Result<(), CommandError> {
        let mut inner = self.gate.inner.lock().unwrap();
        if self.phase != ResumePhase::Staged || !inner.resume_pending {
            return Err(rerr("resume_superseded", "Resume is no longer pending"));
        }
        inner.check_resume(self.expected)?;
        if let Some(breach) = &inner.breach {
            return Err(breach.clone());
        }
        inner.config.paused = false;
        self.phase = ResumePhase::Committed;
        self.gate.publish_change();
        Ok(())
    }

    /// Blocking worker only. Serialize against *every* config writer. A newer
    /// halt either invalidates this decision or persists after this writer.
    pub fn publish(&mut self) -> Result<(), CommandError> {
        self.publish_with(|| {})
    }

    fn publish_with(&mut self, after_write: impl FnOnce()) -> Result<(), CommandError> {
        let gate = &self.gate;
        let _persist = gate.persist_lock.lock().unwrap();
        if self.phase != ResumePhase::Committed {
            return Err(rerr("resume_superseded", "Resume was not committed"));
        }
        let mut config = {
            let inner = gate.inner.lock().unwrap();
            inner.check_resume(self.expected)?;
            inner.config.clone()
        };
        if self.operator_paused
            && let Some(store) = gate.live_store()
        {
            // Stage outside the admission lock. Only the atomic unlink is
            // serialized with a concurrent halt and connection revocation.
            let marker = resume_marker(store);
            let result = gate
                .save_config(&config)
                .map(|()| after_write())
                .and_then(|()| {
                    #[cfg(debug_assertions)]
                    gate.persistence_point("resume-before");
                    let inner = gate.inner.lock().unwrap();
                    inner.check_resume(self.expected)?;
                    inner.retire_marker(self.expected, &marker)?;
                    drop(inner);
                    #[cfg(debug_assertions)]
                    gate.persistence_point("resume-after");
                    Ok(())
                });
            if let Err(error) = result {
                // Normalize the JSON for readers. Safety on crash or repair
                // failure comes from the environment marker, not this write.
                config.paused = true;
                if let Err(repair) = gate.save_config(&config) {
                    gate.audit_breach(&repair, None);
                    return Err(repair);
                }
                return Err(error);
            }
        }
        self.phase = ResumePhase::Published;
        Ok(())
    }

    /// The LocalSet alone retires the emergency latch and reopens trading.
    pub fn finish(self) -> Result<RiskStatus, CommandError> {
        self.finish_if_ready(true)
    }

    /// Deleting the veto commits the operator decision. A lost account
    /// between that point and the LocalSet receipt keeps the session closed,
    /// but cannot turn the durable decision back into a failed write.
    pub fn finish_if_ready(mut self, account_ready: bool) -> Result<RiskStatus, CommandError> {
        let mut inner = self.gate.inner.lock().unwrap();
        if self.phase != ResumePhase::Published {
            return Err(rerr("resume_superseded", "Resume was not published"));
        }
        if let Err(err) = inner.check_resume(self.expected) {
            if self.operator_paused && self.gate.live_store().is_some() {
                if err.code == "recovery_in_progress" {
                    return Err(committed_recovery());
                }
                return Err(rerr(
                    &err.code,
                    format!("Operator resume was committed. {}", err.message),
                ));
            }
            return Err(err);
        }
        if !account_ready {
            return Err(
                if self.operator_paused && self.gate.live_store().is_some() {
                    committed_recovery()
                } else {
                    rerr(
                        "recovery_in_progress",
                        "Account verification changed during resume",
                    )
                },
            );
        }
        inner.session_paused = false;
        inner.emergency_latched = false;
        inner.resume_pending = false;
        self.phase = ResumePhase::Finished;
        self.gate.publish_change();
        inner.sync_gates();
        Ok(build_status(&inner, self.gate.audit.as_deref()))
    }
}

impl Drop for PreparedResume {
    fn drop(&mut self) {
        if self.phase == ResumePhase::Finished {
            return;
        }
        // Cancellation needs no filesystem cleanup. An abandoned marker is
        // conservative and can be retired by the next successful resume.
        let mut inner = self.gate.inner.lock().unwrap();
        if self.phase != ResumePhase::Published {
            inner.config.paused |= self.operator_paused;
        } else {
            inner.session_paused = true;
        }
        if inner.breach.is_none() && self.previous_breach.is_some() {
            inner.breach = self.previous_breach.take();
            self.gate.checkpoint_changed(&mut inner);
        }
        inner.resume_pending = false;
        inner.sync_gates();
        self.gate.publish_change();
    }
}

impl VeloRiskGuard {
    fn live_store(&self) -> Option<&RiskConfigStore> {
        self.store
            .as_deref()
            .filter(|_| self.signals.simulated_time().is_none())
    }

    fn save_config(&self, config: &PersistedRiskConfig) -> Result<(), CommandError> {
        if let Some(store) = self.live_store() {
            store
                .save(config)
                .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        }
        Ok(())
    }

    pub fn resume_epoch(&self) -> Result<ResumeEpoch, CommandError> {
        let inner = self.inner.lock().unwrap();
        let expected = inner.resume_epoch();
        inner.check_recovery(expected)?;
        Ok(expected)
    }

    pub fn begin_halt(&self, engine: Option<&Rc<RefCell<RiskEngine>>>) -> PendingHalt {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.pending_halts += 1;
            inner.invalidate_openings();
            inner.session_paused = true;
            inner.close_opening_gates();
            self.publish_change();
        }
        if let Some(re) = engine {
            re.borrow_mut().set_trading_state(TradingState::Reducing);
        }
        PendingHalt(self.clone())
    }

    #[must_use]
    pub fn resume_is_current(&self, expected: ResumeEpoch) -> bool {
        self.check_resume_receipt(expected).is_ok()
    }

    pub fn check_resume_receipt(&self, expected: ResumeEpoch) -> Result<(), CommandError> {
        let inner = self.inner.lock().unwrap();
        if inner.halt_epoch != expected.halt || inner.paused() {
            return Err(rerr(
                "resume_superseded",
                "Resume committed but trading was paused again",
            ));
        }
        if !inner.account_current(expected) {
            return Err(committed_recovery());
        }
        Ok(())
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
        let _persist = self.persist_lock.lock().unwrap();
        let (config, previous_breach) = {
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
            operator_paused: config.paused,
            phase: ResumePhase::Staged,
        };
        // Stage only a durable pause. The official JSON remains unchanged
        // until the command thread has committed this exact epoch.
        if config.paused
            && let Some(store) = self.live_store()
        {
            RiskConfigStore::new(resume_marker(store))
                .save(&config)
                .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        }
        Ok(prepared)
    }

    /// Return the projection guard still held so no halt can observe a
    /// retired backup and an old in-memory configuration.
    fn save_strategy_change(
        &self,
        candidate: &PersistedRiskConfig,
        expected: ResumeEpoch,
        resume: Option<&str>,
    ) -> Result<std::sync::MutexGuard<'_, GateInner>, CommandError> {
        let check = || {
            let inner = self.inner.lock().unwrap();
            inner.check_recovery(expected)?;
            if let Some(sid) = resume {
                inner.check_strategy_resume(sid)?;
            }
            Ok(inner)
        };
        let Some(store) = self.live_store() else {
            return check();
        };
        let previous = self.config();
        let backup = strategy_backup(store);
        backup
            .save(&previous)
            .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        let result = (|| {
            drop(check()?);
            self.save_config(candidate)?;
            #[cfg(debug_assertions)]
            self.persistence_point("strategy-before");
            let inner = check()?;
            inner.retire_marker(expected, backup.path())?;
            Ok(inner)
        })();
        if result.is_err() {
            // Never copy the candidate back into memory. Leave a durable
            // veto and fence further edits if even the repair fails.
            if let Err(repair) = self
                .save_config(&previous)
                .and_then(|()| retire(backup.path()))
            {
                let mut inner = self.inner.lock().unwrap();
                inner.persistence_error = Some(repair.clone());
                inner.invalidate_openings();
                inner.close_opening_gates();
                self.publish_change();
                return Err(repair);
            }
        }
        result
    }

    fn mutate_config(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        refresh_limiters: bool,
        change: ConfigChange<'_>,
        f: impl FnOnce(&mut PersistedRiskConfig) -> Result<(), CommandError>,
    ) -> Result<RiskStatus, CommandError> {
        let halt = change == ConfigChange::Halt;
        let (resume_strategy, expected) = match change {
            ConfigChange::Resume(sid, epoch) => (Some(sid), Some(epoch)),
            ConfigChange::Clear(epoch) => (None, Some(epoch)),
            _ => (None, None),
        };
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
            if let Some(expected) = expected {
                inner.check_recovery(expected)?;
                if let Some(sid) = resume_strategy {
                    inner.check_strategy_resume(sid)?;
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
            (candidate, limiters)
        };
        let status = {
            let mut inner = if let Some(expected) = expected {
                self.save_strategy_change(&candidate, expected, resume_strategy)?
            } else {
                self.save_config(&candidate)?;
                self.inner.lock().unwrap()
            };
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
        if let Some(epoch) = expected {
            #[cfg(debug_assertions)]
            self.persistence_point("strategy-after");
            self.sync_checkpoint().map_err(|err| {
                rerr(
                    "risk_committed_checkpoint_failed",
                    format!(
                        "Risk configuration committed, checkpoint failed: {}",
                        err.message
                    ),
                )
            })?;
            if let Err(err) = self.inner.lock().unwrap().check_recovery(epoch) {
                return Err(rerr(
                    "risk_committed_superseded",
                    format!(
                        "Risk configuration committed. Recheck current risk status. {}",
                        err.message
                    ),
                ));
            }
        } else {
            self.sync_checkpoint()?;
        }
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
            return self.begin_halt(risk_engine).persist();
        }
        let expected = self.resume_epoch()?;
        if expected.emergency {
            return Err(rerr(
                "emergency_latched",
                "Resume through the emergency controller",
            ));
        }
        let result = (|| {
            let mut prepared = self.prepare_resume(expected)?;
            prepared.verify()?;
            prepared.commit()?;
            prepared.publish()?;
            prepared.finish()
        })();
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
        let change = if paused {
            ConfigChange::Edit
        } else {
            ConfigChange::Resume(strategy_id, self.resume_epoch()?)
        };
        self.mutate_config(None, false, change, |c| {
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
        self.configure_inner(u, risk_engine, None, None)
    }

    /// Bind the entire command before it can queue behind disk work.
    pub fn prepare_configuration(
        self,
        update: RiskLimitUpdate,
        paused: Option<bool>,
    ) -> Result<impl FnOnce() -> Result<RiskStatus, CommandError> + Send, CommandError> {
        let epoch = (paused == Some(false))
            .then(|| self.resume_epoch())
            .transpose()?;
        Ok(move || self.configure_inner(update, None, paused, epoch))
    }

    fn configure_inner(
        &self,
        u: RiskLimitUpdate,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        paused: Option<bool>,
        epoch: Option<ResumeEpoch>,
    ) -> Result<RiskStatus, CommandError> {
        if u.is_empty() && paused.is_none() {
            return Err(rerr(
                "invalid_argument",
                "Specify at least one risk limit to set",
            ));
        }
        if paused.is_some() && u.strategy.is_none() {
            return Err(rerr(
                "invalid_argument",
                "--strategy-paused requires --strategy",
            ));
        }
        let change = match (u.strategy.as_deref(), epoch) {
            (Some(sid), Some(epoch)) => ConfigChange::Resume(sid, epoch),
            _ => ConfigChange::Edit,
        };
        self.mutate_config(risk_engine, !u.is_empty(), change, |c| {
            if let Some(sid) = &u.strategy {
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
                let e = c.per_strategy.entry(sid.clone()).or_default();
                e.paused = paused.unwrap_or(e.paused);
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
    /// Clear account limits before applying startup overrides (including the
    /// submit rate). Preserve all pauses and strategies before first equity.
    pub fn clear_startup_limits(&self) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, true, ConfigChange::Edit, |c| {
            *c = PersistedRiskConfig {
                paused: c.paused,
                per_strategy: std::mem::take(&mut c.per_strategy),
                ..Default::default()
            };
            Ok(())
        })
    }

    pub fn clear_limits(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        self.clear_inner(None, risk_engine, self.resume_epoch()?)
    }
    pub fn clear_strategy_limits(&self, strategy_id: &str) -> Result<RiskStatus, CommandError> {
        self.clear_at(Some(strategy_id), self.resume_epoch()?)
    }
    pub fn clear_at(
        &self,
        strategy: Option<&str>,
        expected: ResumeEpoch,
    ) -> Result<RiskStatus, CommandError> {
        self.clear_inner(strategy, None, expected)
    }
    fn clear_inner(
        &self,
        strategy: Option<&str>,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        expected: ResumeEpoch,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(
            risk_engine,
            strategy.is_none(),
            ConfigChange::Clear(expected),
            |c| {
                if let Some(strategy_id) = strategy {
                    c.per_strategy.remove(strategy_id);
                } else {
                    *c = PersistedRiskConfig {
                        paused: c.paused,
                        ..Default::default()
                    };
                }
                Ok(())
            },
        )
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

    #[derive(Debug, Default)]
    struct Snapshot {
        stale: AtomicBool,
        generation: AtomicU64,
    }

    impl OpeningGate for Snapshot {
        fn close(&self) {}
        fn open(&self) {}
        fn account_snapshot_current(&self) -> bool {
            !self.stale.load(Ordering::Acquire)
        }
    }

    fn staged(gate: &VeloRiskGuard) -> (Arc<Snapshot>, ResumeEpoch, PreparedResume) {
        let snapshot = Arc::new(Snapshot::default());
        gate.register_opening_gate(snapshot.clone());
        let current = snapshot.clone();
        gate.bind_account_snapshot(
            move || Some((current.generation.load(Ordering::Acquire), 0)),
            |_, unlink| Some(unlink()),
        );
        let epoch = gate.resume_epoch().unwrap();
        let mut pending = gate.prepare_resume(epoch).unwrap();
        pending.verify().unwrap();
        pending.commit().unwrap();
        (snapshot, epoch, pending)
    }

    fn restart(store: &RiskConfigStore, paused: bool) {
        for wallet in ["wallet-a", "wallet-b"] {
            let mut same_environment = RiskConfigStore::new(store.path().to_owned());
            same_environment.scope_checkpoint(wallet).unwrap();
            let gate = VeloRiskGuard::with_store(Arc::new(same_environment), None).unwrap();
            gate.on_equity_update(100.into());
            assert_eq!(gate.config().paused, paused);
            assert_eq!(gate.is_paused(), paused);
            gate.flush_risk_state().unwrap();
        }
    }

    #[test]
    fn disconnect_before_marker_retirement_preserves_pause() {
        let dir = tempfile::tempdir().unwrap();
        let (store, gate) = paused_gate(&dir);
        let (snapshot, _, mut pending) = staged(&gate);
        let result = pending.publish_with(|| {
            assert_crash_paused(&store, false);
            snapshot.stale.store(true, Ordering::Release);
        });
        assert!(result.is_err(), "stale snapshot retired the veto");
        drop(pending);
        assert!(gate.config().paused && store.load().unwrap().paused);
        gate.flush_risk_state().unwrap();
        restart(&store, true);
    }

    #[test]
    fn reconnect_before_marker_retirement_expires_resume() {
        let dir = tempfile::tempdir().unwrap();
        let (store, gate) = paused_gate(&dir);
        let (snapshot, _, mut pending) = staged(&gate);
        let result = pending.publish_with(|| {
            snapshot.generation.fetch_add(1, Ordering::Release);
        });
        assert!(
            result.is_err(),
            "new account generation accepted old resume"
        );
        drop(pending);
        assert!(gate.config().paused && store.load().unwrap().paused);
    }

    #[test]
    fn disconnect_after_marker_retirement_reports_committed_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let (store, gate) = paused_gate(&dir);
        let (snapshot, epoch, mut pending) = staged(&gate);
        pending.publish().unwrap();
        assert!(!resume_marker(&store).exists());
        snapshot.stale.store(true, Ordering::Release);
        let err = pending.finish().unwrap_err();
        assert_eq!(err.code, "resume_committed_reconciling");
        assert!(!gate.resume_is_current(epoch));
        assert!(gate.is_paused() && !gate.config().paused);
        gate.flush_risk_state().unwrap();
        restart(&store, false);
    }

    #[test]
    fn old_receipt_expires_after_full_reconciliation() {
        let dir = tempfile::tempdir().unwrap();
        let (_, gate) = paused_gate(&dir);
        let (_, epoch, mut pending) = staged(&gate);
        pending.publish().unwrap();
        pending.finish().unwrap();
        assert!(gate.resume_is_current(epoch));
        gate.set_reconcile_blocking(true);
        gate.set_reconcile_blocking(false);
        assert!(!gate.resume_is_current(epoch));
    }

    #[test]
    fn interrupted_strategy_clear_recovers_limits_and_keeps_newer_halt() {
        let dir = tempfile::tempdir().unwrap();
        let store = RiskConfigStore::new(dir.path().join("risk.json"));
        let mut previous = PersistedRiskConfig::default();
        previous
            .per_strategy
            .entry("S-001".into())
            .or_default()
            .paused = true;
        strategy_backup(&store).save(&previous).unwrap();
        store
            .save(&PersistedRiskConfig {
                paused: true,
                ..Default::default()
            })
            .unwrap();
        let recovered = load_operator_config(&store, |_| {}).unwrap();
        assert!(recovered.paused && recovered.per_strategy["S-001"].paused);
        assert_eq!(recovered, store.load().unwrap());
        assert!(!strategy_backup(&store).path().exists());
    }

    #[test]
    fn stale_snapshot_allows_reduce_cancel_and_verified_account_recovery() {
        let gate = VeloRiskGuard::in_memory();
        let snapshot = Arc::new(Snapshot::default());
        snapshot.stale.store(true, Ordering::Release);
        gate.register_opening_gate(snapshot.clone());
        assert!(gate.clear_limits(None).is_err());
        gate.set_reconcile_blocking(true);
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let cid = ClientOrderId::from("R-001");
        gate.admit(&[ProposedRiskOrder {
            client_order_id: cid,
            instrument_id: id,
            strategy_id: None,
            side: OrderSide::Sell,
            price: Price::from("100"),
            quantity: Decimal::ONE,
            reduce_only: true,
            notional: Some(100.into()),
            is_resting_limit: true,
        }])
        .unwrap();
        gate.admit_cancel(1).unwrap();
        gate.on_order_canceled(&cid);
        gate.sync_verified_account(
            &Cache::default(),
            &id.venue,
            &AccountId::from("HYPERLIQUID-001"),
            1000,
            100.into(),
            &[],
        )
        .unwrap();
        snapshot.stale.store(false, Ordering::Release);
        gate.set_reconcile_blocking(false);
        assert!(gate.resume_epoch().is_ok());
    }

    #[test]
    fn cold_equity_then_snapshot_then_unblock_and_paper_default() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
        let gate = VeloRiskGuard::with_store(store, None).unwrap();
        let snapshot = Arc::new(Snapshot::default());
        snapshot.stale.store(true, Ordering::Release);
        gate.register_opening_gate(snapshot.clone());
        gate.set_reconcile_blocking(true);
        gate.on_equity_update(100.into());
        assert_eq!(gate.status().current_equity, Some(100.into()));
        snapshot.stale.store(false, Ordering::Release);
        assert!(gate.set_paused(false, None).is_err());
        gate.set_reconcile_blocking(false);
        gate.set_paused(false, None).unwrap();
        let paper = VeloRiskGuard::in_memory();
        assert!(paper.live_store().is_none());
        paper.set_paused(true, None).unwrap();
        paper.set_paused(false, None).unwrap();
    }

    fn paused_gate(dir: &tempfile::TempDir) -> (Arc<RiskConfigStore>, VeloRiskGuard) {
        let mut store = RiskConfigStore::new(dir.path().join("risk.json"));
        store.scope_checkpoint("wallet-a").unwrap();
        let store = Arc::new(store);
        let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        gate.on_equity_update(100.into());
        gate.set_paused(true, None).unwrap();
        (store, gate)
    }

    // Copy the durable image before any Drop, error handling or shutdown can
    // change it. Each restart gets an independent copy of that same image.
    fn assert_crash_paused(store: &RiskConfigStore, formal_pause: bool) {
        assert_eq!(store.load().unwrap().paused, formal_pause);
        for wallet in ["wallet-a", "clean-wallet"] {
            let image = tempfile::tempdir().unwrap();
            let mut recovered = RiskConfigStore::new(image.path().join("risk.json"));
            recovered.scope_checkpoint(wallet).unwrap();
            std::fs::copy(store.path(), recovered.path()).unwrap();
            std::fs::copy(resume_marker(store), resume_marker(&recovered)).unwrap();
            if wallet == "wallet-a" {
                std::fs::copy(store.checkpoint_path(), recovered.checkpoint_path()).unwrap();
            }
            let recovered = Arc::new(recovered);
            let gate = VeloRiskGuard::with_store(recovered.clone(), None).unwrap();
            gate.on_equity_update(100.into());
            assert!(gate.config().paused && gate.is_paused() && recovered.load().unwrap().paused);
            assert!(!gate.reconcile_blocking());
        }
    }

    #[test]
    fn crash_before_publication_or_repair_preserves_pause_across_wallets() {
        let dir = tempfile::tempdir().unwrap();
        let (store, gate) = paused_gate(&dir);
        let mut staged = gate.prepare_resume(gate.resume_epoch().unwrap()).unwrap();
        staged.verify().unwrap();
        assert_crash_paused(&store, true);
        staged.commit().unwrap();
        assert!(gate.is_paused());
        assert_crash_paused(&store, true);
        let result = staged.publish_with(|| {
            // A new freeze after JSON replacement but before the veto is
            // retired must invalidate publication even if repair never runs.
            gate.set_paused_in_memory(true, None);
            assert_crash_paused(&store, false);
        });
        assert_eq!(result.unwrap_err().code, "resume_superseded");
        drop(staged);
        assert!(gate.is_paused() && store.load().unwrap().paused);
        gate.set_paused(false, None).unwrap();
        assert!(!resume_marker(&store).exists());
        assert!(!gate.is_paused() && !store.load().unwrap().paused);
    }

    #[test]
    fn interrupted_publication_and_repeated_halts_cannot_reorder_writes() {
        let dir = tempfile::tempdir().unwrap();
        let (store, gate) = paused_gate(&dir);
        let mut staged = gate.prepare_resume(gate.resume_epoch().unwrap()).unwrap();
        staged.verify().unwrap();
        staged.commit().unwrap();
        let older = gate.begin_halt(None);
        let newer = gate.begin_halt(None);
        newer.persist().unwrap();
        assert_eq!(
            gate.set_paused(false, None).unwrap_err().code,
            "halt_pending"
        );
        older.persist().unwrap();
        assert_eq!(staged.publish().unwrap_err().code, "resume_superseded");
        drop(staged);
        assert!(gate.config().paused && store.load().unwrap().paused);
        for pause in [false, true, true, false, true, false] {
            gate.set_paused(pause, None).unwrap();
            assert_eq!(gate.is_paused(), pause);
            assert_eq!(store.load().unwrap().paused, pause);
        }
    }

    #[test]
    fn marker_write_failure_and_publication_failure_leave_openings_closed() {
        let dir = tempfile::tempdir().unwrap();
        let (store, gate) = paused_gate(&dir);
        let marker = resume_marker(&store);
        std::fs::create_dir(&marker).unwrap();
        assert_eq!(
            gate.set_paused(false, None).unwrap_err().code,
            "risk_persist_failed"
        );
        assert!(gate.is_paused() && store.load().unwrap().paused);
        std::fs::remove_dir(&marker).unwrap();
        let mut staged = gate.prepare_resume(gate.resume_epoch().unwrap()).unwrap();
        staged.verify().unwrap();
        staged.commit().unwrap();
        // Force replacement and repair to fail, with the durable veto intact.
        std::fs::remove_file(store.path()).unwrap();
        std::fs::create_dir(store.path()).unwrap();
        assert_eq!(staged.publish().unwrap_err().code, "risk_persist_failed");
        drop(staged);
        assert!(gate.config().paused && gate.is_paused() && marker.exists());
        std::fs::remove_dir(store.path()).unwrap();
        assert!(load_operator_config(&store, |_| {}).unwrap().paused);
    }

    #[test]
    fn renewed_operator_halt_invalidates_staged_resume_even_if_already_paused() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
        let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        gate.on_equity_update(100.into());
        gate.set_paused(true, None).unwrap();
        let mut staged = gate.prepare_resume(gate.resume_epoch().unwrap()).unwrap();
        staged.verify().unwrap();
        assert!(gate.is_paused() && store.load().unwrap().paused);
        gate.set_paused(true, None).unwrap();
        assert_eq!(staged.commit().unwrap_err().code, "resume_superseded");
        drop(staged);
        assert!(gate.is_paused() && store.load().unwrap().paused);
        gate.set_paused(false, None).unwrap();
        assert!(!gate.is_paused() && !store.load().unwrap().paused);
    }

    #[test]
    fn failed_checkpoint_never_publishes_operator_resume() {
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
