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
    instance_id: u64,
    halt: u64,
    strategy_halt: u64,
    // The counters live for the gate's lifetime, including across clear.
    // Identity distinguishes equal counts without borrowing the command.
    strategy_scope: usize,
    emergency: bool,
    recovery: u64,
    connection: Option<SnapshotEpoch>,
}

impl GateInner {
    fn global_scope(&self, expected: ResumeEpoch) -> bool {
        self.instance_id == expected.instance_id
            && expected.strategy_scope == Arc::as_ptr(&self.strategy_halt_epoch).addr()
    }

    fn strategy_current(&self, strategy: Option<&str>, expected: ResumeEpoch) -> bool {
        let counter = match strategy {
            Some(sid) => self.strategy_halt_epochs.get(sid),
            None => Some(&self.strategy_halt_epoch),
        };
        counter.is_some_and(|c| {
            self.instance_id == expected.instance_id
                && Arc::as_ptr(c).addr() == expected.strategy_scope
                && c.load(Ordering::Acquire) == expected.strategy_halt
        })
    }

    fn recovery_current(&self, expected: ResumeEpoch) -> bool {
        !self.recovering()
            && self.signals.recovery_epoch.load(Ordering::Acquire) == expected.recovery
    }

    fn check_halts(&self, expected: ResumeEpoch) -> Result<(), CommandError> {
        if self.halt_epoch != expected.halt
            || self.emergency_latched != expected.emergency
            || self.shutting_down
        {
            return Err(superseded());
        }
        if self.pending_halts != 0 {
            return Err(halt_pending());
        }
        Ok(())
    }

    fn check_recovery(
        &self,
        expected: ResumeEpoch,
        account_current: bool,
    ) -> Result<(), CommandError> {
        self.check_halts(expected)?;
        if let Some(err) = &self.persistence_error {
            return Err(err.clone());
        }
        if !account_current || !self.recovery_current(expected) {
            return Err(stale_account());
        }
        Ok(())
    }
}

fn superseded() -> CommandError {
    rerr("resume_superseded", "A newer halt superseded resume")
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

// Clear removes the very keys used to restore a wallet's circuits. Keep
// their preimage across the venue callback, even after the account veto is
// retired. Only the final strategy check can authorize dropping those keys.
fn clear_backup(store: &RiskConfigStore) -> RiskConfigStore {
    RiskConfigStore::new(store.path().with_extension("clear-pending"))
}

// persist_lock stays held. The venue takes confirmation -> connection
// watch around unlink. Neither callback may acquire the admission lock.
fn retire_marker_unlocked(
    signals: &GateSignals,
    snapshot: Option<Arc<AccountSnapshot>>,
    strategy: Option<Arc<AtomicU64>>,
    expected: ResumeEpoch,
    path: &std::path::Path,
) -> Result<(), CommandError> {
    let mut veto = None;
    let mut unlink = || {
        if signals.halt_epoch.load(Ordering::Acquire) != expected.halt
            || signals.pending_halts.load(Ordering::Acquire) != 0
            || signals.emergency_latched.load(Ordering::Acquire) != expected.emergency
            || signals.shutting_down.load(Ordering::Acquire)
            || strategy
                .as_ref()
                .is_some_and(|counter| counter.load(Ordering::Acquire) != expected.strategy_halt)
        {
            veto = Some(superseded());
            return Err(std::io::Error::other("resume superseded"));
        }
        if signals.recovery_epoch.load(Ordering::Acquire) != expected.recovery {
            veto = Some(stale_account());
            return Err(std::io::Error::other("account recovery changed"));
        }
        std::fs::remove_file(path)
    };
    let result = match snapshot {
        Some(snapshot) => expected
            .connection
            .and_then(|epoch| (snapshot.retire)(epoch, &mut unlink)),
        None => Some(unlink()),
    };
    if let Some(error) = veto {
        return Err(error);
    }
    result
        .ok_or_else(stale_account)?
        .map_err(|e| rerr("risk_persist_failed", e.to_string()))
}

pub(super) fn load_operator_config(
    store: &RiskConfigStore,
    on_repair: impl FnOnce(&std::path::Path),
) -> anyhow::Result<PersistedRiskConfig> {
    let mut config = store.load()?;
    for backup in [strategy_backup(store), clear_backup(store)] {
        if backup.path().try_exists()? {
            let mut previous = backup.load()?;
            // A halt may have persisted after a failed rollback.
            previous.paused |= config.paused;
            store.save(&previous)?;
            std::fs::remove_file(backup.path())?;
            config = previous;
        }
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
    Pause(&'a str),
    Resume(&'a str, ResumeEpoch),
    ClearStrategy(&'a str, ResumeEpoch),
    ClearAll(ResumeEpoch),
}

impl<'a> ConfigChange<'a> {
    fn recovery(self) -> Option<(Option<&'a str>, ResumeEpoch)> {
        match self {
            Self::Resume(sid, epoch) | Self::ClearStrategy(sid, epoch) => Some((Some(sid), epoch)),
            Self::ClearAll(epoch) => Some((None, epoch)),
            _ => None,
        }
    }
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
        let mut inner = self.0.inner.lock().unwrap();
        inner.pending_halts -= 1;
        inner
            .signals
            .pending_halts
            .store(inner.pending_halts, Ordering::Release);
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
        self.gate.checked_resume(self.expected).map(drop)
    }

    /// Commit the operator decision on the command thread, without disk I/O.
    pub fn commit(&mut self) -> Result<(), CommandError> {
        let inner = self.gate.checked_resume(self.expected)?;
        if self.phase != ResumePhase::Staged || !inner.resume_pending {
            return Err(rerr("resume_superseded", "Resume is no longer pending"));
        }
        if let Some(breach) = &inner.breach {
            return Err(breach.clone());
        }
        // Keep the visible pause until publication survives a final halt
        // check. The worker stages the unpaused JSON using a private copy.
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
        let gate = self.gate.clone();
        let _persist = gate.persist_lock.lock().unwrap();
        if self.phase != ResumePhase::Committed {
            return Err(rerr("resume_superseded", "Resume was not committed"));
        }
        let mut config = {
            let inner = gate.checked_resume(self.expected)?;
            inner.config.clone()
        };
        config.paused = false;
        if self.operator_paused
            && let Some(store) = gate.live_store()
        {
            let marker = resume_marker(store);
            let result = (|| {
                gate.save_config(&config)?;
                after_write();
                #[cfg(debug_assertions)]
                gate.persistence_point("resume-before");
                let snapshot = {
                    let inner = gate.checked_resume(self.expected)?;
                    inner.account_snapshot.clone()
                };
                retire_marker_unlocked(&gate.signals, snapshot, None, self.expected, &marker)?;
                #[cfg(debug_assertions)]
                gate.persistence_point("resume-after");
                self.publish_checked()
            })();
            if let Err(error) = result {
                config.paused = true;
                gate.restore_config(&config, &RiskConfigStore::new(marker))?;
                return Err(error);
            }
            return Ok(());
        }
        self.publish_checked()
    }

    fn publish_checked(&mut self) -> Result<(), CommandError> {
        let mut inner = self.gate.inner.lock().unwrap();
        // A lost account after unlink is a committed decision, reported by
        // finish_if_ready. A concurrent halt must instead restore the pause.
        inner.check_halts(self.expected)?;
        inner.config.paused = false;
        self.phase = ResumePhase::Published;
        self.gate.publish_change();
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
        if self.phase != ResumePhase::Published {
            return Err(rerr("resume_superseded", "Resume was not published"));
        }
        let mut inner = self.gate.checked_resume(self.expected).map_err(|err| {
            if self.operator_paused && self.gate.live_store().is_some() {
                if err.code == "recovery_in_progress" {
                    return committed_recovery();
                }
                return rerr(
                    &err.code,
                    format!("Operator resume was committed. {}", err.message),
                );
            }
            err
        })?;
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
        inner.set_emergency(false);
        // Staging can still roll back. Only the final receipt acknowledges
        // the specific daily loss removed by this account resume.
        if self.previous_breach.is_some()
            && inner
                .ledger
                .account_loss_day
                .is_none_or(|d| Some(d) == inner.ledger.day_utc_index)
            && let Some(reset) = inner
                .ledger
                .prior_close
                .as_mut()
                .and_then(|c| c.reset.as_mut())
        {
            reset.acknowledge();
        }
        if self.previous_breach.is_some()
            && let Some(day) = inner.ledger.account_loss_day.take()
            && let Some(close) = &mut inner.ledger.prior_close
            && close.day == day
        {
            close.max_daily_loss = None;
        }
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
        self.resume_epoch_for(None)
    }

    /// Blocking command worker only, outside inner. Even an event that
    /// predates the initial sample may still be waiting on the coalescing
    /// writer. Keep any more specific persistence failure from the transaction.
    pub fn checkpoint_on_recovery_error(&self, error: CommandError) -> CommandError {
        if error.code == "risk_committed_checkpoint_failed" {
            return error;
        }
        match self.sync_checkpoint() {
            Err(failed) if error.code != "risk_persist_failed" => failed,
            _ => error,
        }
    }

    /// Bind a strategy recovery to its own halts, or a clear-all to every
    /// strategy. A global operator resume ignores the strategy field.
    pub fn resume_epoch_for(&self, strategy: Option<&str>) -> Result<ResumeEpoch, CommandError> {
        let (mut expected, snapshot) = {
            let mut inner = self.inner.lock().unwrap();
            let counter = inner.strategy_counter(strategy);
            let strategy_scope = Arc::as_ptr(counter).addr();
            let strategy_halt = counter.load(Ordering::Acquire);
            let epoch = ResumeEpoch {
                instance_id: inner.instance_id,
                halt: inner.halt_epoch,
                strategy_halt,
                strategy_scope,
                emergency: inner.emergency_latched,
                recovery: self.signals.recovery_epoch.load(Ordering::Acquire),
                connection: None,
            };
            (epoch, inner.account_snapshot.clone())
        };
        expected.connection = snapshot.and_then(|s| (s.read)());
        let current = self.account_current(expected);
        let inner = self.inner.lock().unwrap();
        if strategy.is_some() && !inner.strategy_current(strategy, expected) {
            return Err(superseded());
        }
        inner.check_recovery(expected, current)?;
        Ok(expected)
    }

    // A queued snapshot writer may block even another reader. Drop inner
    // before calling any venue reader, then validate recovery_epoch under
    // inner again: rebinding either source invalidates the entire sample.
    fn account_current(&self, expected: ResumeEpoch) -> bool {
        let (gates, snapshot) = {
            let inner = self.inner.lock().unwrap();
            if !inner.recovery_current(expected) {
                return false;
            }
            (inner.opening_gates.clone(), inner.account_snapshot.clone())
        };
        gates.iter().all(|g| g.account_snapshot_current())
            && snapshot
                .is_none_or(|s| expected.connection.is_some() && (s.read)() == expected.connection)
    }

    fn checked_resume(
        &self,
        expected: ResumeEpoch,
    ) -> Result<std::sync::MutexGuard<'_, GateInner>, CommandError> {
        let current = self.account_current(expected);
        let inner = self.inner.lock().unwrap();
        if !inner.global_scope(expected) {
            return Err(superseded());
        }
        inner.check_recovery(expected, current)?;
        if let Some((_, detail)) = policy::check_drawdown_breach(&inner.config, &inner.ledger) {
            return Err(rerr("risk_breach_halted", detail));
        }
        Ok(inner)
    }

    pub fn begin_halt(&self, engine: Option<&Rc<RefCell<RiskEngine>>>) -> PendingHalt {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.pending_halts += 1;
            inner
                .signals
                .pending_halts
                .store(inner.pending_halts, Ordering::Release);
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
        let current = self.account_current(expected);
        let inner = self.inner.lock().unwrap();
        if !inner.global_scope(expected) || inner.halt_epoch != expected.halt || inner.paused() {
            return Err(rerr(
                "resume_superseded",
                "Resume committed but trading was paused again",
            ));
        }
        if !current || !inner.recovery_current(expected) {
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
            inner.set_emergency(true);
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
            let mut inner = self.checked_resume(expected)?;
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

    // Called under persist_lock, never inner. A halt may have raced even
    // a successful unlink. Reinstate its veto if the JSON repair fails.
    fn restore_config(
        &self,
        previous: &PersistedRiskConfig,
        marker: &RiskConfigStore,
    ) -> Result<(), CommandError> {
        if let Err(repair) = self.save_config(previous) {
            let error = match marker.save(previous) {
                Ok(()) => repair,
                Err(e) => rerr(
                    "risk_persist_failed",
                    format!("{}; restoring veto failed: {e}", repair.message),
                ),
            };
            return Err(self.fence_persistence(error));
        }
        Ok(())
    }

    fn fence_persistence(&self, error: CommandError) -> CommandError {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.persistence_error = Some(error.clone());
            inner.invalidate_openings();
            inner.close_opening_gates();
            self.publish_change();
        }
        self.audit_breach(&error, None);
        error
    }

    fn remove_backup(&self, backup: &RiskConfigStore) -> Result<(), CommandError> {
        match std::fs::remove_file(backup.path()) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(self.fence_persistence(rerr("risk_persist_failed", e.to_string()))),
        }
    }

    /// Keep the final check and installation in the same critical section.
    /// Until then the live strategy state (including new fills and rejections)
    /// remains authoritative. Only the operator configuration rolls back.
    fn save_strategy_change(
        &self,
        candidate: &PersistedRiskConfig,
        expected: ResumeEpoch,
        strategy: Option<&str>,
        resume: Option<&str>,
        clear: Option<&RiskConfigStore>,
    ) -> Result<std::sync::MutexGuard<'_, GateInner>, CommandError> {
        let check = |before_unlink: bool| {
            let current = before_unlink && self.account_current(expected);
            let inner = self.inner.lock().unwrap();
            if !inner.strategy_current(strategy, expected) {
                return Err(superseded());
            }
            if before_unlink {
                inner.check_recovery(expected, current)?;
            } else {
                inner.check_halts(expected)?;
            }
            if let Some(sid) = resume {
                inner.check_strategy_resume(sid, candidate)?;
            }
            Ok(inner)
        };
        let Some(store) = self.live_store() else {
            return check(true);
        };
        let previous = check(true)?.config.clone();
        let backup = strategy_backup(store);
        backup
            .save(&previous)
            .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        let result = (|| {
            if let Some(clear) = clear {
                clear
                    .save(&previous)
                    .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
            }
            drop(check(true)?);
            self.save_config(candidate)?;
            #[cfg(debug_assertions)]
            self.persistence_point("strategy-before");
            let (snapshot, counter) = {
                let mut inner = check(true)?;
                (
                    inner.account_snapshot.clone(),
                    inner.strategy_counter(strategy).clone(),
                )
            };
            retire_marker_unlocked(
                &self.signals,
                snapshot,
                Some(counter),
                expected,
                backup.path(),
            )?;
            check(false)
        })();
        if result.is_err() {
            // A repair failure fences the checkpoint writer. Flush the live
            // circuit first, but still restore the limits if that flush fails.
            let checkpoint = self.sync_checkpoint();
            self.restore_config(&previous, &backup)?;
            self.remove_backup(&backup)?;
            if let Some(clear) = clear {
                self.remove_backup(clear)?;
            }
            checkpoint?;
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
        let _persist_guard = self.persist_lock.lock().unwrap();
        self.mutate_config_locked(risk_engine, refresh_limiters, change, f)
            .map_err(|error| {
                let Some((scope, epoch)) = change.recovery() else {
                    return error;
                };
                // Epochs decide which command won. They say nothing about
                // durability, including preflight errors and events during repair.
                let current = self.inner.lock().unwrap().strategy_current(scope, epoch);
                let error = self.checkpoint_on_recovery_error(error);
                if !current
                    && !matches!(
                        error.code.as_str(),
                        "risk_persist_failed" | "risk_committed_checkpoint_failed"
                    )
                {
                    superseded()
                } else {
                    error
                }
            })
    }

    fn mutate_config_locked(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        refresh_limiters: bool,
        change: ConfigChange<'_>,
        f: impl FnOnce(&mut PersistedRiskConfig) -> Result<(), CommandError>,
    ) -> Result<RiskStatus, CommandError> {
        let halt = change == ConfigChange::Halt;
        let resume_strategy = match change {
            ConfigChange::Resume(sid, _) => Some(sid),
            _ => None,
        };
        let clear = match change {
            ConfigChange::ClearStrategy(..) | ConfigChange::ClearAll(_) => {
                self.live_store().map(clear_backup)
            }
            _ => None,
        };
        let (candidate, limiters) = {
            let inner = self.inner.lock().unwrap();
            // Do not overwrite a staged operator config. Halt is always allowed
            // and invalidates the outstanding resume even if already paused.
            if inner.resume_pending && !halt {
                return Err(rerr("resume_pending", "Resume is awaiting confirmation"));
            }
            if !halt && let Some(error) = &inner.persistence_error {
                return Err(error.clone());
            }
            let mut candidate = inner.config.clone();
            f(&mut candidate)?;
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
        let retire_day;
        let status = {
            let mut inner = if let Some((strategy, expected)) = change.recovery() {
                self.save_strategy_change(
                    &candidate,
                    expected,
                    strategy,
                    resume_strategy,
                    clear.as_ref(),
                )?
            } else {
                self.save_config(&candidate)?;
                self.inner.lock().unwrap()
            };
            inner.invalidate_resumed_strategies(&candidate, resume_strategy);
            // Removed limits also release the run, but cannot resurrect leases
            // issued before the pause.
            for sid in inner.config.per_strategy.keys() {
                if !candidate.per_strategy.contains_key(sid)
                    && inner.strategy_paused(sid)
                    && !inner.ledger.continuing_loss(sid)
                {
                    for gate in &inner.opening_gates {
                        gate.set_strategy_paused(sid, false);
                    }
                }
            }
            if let ConfigChange::Pause(sid) = change {
                inner.bump_strategy_halt(sid);
            }
            // Capture the affected close before replacing the live state.
            // A later receipt must not retire a different day's protection.
            retire_day = inner
                .ledger
                .prior_close
                .as_ref()
                .and_then(|close| match change {
                    ConfigChange::ClearStrategy(..) | ConfigChange::ClearAll(_) => Some(close.day),
                    ConfigChange::Resume(sid, _) => inner.ledger.resume_loss_day(sid, close.day),
                    _ => None,
                });
            let previous = std::mem::replace(&mut inner.config, candidate);
            inner.refresh_liquidation_buffer();
            self.refresh_strategy_limits(&mut inner, Some(&previous), resume_strategy);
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
        if let Some(clear) = clear {
            self.remove_backup(&clear)?;
        }
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        if let Some((strategy, epoch)) = change.recovery() {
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
            let current = self.account_current(epoch);
            let mut inner = self.inner.lock().unwrap();
            if !inner.strategy_current(strategy, epoch) {
                return Err(superseded());
            }
            if let Err(err) = inner.check_recovery(epoch, current) {
                return Err(rerr(
                    "risk_committed_superseded",
                    format!(
                        "Risk configuration committed. Recheck current risk status. {}",
                        err.message
                    ),
                ));
            }
            if let Some(close) = &mut inner.ledger.prior_close
                && Some(close.day) == retire_day
            {
                close.clear_limits(strategy);
            }
            if let Some(sid) = resume_strategy {
                // Only the successful receipt releases earlier, no longer
                // amendable losses. It cannot retire an untouched close.
                let older = inner.ledger.older_losses.remove(sid);
                if let Some(day) = retire_day {
                    if inner.ledger.outstanding_losses.get(sid) == Some(&day) {
                        inner.ledger.outstanding_losses.remove(sid);
                    }
                    if inner.ledger.strategy_loss_days.get(sid) == Some(&day) {
                        inner.ledger.strategy_loss_days.remove(sid);
                    }
                }
                if older || retire_day.is_some() {
                    inner.sync_strategy_gate(sid);
                    self.publish_change();
                    return Ok(build_status(&inner, self.audit.as_deref()));
                }
            } else {
                inner.clear_unconfigured_losses(strategy);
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
            ConfigChange::Pause(strategy_id)
        } else {
            ConfigChange::Resume(strategy_id, self.resume_epoch_for(Some(strategy_id))?)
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
            .then(|| self.resume_epoch_for(update.strategy.as_deref()))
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
            (Some(sid), None) if paused == Some(true) => ConfigChange::Pause(sid),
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
        ledger.remember_reset_basis();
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
        self.clear_at(Some(strategy_id), self.resume_epoch_for(Some(strategy_id))?)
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
            match strategy {
                Some(sid) => ConfigChange::ClearStrategy(sid, expected),
                None => ConfigChange::ClearAll(expected),
            },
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

#[cfg(all(test, debug_assertions))]
mod strategy_loss_races {
    use super::*;

    #[test]
    fn first_unverified_pnl_invalidates_both_clear_scopes() {
        let gate = VeloRiskGuard::in_memory();
        let sid = "S-001";
        gate.configure(
            RiskLimitUpdate {
                strategy: Some(sid.into()),
                max_daily_loss: Some(5.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let single = gate.resume_epoch_for(Some(sid)).unwrap();
        let all = gate.resume_epoch_for(None).unwrap();
        assert!(
            gate.unverified_strategy_pnl(&mut gate.inner.lock().unwrap(), StrategyId::from(sid))
        );
        for (target, epoch) in [(Some(sid), single), (None, all)] {
            assert_eq!(
                gate.clear_at(target, epoch).unwrap_err().code,
                "resume_superseded"
            );
        }
        assert!(gate.status().per_strategy[sid].paused);
    }

    #[test]
    fn daily_loss_supersedes_queued_and_persisting_clear() {
        for target in [Some("S-001"), None] {
            for queued in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
                let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
                gate.on_equity_at(100.into(), 1);
                gate.configure(
                    RiskLimitUpdate {
                        strategy: Some("S-001".into()),
                        max_daily_loss: Some(5.into()),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
                let old = gate.config();
                let entry = ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("long"),
                    instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    strategy_id: Some(StrategyId::from("S-001")),
                    side: OrderSide::Buy,
                    price: Price::from("100"),
                    quantity: 1.into(),
                    reduce_only: false,
                    notional: Some(100.into()),
                    is_resting_limit: true,
                };
                gate.admit(std::slice::from_ref(&entry)).unwrap();
                let id = entry.instrument_id;
                gate.on_order_filled(
                    &entry.client_order_id,
                    id,
                    entry.side,
                    1.into(),
                    100.into(),
                    true,
                );
                let epoch = gate.resume_epoch_for(target).unwrap();
                if queued {
                    gate.on_mark(id, 95.into(), 2_000_000);
                } else {
                    let gate_for_mark = gate.clone();
                    let once = Mutex::new(Some(gate_for_mark));
                    gate.on_persistence_for_test(move |point| {
                        if point == "strategy-before" {
                            once.lock()
                                .unwrap()
                                .take()
                                .unwrap()
                                .on_mark(id, 95.into(), 2_000_000);
                        }
                    });
                }
                assert_eq!(
                    gate.clear_at(target, epoch).unwrap_err().code,
                    "resume_superseded"
                );
                assert_eq!(gate.config(), old);
                assert_eq!(store.load().unwrap(), old);
                assert!(gate.status().per_strategy["S-001"].paused);
                assert_eq!(
                    gate.set_strategy_paused("S-001", false).unwrap_err().code,
                    "strategy_halted"
                );
            }
        }
    }
}
