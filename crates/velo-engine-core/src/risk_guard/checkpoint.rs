//! One coalescing writer per live gate. The dirty flag is durable before the
//! gate is exposed, so even a crash between a new peak and its asynchronous
//! checkpoint requires operator acknowledgement on the next startup.
use super::*;
use std::{
    sync::mpsc::{self, SyncSender, TrySendError},
    thread::{self, JoinHandle},
};
use velo_storage::risk_config::{RiskCheckpoint, RiskWatermarks};

impl GateInner {
    fn checkpoint(&self, clean_shutdown: bool) -> RiskCheckpoint {
        let v = &self.ledger;
        let watermarks = v
            .day_utc_index
            .zip(v.day_start_equity)
            .zip(v.peak_equity)
            .map(
                |((day_utc_index, day_start_equity), peak_equity)| RiskWatermarks {
                    day_utc_index,
                    day_start_equity,
                    peak_equity,
                    account_sample_ms: v.account_sample_ms,
                },
            );
        RiskCheckpoint {
            version: RiskCheckpoint::VERSION,
            clean_shutdown,
            watermarks,
            breach: self.breach.as_ref().map(|e| e.message.clone()),
            per_strategy: self.strategy_state.clone(),
        }
    }

    pub(super) fn restore_checkpoint(&mut self, store: &RiskConfigStore) -> anyhow::Result<()> {
        if let Some(state) = store.load_checkpoint()? {
            if let Some(w) = state.watermarks {
                self.ledger.day_utc_index = Some(w.day_utc_index);
                self.ledger.day_start_equity = Some(w.day_start_equity);
                self.ledger.peak_equity = Some(w.peak_equity);
                self.ledger.account_sample_ms = w.account_sample_ms;
            }
            self.strategy_state = state.per_strategy;
            self.strategy_state
                .retain(|sid, _| self.config.per_strategy.contains_key(sid));
            self.breach = state
                .breach
                .map(|detail| rerr("risk_breach_halted", detail));
            if !state.clean_shutdown && self.breach.is_none() {
                self.breach = Some(rerr(
                    "risk_breach_halted",
                    "Unclean shutdown: verify account and risk watermarks before resuming",
                ));
            }
        }
        self.awaiting_equity = true;
        store.save_checkpoint(&self.checkpoint(false))
    }

    fn checkpoint_failed(&mut self, error: CommandError, version: &AtomicU64) {
        if self.persistence_error.is_none() {
            self.persistence_error = Some(error);
            self.invalidate_openings();
            self.close_opening_gates();
            version.fetch_add(1, Ordering::Release);
        }
    }
}

type WriteResult = Result<(), CommandError>;
enum Request {
    Dirty,
    Flush(SyncSender<WriteResult>),
    Shutdown,
}

pub(super) struct RiskWriter {
    tx: SyncSender<Request>,
    task: Mutex<Option<JoinHandle<WriteResult>>>,
}

fn stopped() -> CommandError {
    rerr("risk_persist_failed", "Risk checkpoint writer stopped")
}

impl RiskWriter {
    pub(super) fn start(
        store: Arc<RiskConfigStore>,
        inner: Arc<Mutex<GateInner>>,
        version: Arc<AtomicU64>,
        audit: Option<Arc<AuditLog>>,
    ) -> anyhow::Result<Self> {
        // A queued request always snapshots *after* dequeue, under the same
        // lock as the producer. One pending notification covers all changes.
        let (tx, rx) = mpsc::sync_channel(1);
        let task = thread::Builder::new()
            .name("risk-checkpoint".into())
            .spawn(move || {
                let mut next_write = Instant::now();
                while let Ok(mut req) = rx.recv() {
                    // Bound background fsync load even if every tick is a
                    // new peak. Flush and shutdown always force a snapshot.
                    if matches!(req, Request::Dirty) {
                        if let Some(wait) = next_write.checked_duration_since(Instant::now()) {
                            thread::sleep(wait);
                        }
                        if let Ok(newer) = rx.try_recv() {
                            req = newer;
                        }
                    }
                    let shutdown = matches!(req, Request::Shutdown);
                    let state = {
                        let mut gate = inner.lock().unwrap();
                        if let Some(error) = &gate.persistence_error {
                            return Err(error.clone());
                        }
                        if shutdown {
                            gate.shutting_down = true;
                            gate.close_opening_gates();
                        }
                        gate.checkpoint(shutdown)
                    };
                    let result = store
                        .save_checkpoint(&state)
                        .map_err(|e| rerr("risk_persist_failed", format!("{e:#}")));
                    if let Err(ref error) = result {
                        inner
                            .lock()
                            .unwrap()
                            .checkpoint_failed(error.clone(), &version);
                        if let Some(audit) = &audit {
                            audit.record(AuditRecord::now(AuditEvent::RiskBreach {
                                rule: error.code.clone(),
                                detail: error.message.clone(),
                                strategy_id: None,
                            }));
                        }
                    }
                    if let Request::Flush(reply) = req {
                        let _ = reply.send(result.clone());
                    }
                    result?;
                    if shutdown {
                        return Ok(());
                    }
                    next_write = Instant::now() + Duration::from_millis(50);
                }
                Err(stopped())
            })?;
        Ok(Self {
            tx,
            task: Mutex::new(Some(task)),
        })
    }

    fn shutdown(&self) -> WriteResult {
        let mut task = self.task.lock().unwrap();
        if let Some(handle) = task.take() {
            let _ = self.tx.send(Request::Shutdown);
            handle.join().map_err(|_| stopped())??;
        }
        Ok(())
    }
}

impl Drop for RiskWriter {
    fn drop(&mut self) {
        if !thread::panicking() {
            let _ = self.shutdown();
        }
    }
}

impl VeloRiskGuard {
    pub(super) fn checkpoint_changed(&self, inner: &mut GateInner) {
        if let Some(writer) = &self.writer
            && self.signals.simulated_time().is_none()
            && !inner.shutting_down
            && let Err(TrySendError::Disconnected(_)) = writer.tx.try_send(Request::Dirty)
        {
            inner.checkpoint_failed(stopped(), &self.signals.state_version);
        }
    }

    // Operator commands run on a blocking thread. Never wait for disk while
    // holding the projection lock or in a quote/fill callback.
    pub(super) fn sync_checkpoint(&self) -> WriteResult {
        if let Some(writer) = &self.writer
            && self.signals.simulated_time().is_none()
        {
            let (tx, rx) = mpsc::sync_channel(1);
            writer.tx.send(Request::Flush(tx)).map_err(|_| stopped())?;
            rx.recv().map_err(|_| stopped())??;
        }
        Ok(())
    }

    /// Finish a live session after event delivery has stopped. This is terminal
    /// for live admissions, even if the host retains callback references.
    pub fn flush_risk_state(&self) -> WriteResult {
        if let Some(writer) = &self.writer {
            let _persist = self.persist_lock.lock().unwrap();
            writer.shutdown()?;
            if let Some(error) = &self.inner.lock().unwrap().persistence_error {
                return Err(error.clone());
            }
        }
        Ok(())
    }
}
