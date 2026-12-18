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
    fn checkpoint(&self) -> RiskCheckpoint {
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
            clean_shutdown: false,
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
        store.save_checkpoint(&self.checkpoint())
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

type WriteResult<T = ()> = Result<T, CommandError>;
enum Request {
    Dirty,
    Flush(SyncSender<WriteResult>),
    Shutdown,
}

pub(super) struct RiskWriter {
    tx: SyncSender<Request>,
    task: Mutex<Option<JoinHandle<WriteResult<RiskCheckpoint>>>>,
    abnormal_exit: AtomicBool,
}

fn stopped() -> CommandError {
    rerr("risk_persist_failed", "Risk checkpoint writer stopped")
}

fn persist_failed(error: impl fmt::Display) -> CommandError {
    rerr("risk_persist_failed", format!("{error:#}"))
}

fn stop_and_join(
    tx: &SyncSender<Request>,
    handle: JoinHandle<WriteResult<RiskCheckpoint>>,
) -> WriteResult<RiskCheckpoint> {
    let _ = tx.send(Request::Shutdown);
    handle.join().map_err(|_| stopped())?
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
                        // Even the last snapshot is dirty until the writer has
                        // successfully persisted it AND the host confirms exit.
                        gate.checkpoint()
                    };
                    let result = store.save_checkpoint(&state).map_err(persist_failed);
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
                        return Ok(state);
                    }
                    next_write = Instant::now() + Duration::from_millis(50);
                }
                Err(stopped())
            })?;
        Ok(Self {
            tx,
            task: Mutex::new(Some(task)),
            abnormal_exit: AtomicBool::new(false),
        })
    }
}

impl Drop for RiskWriter {
    fn drop(&mut self) {
        // A dropped/aborted host never authorizes a clean checkpoint. Neither
        // a full request queue nor a slow fsync may block the LocalSet here.
        let Some(handle) = self
            .task
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        else {
            return;
        };
        let tx = self.tx.clone();
        let drain = move || {
            let _ = stop_and_join(&tx, handle);
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(drain);
        } else {
            drain();
        }
    }
}

// Stage the clean copy of the already validated, durable final snapshot on
// the same filesystem. A failed write or sync can only affect this temp file.
struct CleanCheckpoint {
    file: tempfile::NamedTempFile,
    path: std::path::PathBuf,
}

impl CleanCheckpoint {
    fn stage(path: std::path::PathBuf, mut state: RiskCheckpoint) -> WriteResult<Self> {
        state.clean_shutdown = true;
        let mut file =
            tempfile::NamedTempFile::new_in(path.parent().unwrap()).map_err(persist_failed)?;
        serde_json::to_writer_pretty(&mut file, &state).map_err(persist_failed)?;
        file.as_file().sync_all().map_err(persist_failed)?;
        Ok(Self { file, path })
    }

    fn publish(self) -> WriteResult {
        self.file.persist(self.path).map_err(persist_failed)?;
        Ok(())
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

    /// Latch a service failure before requesting an otherwise orderly node stop.
    pub fn mark_abnormal_exit(&self) {
        if let Some(writer) = &self.writer {
            writer.abnormal_exit.store(true, Ordering::Release);
        }
    }

    fn drain_writer(&self, normal_exit: bool) -> WriteResult<Option<CleanCheckpoint>> {
        let (Some(writer), Some(store)) = (&self.writer, &self.store) else {
            return Ok(None);
        };
        let _persist = self.persist_lock.lock().unwrap();
        let handle = writer.task.lock().unwrap().take().ok_or_else(stopped)?;
        let state = stop_and_join(&writer.tx, handle)?;
        if normal_exit && !writer.abnormal_exit.load(Ordering::Acquire) {
            return CleanCheckpoint::stage(store.checkpoint_path(), state).map(Some);
        }
        Ok(None)
    }

    /// Synchronous normal close for non-async callers (including simulation
    /// handoff). Live hosts must use `finish_live_session` after event delivery.
    pub fn flush_risk_state(&self) -> WriteResult {
        if let Some(checkpoint) = self.drain_writer(true)? {
            checkpoint.publish()?;
        }
        Ok(())
    }

    /// Always drain on exit, including failures. Cancelling the wait cannot
    /// cancel spawn_blocking. Grant permission to publish only after the
    /// worker has staged the file in time, then await its atomic rename.
    pub async fn finish_live_session(&self, normal_exit: bool, budget: Duration) -> WriteResult {
        if self.writer.is_none() {
            return Ok(());
        }
        let gate = self.clone();
        let (prepared, ready) = tokio::sync::oneshot::channel();
        let drain = tokio::task::spawn_blocking(move || {
            if let Some(checkpoint) = gate.drain_writer(normal_exit)? {
                let (publish, authorized) = tokio::sync::oneshot::channel();
                if prepared.send(publish).is_ok() && authorized.blocking_recv().is_ok() {
                    checkpoint.publish()?;
                }
            }
            Ok(())
        });
        tokio::select! {
            biased;
            () = tokio::time::sleep(budget) => {
                self.mark_abnormal_exit();
                return Err(persist_failed("Timed out flushing risk checkpoint"));
            }
            permission = ready => {
                // Dirty stops and failures close this channel without a request.
                if let Ok(publish) = permission {
                    let _ = publish.send(());
                }
            }
        }
        drain.await.map_err(persist_failed)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{runtime::Builder, task::LocalSet};

    const BUDGET: Duration = Duration::from_secs(5);

    fn session() -> (tempfile::TempDir, Arc<RiskConfigStore>, VeloRiskGuard) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
        let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        gate.on_equity_update(123.into());
        (dir, store, gate)
    }

    #[tokio::test]
    async fn only_a_successful_normal_stop_restores_without_acknowledgement() {
        for (normal, ipc_failed) in [(true, false), (false, false), (true, true)] {
            let (_dir, store, gate) = session();
            if ipc_failed {
                gate.mark_abnormal_exit();
            }
            gate.finish_live_session(normal, BUDGET).await.unwrap();
            let checkpoint = store.load_checkpoint().unwrap().unwrap();
            let clean = normal && !ipc_failed;
            assert_eq!(checkpoint.clean_shutdown, clean);
            assert_eq!(checkpoint.watermarks.unwrap().peak_equity, 123.into());
            let restarted = VeloRiskGuard::with_store(store, None).unwrap();
            assert_eq!(restarted.is_paused(), !clean);
            restarted.finish_live_session(false, BUDGET).await.unwrap();
        }
    }

    #[tokio::test]
    async fn failed_final_write_reports_failure_and_cannot_be_retried_as_clean() {
        let (_dir, store, gate) = session();
        gate.sync_checkpoint().unwrap();
        let path = store.checkpoint_path();
        let saved = path.with_extension("old");
        std::fs::rename(&path, &saved).unwrap();
        std::fs::create_dir(&path).unwrap();
        let error = gate.finish_live_session(true, BUDGET).await.unwrap_err();
        assert_eq!(error.code, "risk_persist_failed");
        assert!(gate.is_paused());
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(saved, path).unwrap();
        assert!(gate.finish_live_session(true, BUDGET).await.is_err());
        assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
    }

    #[test]
    fn timed_out_or_cancelled_drain_finishes_dirty_after_the_waiter_has_returned() {
        for cancel in [false, true] {
            let (_dir, store, gate) = session();
            let runtime = Builder::new_current_thread()
                .enable_time()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            runtime.block_on(async {
            // Occupy the only blocking thread until the waiter is gone.
            let (release, wait) = mpsc::channel();
            let (started, ready) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(BUDGET).unwrap();
            });
            ready.await.unwrap();
            if cancel {
                tokio::select! {
                    biased;
                    _ = gate.finish_live_session(true, BUDGET) => panic!("writer should be queued"),
                    () = std::future::ready(()) => {}
                }
            } else {
                let error = gate.finish_live_session(true, Duration::ZERO).await.unwrap_err();
                assert!(error.message.contains("Timed out"));
            }
            release.send(()).unwrap();
            blocker.await.unwrap();
        });
            drop(runtime); // join the late blocking job before inspecting disk
            assert!(gate.inner.lock().unwrap().shutting_down);
            assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
            assert!(VeloRiskGuard::with_store(store, None).unwrap().is_paused());
        }
    }

    #[test]
    fn local_set_can_release_a_blocked_writer_during_explicit_shutdown_and_drop() {
        for explicit in [true, false] {
            let (_dir, store, gate) = session();
            let runtime = Builder::new_current_thread().enable_time().build().unwrap();
            LocalSet::new().block_on(&runtime, async move {
                let inner = gate.inner.clone();
                let (release, wait) = mpsc::channel();
                let (locked, ready) = tokio::sync::oneshot::channel();
                let holder = tokio::task::spawn_blocking(move || {
                    let _lock = inner.lock().unwrap();
                    locked.send(()).unwrap();
                    wait.recv_timeout(BUDGET).unwrap();
                });
                ready.await.unwrap();
                // A synchronous send/join would prevent the LocalSet from
                // ever polling this task while the final snapshot is blocked.
                let resume = tokio::task::spawn_local(async move { release.send(()).unwrap() });
                if explicit {
                    gate.finish_live_session(true, BUDGET).await.unwrap();
                }
                drop(gate);
                resume.await.unwrap();
                holder.await.unwrap();
            });
            drop(runtime);
            let checkpoint = store.load_checkpoint().unwrap().unwrap();
            assert_eq!(checkpoint.clean_shutdown, explicit);
            assert_eq!(checkpoint.watermarks.unwrap().peak_equity, 123.into());
        }
    }
}
