//! One coalescing writer per live gate. The dirty flag is durable before the
//! gate is exposed, so even a crash between a new peak and its asynchronous
//! checkpoint requires operator acknowledgement on the next startup.
use super::*;
use std::{
    path::{Path, PathBuf},
    sync::{
        LazyLock,
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
};
use tokio::runtime::{Handle, Id, Runtime};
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
    task: WriterSlot,
    abnormal_exit: AtomicBool,
}

// Register at creation, including inside a blocking startup loader that
// fails before it can return a gate to the service. Tokio enters the same
// runtime on its blocking workers. Independent runtimes never share a drain.
type WriterSlot = Arc<Mutex<Option<WriterTask>>>;
static SERVICE_WRITERS: LazyLock<Mutex<HashMap<Id, Vec<WriterSlot>>>> =
    LazyLock::new(Mutex::default);

struct WriterTask {
    tx: SyncSender<Request>,
    handle: Option<JoinHandle<WriteResult<RiskCheckpoint>>>,
}

impl WriterTask {
    fn join(&mut self) -> WriteResult<RiskCheckpoint> {
        let handle = self.handle.take().ok_or_else(stopped)?;
        let _ = self.tx.send(Request::Shutdown);
        handle.join().map_err(|_| stopped())?
    }
}

impl Drop for WriterTask {
    fn drop(&mut self) {
        // Even cancellation of a queued standalone cleanup must join.
        if self.handle.is_some() {
            let _ = self.join();
        }
    }
}

/// Keep the service's resources (including its exclusive endpoint) until
/// both the runtime and its checkpoint threads have stopped, also on unwind.
pub struct CheckpointRuntime<T> {
    runtime: Option<Runtime>,
    resources: T,
}

impl<T> CheckpointRuntime<T> {
    pub fn parts(&mut self) -> (&Runtime, &mut T) {
        (self.runtime.as_ref().unwrap(), &mut self.resources)
    }

    pub fn shutdown(mut self) -> WriteResult {
        self.drain()
    }

    fn drain(&mut self) -> WriteResult {
        let Some(runtime) = self.runtime.take() else {
            return Ok(());
        };
        let handle = runtime.handle().clone();
        // Started drains (including an authorized rename) finish first.
        // Cancelled jobs never took the writer out of its slot.
        drop(runtime);
        let writers = SERVICE_WRITERS
            .lock()
            .unwrap()
            .remove(&handle.id())
            .unwrap();
        let mut result = Ok(());
        for slot in writers {
            let task = slot.lock().unwrap().take();
            if let Some(mut task) = task {
                result = result.and(task.join().map(drop));
            }
        }
        result
    }
}

impl<T> Drop for CheckpointRuntime<T> {
    fn drop(&mut self) {
        let _ = self.drain();
    }
}

fn stopped() -> CommandError {
    rerr("risk_persist_failed", "Risk checkpoint writer stopped")
}

fn persist_failed(error: impl fmt::Display) -> CommandError {
    rerr("risk_persist_failed", format!("{error:#}"))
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
        let task = Arc::new(Mutex::new(Some(WriterTask {
            tx: tx.clone(),
            handle: Some(task),
        })));
        if let Ok(runtime) = Handle::try_current()
            && let Some(writers) = SERVICE_WRITERS.lock().unwrap().get_mut(&runtime.id())
        {
            writers.push(Arc::clone(&task));
        }
        Ok(Self {
            tx,
            task,
            abnormal_exit: AtomicBool::new(false),
        })
    }
}

impl Drop for RiskWriter {
    fn drop(&mut self) {
        // The service retains its slot even if this is the last gate. Only
        // standalone asynchronous callers need to offload their own cleanup.
        if let Some(slot) = Arc::get_mut(&mut self.task)
            && let Some(task) = slot.get_mut().unwrap_or_else(|e| e.into_inner()).take()
            && let Ok(runtime) = Handle::try_current()
        {
            runtime.spawn_blocking(move || drop(task));
        }
    }
}

// Stage the clean copy of the already validated, durable final snapshot on
// the same filesystem. Only staging errors are confined to the temp file.
struct CleanCheckpoint {
    file: tempfile::NamedTempFile,
    path: PathBuf,
}

impl CleanCheckpoint {
    fn parent(path: &Path) -> &Path {
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
    }

    fn stage(path: PathBuf, mut state: RiskCheckpoint) -> WriteResult<Self> {
        state.clean_shutdown = true;
        let parent = Self::parent(&path);
        // Don't change the permissions of an existing working directory.
        if !parent.try_exists().map_err(persist_failed)? {
            velo_command::data_dir::ensure_private_dir(parent).map_err(persist_failed)?;
        }
        let mut file = tempfile::NamedTempFile::new_in(parent).map_err(persist_failed)?;
        serde_json::to_writer_pretty(&mut file, &state).map_err(persist_failed)?;
        file.as_file().sync_all().map_err(persist_failed)?;
        Ok(Self { file, path })
    }

    fn publish(self) -> WriteResult {
        self.publish_with(|_parent| {
            #[cfg(unix)]
            std::fs::File::open(_parent)?.sync_all()?;
            Ok(())
        })
    }

    fn publish_with(self, sync_parent: impl FnOnce(&Path) -> std::io::Result<()>) -> WriteResult {
        self.file.persist(&self.path).map_err(persist_failed)?;
        // The clean file is already visible. A failed directory sync leaves
        // crash durability uncertain and cannot undo the atomic replacement.
        let parent = Self::parent(&self.path);
        sync_parent(parent).map_err(|error| {
            persist_failed(format!(
                "Clean checkpoint {} replaced but failed to sync directory {}: {error}",
                self.path.display(),
                parent.display()
            ))
        })
    }
}

impl VeloRiskGuard {
    /// Call before constructing any live gates. Keep the owner outside the
    /// LocalSet and shut it down before releasing the service's IPC endpoint.
    pub fn own_checkpoint_writers<T>(runtime: Runtime, resources: T) -> CheckpointRuntime<T> {
        SERVICE_WRITERS
            .lock()
            .unwrap()
            .insert(runtime.handle().id(), Vec::new());
        CheckpointRuntime {
            runtime: Some(runtime),
            resources,
        }
    }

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
        let mut task = writer.task.lock().unwrap().take().ok_or_else(stopped)?;
        let state = task.join()?;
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

    /// A detached blocking worker may drain and stage, never publish. The
    /// owner alone commits the staged file in its final, non-yielding poll.
    pub async fn finish_live_session(&self, normal_exit: bool, budget: Duration) -> WriteResult {
        let Some(writer) = &self.writer else {
            return Ok(());
        };
        let deadline = self
            .live_drain_deadline()
            .min(tokio::time::Instant::now() + budget);
        let gate = self.clone();
        let drain = tokio::task::spawn_blocking(move || {
            let staged = gate.drain_writer(normal_exit)?;
            #[cfg(debug_assertions)]
            if staged.is_some() {
                gate.persistence_point("clean-ready");
            }
            Ok::<_, CommandError>(staged)
        });
        // timeout_at can still return a completed task on a late first poll.
        let staged = match tokio::time::timeout_at(deadline, drain).await {
            Ok(result) if tokio::time::Instant::now() < deadline => {
                result.map_err(persist_failed)??
            }
            _ => {
                self.mark_abnormal_exit();
                return Err(persist_failed("Timed out flushing risk checkpoint"));
            }
        };
        if let Some(checkpoint) = staged
            && !writer.abnormal_exit.load(Ordering::Acquire)
        {
            #[cfg(debug_assertions)]
            self.persistence_point("clean-persist");
            checkpoint.publish()?;
            #[cfg(debug_assertions)]
            self.persistence_point("clean-replaced");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{runtime::Builder, task::LocalSet};
    use velo_command::{
        ipc::{Endpoint, LocalListener},
        protocol::Environment,
    };

    #[test]
    fn clean_checkpoint_normalizes_empty_and_missing_parents() {
        for path in ["risk.state.json", ""] {
            assert_eq!(CleanCheckpoint::parent(Path::new(path)), Path::new("."));
        }
        let (dir, store, gate) = session();
        gate.drain_writer(false).unwrap();
        let state = store.load_checkpoint().unwrap().unwrap();
        let nested = RiskConfigStore::new(dir.path().join("new/risk.json"));
        let staged = CleanCheckpoint::stage(nested.checkpoint_path(), state).unwrap();
        assert!(nested.load_checkpoint().unwrap().is_none());
        staged.publish().unwrap();
        assert!(nested.load_checkpoint().unwrap().unwrap().clean_shutdown);
    }

    #[test]
    fn clean_checkpoint_only_replaces_dirty_file_at_publish() {
        let (_dir, store, gate) = session();
        gate.drain_writer(false).unwrap();
        let state = store.load_checkpoint().unwrap().unwrap();
        let staged = CleanCheckpoint::stage(store.checkpoint_path(), state).unwrap();
        assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
        staged.publish().unwrap();
        let published = store.load_checkpoint().unwrap().unwrap();
        assert!(published.clean_shutdown);
        assert_eq!(published.watermarks.unwrap().peak_equity, 123.into());
    }

    #[test]
    fn failed_replace_does_not_attempt_directory_sync() {
        let (dir, store, gate) = session();
        gate.drain_writer(false).unwrap();
        let state = store.load_checkpoint().unwrap().unwrap();
        let path = dir.path().join("destination");
        let staged = CleanCheckpoint::stage(path.clone(), state).unwrap();
        std::fs::create_dir(path).unwrap();
        let error = staged
            .publish_with(|_| panic!("directory sync must follow a successful replacement"))
            .unwrap_err();
        assert_eq!(error.code, "risk_persist_failed");
        assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
    }

    #[test]
    fn directory_sync_failure_reports_already_visible_clean_checkpoint() {
        let (dir, store, gate) = session();
        let staged = gate.drain_writer(true).unwrap().unwrap();
        assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
        let error = staged
            .publish_with(|parent| {
                assert_eq!(parent, dir.path());
                assert!(store.load_checkpoint().unwrap().unwrap().clean_shutdown);
                Err(std::io::Error::other("injected directory sync failure"))
            })
            .unwrap_err();
        assert_eq!(error.code, "risk_persist_failed");
        assert!(error.message.contains("replaced"));
        assert!(error.message.contains("injected directory sync failure"));
        assert!(store.load_checkpoint().unwrap().unwrap().clean_shutdown);
        assert!(gate.flush_risk_state().is_err());
    }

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

    // Hold the only blocking worker until runtime shutdown actually starts.
    // A pending async task owns the sender and is cancelled by Runtime::drop.
    fn occupy_pool_until_shutdown(rt: &Runtime) {
        let (shutdown, wait) = mpsc::channel::<()>();
        rt.spawn(async move {
            let _shutdown = shutdown;
            std::future::pending::<()>().await;
        });
        let (started, ready) = mpsc::channel();
        rt.spawn_blocking(move || {
            started.send(()).unwrap();
            assert_eq!(
                wait.recv_timeout(BUDGET),
                Err(mpsc::RecvTimeoutError::Disconnected)
            );
        });
        ready.recv_timeout(BUDGET).unwrap();
    }

    #[test]
    fn timed_out_or_cancelled_drain_finishes_dirty_after_the_waiter_has_returned() {
        for cancel in [false, true] {
            let runtime = Builder::new_current_thread()
                .enable_time()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            let mut service = VeloRiskGuard::own_checkpoint_writers(runtime, ());
            let (rt, _) = service.parts();
            let (_dir, store, gate) = rt.block_on(rt.spawn_blocking(session)).unwrap();
            occupy_pool_until_shutdown(rt);
            rt.block_on(async {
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
            });
            assert!(!gate.inner.lock().unwrap().shutting_down);
            service.shutdown().unwrap();
            assert!(gate.inner.lock().unwrap().shutting_down);
            assert!(!store.load_checkpoint().unwrap().unwrap().clean_shutdown);
            assert!(VeloRiskGuard::with_store(store, None).unwrap().is_paused());
        }
    }

    #[derive(Debug)]
    struct SlowClose {
        entered: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl OpeningGate for SlowClose {
        fn open(&self) {}
        fn close(&self) {
            self.entered.send(()).unwrap();
            self.release.lock().unwrap().recv_timeout(BUDGET).unwrap();
        }
    }

    #[test]
    fn slow_checkpoint_keeps_local_set_responsive_and_service_audit_alive() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let audit = AuditLog::open(&path).unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
        let rt = Builder::new_current_thread().enable_time().build().unwrap();
        let mut service = VeloRiskGuard::own_checkpoint_writers(rt, audit);
        let (rt, service_audit) = service.parts();
        LocalSet::new().block_on(rt, async {
            let audit = Arc::new(service_audit.clone());
            let gate =
                tokio::task::spawn_blocking(move || VeloRiskGuard::with_store(store, Some(audit)))
                    .await
                    .unwrap()
                    .unwrap();
            gate.on_equity_update(123.into());
            let (entered, closing) = mpsc::channel();
            let (resume, release) = mpsc::channel();
            gate.register_opening_gate(Arc::new(SlowClose {
                entered,
                release: Mutex::new(release),
            }));
            let tick = tokio::task::spawn_local(async move {
                tokio::task::spawn_blocking(move || closing.recv_timeout(BUDGET).unwrap())
                    .await
                    .unwrap();
                resume.send(()).unwrap();
            });
            gate.finish_live_session(true, BUDGET).await.unwrap();
            tick.await.unwrap();
            drop(gate);
            // All other owners, including the checkpoint writer, are gone.
            assert!(
                service_audit.try_record(AuditRecord::now(AuditEvent::RiskBreach {
                    rule: "after_gate_drop".into(),
                    detail: "audit owner still alive".into(),
                    strategy_id: None,
                }))
            );
        });
        service.shutdown().unwrap();
        assert!(
            std::fs::read_to_string(path)
                .unwrap()
                .contains("after_gate_drop")
        );
    }

    #[test]
    fn endpoint_waits_for_old_writer_even_when_queued_drain_never_starts() {
        let endpoint =
            Endpoint::with_namespace(Environment::Paper, &format!("drain-{}", std::process::id()))
                .unwrap();
        let rt = Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let listener = {
            let _entered = rt.enter();
            LocalListener::bind(&endpoint).unwrap()
        };
        let mut service = VeloRiskGuard::own_checkpoint_writers(rt, listener);
        let (rt, _) = service.parts();
        // The real async builder also creates the gate on a blocking worker.
        let (_dir, store, gate) = rt.block_on(rt.spawn_blocking(session)).unwrap();
        let (entered, closing) = mpsc::channel();
        let (resume, release) = mpsc::channel();
        gate.register_opening_gate(Arc::new(SlowClose {
            entered,
            release: Mutex::new(release),
        }));
        occupy_pool_until_shutdown(rt);

        // Pin an old Dirty request behind the snapshot lock. Cancel the
        // queued drain before its first instruction, including its last gate.
        let inner = gate.inner.clone();
        let mut state = inner.lock().unwrap();
        gate.checkpoint_changed(&mut state);
        let queued = rt.spawn_blocking(move || gate.drain_writer(false));
        queued.abort();
        let draining = thread::spawn(move || service.shutdown());
        let probe = Builder::new_current_thread().enable_all().build().unwrap();
        assert!(probe.block_on(queued).err().unwrap().is_cancelled());
        drop(state);
        closing.recv_timeout(BUDGET).unwrap();
        let _entered = probe.enter();
        assert!(LocalListener::bind(&endpoint).is_err());
        assert!(!draining.is_finished());
        resume.send(()).unwrap();
        draining.join().unwrap().unwrap();

        let _rebound = LocalListener::bind(&endpoint).unwrap();
        let restarted = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        assert!(restarted.is_paused());
        restarted.on_equity_update(456.into());
        restarted.flush_risk_state().unwrap();
        let checkpoint = store.load_checkpoint().unwrap().unwrap();
        assert!(checkpoint.clean_shutdown);
        assert_eq!(checkpoint.watermarks.unwrap().peak_equity, 456.into());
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
