use std::{
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use nautilus_live::node::{LiveNodeHandle, NodeRunMode, NodeState};
use nautilus_model::{
    identifiers::{InstrumentId, StrategyId},
    instruments::Instrument,
};
use tokio::{
    sync::watch,
    time::{Instant, timeout},
};

use crate::manual_desk::MANUAL_DESK_STRATEGY_ID;

use super::{LiveNodeContext, LiveNodeHost, compute_effective_reconcile_grace};

pub(super) struct WatcherGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl WatcherGuard {
    pub(super) fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    pub(super) async fn finish(&mut self, cancel: &watch::Sender<bool>) {
        let _ = cancel.send(true);
        // Keep `self.handle` in place while awaiting so dropping the guard on cancellation
        // still aborts an in-flight watcher task.
        if let Some(handle) = self.handle.as_mut() {
            let _ = handle.await;
            self.handle = None;
        }
    }
}

impl Drop for WatcherGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn wait_watcher_cancel(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn spawn_ready_watcher(
    ready_ctx: LiveNodeContext,
    mut cancel_rx: watch::Receiver<bool>,
    initial_ready_tx: Option<watch::Sender<bool>>,
) -> WatcherGuard {
    WatcherGuard::new(tokio::task::spawn_local(async move {
        let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
        let mut claimed: std::collections::HashSet<InstrumentId> = std::collections::HashSet::new();
        loop {
            tokio::select! {
                () = wait_watcher_cancel(&mut cancel_rx) => break,
                () = tokio::time::sleep(Duration::from_millis(1)) => {
                    let new_ids: Vec<InstrumentId> = {
                        let cache = ready_ctx.cache.borrow();
                        cache
                            .instruments(&ready_ctx.primary_venue, None)
                            .into_iter()
                            .map(Instrument::id)
                            .filter(|id| !claimed.contains(id))
                            .collect()
                    };
                    if !new_ids.is_empty() {
                        let mut cache = ready_ctx.cache.borrow_mut();
                        for id in new_ids {
                            if cache.external_order_claim(&id).is_none() {
                                let _ = cache.register_external_order_claims(manual_sid, &[id]);
                            }
                            claimed.insert(id);
                        }
                    }

                    let state = ready_ctx.node_handle.state();
                    if state == NodeState::Running {
                        let instrument_ids: Vec<InstrumentId> = {
                            let cache = ready_ctx.cache.borrow();
                            cache
                                .instruments(&ready_ctx.primary_venue, None)
                                .into_iter()
                                .map(Instrument::id)
                                .collect()
                        };
                        // Arm the fail-closed account reconciliation latch synchronously BEFORE
                        // any reconciliation `.await` or readiness signal so opening orders are
                        // strictly blocked (via `RiskAdmissionGate`, `opening_gate`, and
                        // `RiskEngine::TradingState::Reducing`) while `reduce_only` and `cancel`
                        // remain available as soon as `recovery_gate` opens.
                        if ready_ctx.live_execution_enabled {
                            ready_ctx.freeze_startup_reconciliation_capture();
                            let needs_blocking_reconcile = ready_ctx
                                .risk_gate
                                .settings()
                                .max_market_exposure
                                .is_some()
                                || ready_ctx.risk_gate.restored_reconcile_required();
                            if needs_blocking_reconcile {
                                ready_ctx.risk_gate.set_twap_reconcile_required(true);
                                *ready_ctx.last_reconcile_error.borrow_mut() =
                                    Some("Initial account reconciliation in progress".to_owned());
                            }
                        }
                        ready_ctx
                            .risk_gate
                            .sync_to_risk_engine(&ready_ctx.risk_engine, &instrument_ids);

                        // Clean up startup-reloaded `order_intents` rows whose authoritative
                        // terminal status AND fills were applied during startup reconciliation,
                        // awaiting per-row FIFO SQLite commits BEFORE opening `recovery_gate` or
                        // publishing readiness. Any write error fails closed (keeping
                        // `opening_gate` closed and `RecoveryState::WaitingForReconciliation`).
                        if ready_ctx.live_execution_enabled {
                            let cleanup_cancelled = tokio::select! {
                                biased;
                                () = wait_watcher_cancel(&mut cancel_rx) => true,
                                _ = ready_ctx.cleanup_startup_terminal_order_intents() => false,
                            };
                            if cleanup_cancelled {
                                break;
                            }
                        }

                        // Drive initial account reconciliation with a bounded inline grace window
                        // strictly bounded inside `connect`'s remaining `startup_deadline`. Fast
                        // snapshots return `Ready` immediately; slow snapshots (or near-deadline
                        // baseline startups where `effective_grace == 0`) immediately park the
                        // reconciliation future in the background and publish degraded
                        // `WaitingForReconciliation` readiness so `connect` never rolls back.
                        let mut pending_reconcile = if ready_ctx.live_execution_enabled {
                            let grace = compute_effective_reconcile_grace(
                                ready_ctx.initial_reconcile_grace,
                                ready_ctx.startup_deadline,
                                Instant::now(),
                            );
                            let mut reconcile_fut = Box::pin(ready_ctx.reconcile_account_recovery());
                            if grace.is_zero() {
                                Some(reconcile_fut)
                            } else {
                                enum GraceOutcome {
                                    Cancelled,
                                    Completed,
                                    TimedOut,
                                }
                                let outcome = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => GraceOutcome::Cancelled,
                                    _ = &mut reconcile_fut => GraceOutcome::Completed,
                                    () = tokio::time::sleep(grace) => GraceOutcome::TimedOut,
                                };
                                match outcome {
                                    GraceOutcome::Cancelled => break,
                                    GraceOutcome::Completed => None,
                                    GraceOutcome::TimedOut => Some(reconcile_fut),
                                }
                            }
                        } else {
                            None
                        };
                        // Baseline connection and ordinary Nautilus startup reconciliation are
                        // complete (and startup watcher was not cancelled): open the shared
                        // venue `recovery_gate` so `reduce_only` standard orders and
                        // `reduce_only` native TWAPs can reach venue dispatch even while a
                        // startup/restore reconcile latch keeps opening exposure blocked via
                        // `RiskAdmissionGate` + `opening_gate` +
                        // `RiskEngine::TradingState::Reducing`.
                        if let Some(gate) = &ready_ctx.recovery_gate {
                            gate.open(gate.state().generation);
                        }
                        if let Some(tx) = &initial_ready_tx {
                            let _ = tx.send(true);
                        }
                        // Resume any crash-interrupted emergency nuke task (or preserve a
                        // HaltedForManualReview latch) once startup reconciliation has
                        // populated Cache and `recovery_gate` allows reduce-only actions.
                        // Signaling `initial_ready_tx` immediately beforehand ensures `connect`
                        // does not spuriously time out on a slow venue recovery sweep while
                        // `recover_nuke_task_on_startup()` still synchronously loads SQLite and
                        // enters `InProgressGuard` on this same tick before any venue `.await`.
                        if ready_ctx.live_execution_enabled {
                            let nuke_cancelled = tokio::select! {
                                biased;
                                () = wait_watcher_cancel(&mut cancel_rx) => true,
                                _ = ready_ctx.recover_nuke_task_on_startup() => false,
                            };
                            if nuke_cancelled {
                                break;
                            }
                            if !ready_ctx.defer_smart_order_recovery {
                                let algo_cancelled = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => true,
                                    _ = ready_ctx.recover_smart_orders_on_startup() => false,
                                };
                                if algo_cancelled {
                                    break;
                                }
                            }
                        }
                        if let Some(reconcile_fut) = pending_reconcile.take() {
                            let pending_cancelled = tokio::select! {
                                biased;
                                () = wait_watcher_cancel(&mut cancel_rx) => true,
                                _ = reconcile_fut => false,
                            };
                            if pending_cancelled {
                                break;
                            }
                        }
                        if ready_ctx.live_execution_enabled {
                            // If startup or restore reconciliation failed initially (e.g.,
                            // transient `twapHistory` or clearinghouse outage), stay alive with
                            // bounded backoff so the account self-recovers once the venue
                            // responds — clearing the fail-closed block and transitioning
                            // `RecoveryStatus` to `Ready` without requiring a daemon restart.
                            let mut retry_backoff = Duration::from_millis(200);
                            while ready_ctx.risk_gate.account_reconcile_blocking() {
                                if matches!(
                                    ready_ctx.node_handle.state(),
                                    NodeState::ShuttingDown | NodeState::Stopped
                                ) {
                                    break;
                                }
                                let sleep_cancelled = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => true,
                                    () = tokio::time::sleep(retry_backoff) => false,
                                };
                                if sleep_cancelled
                                    || matches!(
                                        ready_ctx.node_handle.state(),
                                        NodeState::ShuttingDown | NodeState::Stopped
                                    )
                                {
                                    break;
                                }
                                let attempt = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => None,
                                    res = ready_ctx.reconcile_account_recovery_if_needed() => Some(res),
                                };
                                match attempt {
                                    None | Some(Ok(())) => break,
                                    Some(Err(_)) => {
                                        retry_backoff =
                                            (retry_backoff * 2).min(Duration::from_secs(2));
                                    }
                                }
                            }
                        }
                        break;
                    }
                    if matches!(state, NodeState::ShuttingDown | NodeState::Stopped) {
                        break;
                    }
                }
            }
        }
        ready_ctx.detach_startup_reconciliation_capture();
    }))
}

/// A running [`LiveNodeHost`] spawned onto the current `LocalSet` that can be cleanly stopped
/// and disposed in place so thread-local `MessageBus`, actor registries, and `VeloIntentDatabase`
/// + `DbFileLock` are 100% released before building a replacement [`LiveNodeHost`].
pub struct HostedLiveNode {
    stop_handle: LiveNodeHandle,
    cancel_watcher: watch::Sender<bool>,
    abort_startup: watch::Sender<bool>,
    initial_ready_rx: watch::Receiver<bool>,
    stopping: Arc<AtomicBool>,
    unexpected_exit_armed: Arc<AtomicBool>,
    nuke_state: Rc<crate::nuke_manager::NukeManagerState>,
    node_task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}

impl HostedLiveNode {
    /// Arms unexpected-exit notifications for this hosted `LiveNode`.
    ///
    /// Call ONLY after [`Self::wait_until_ready`] succeeds and the host is installed as active so
    /// early startup exits during `connect` / `disconnect` / rollback are handled by the caller
    /// rather than terminating the `velod` IPC loop.
    pub fn arm_unexpected_exit(&self) {
        self.unexpected_exit_armed.store(true, Ordering::Release);
    }

    /// Waits until `LiveNode` reaches `NodeState::Running` and the startup watcher completes
    /// risk-engine sync, initial account reconciliation, and `recovery_gate` opening.
    ///
    /// # Errors
    ///
    /// Returns an error if `LiveNode` exits early or does not become ready within `max_wait`.
    pub async fn wait_until_ready(
        &mut self,
        ctx: &LiveNodeContext,
        max_wait: Duration,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + max_wait;
        loop {
            if let Some(task) = self.node_task.as_ref()
                && task.is_finished()
            {
                let task = self.node_task.take().expect("node task present");
                return match task.await {
                    Ok(Ok(())) => anyhow::bail!("LiveNode stopped before reaching Running state"),
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            match ctx.node_handle.state() {
                NodeState::Running => break,
                NodeState::ShuttingDown | NodeState::Stopped => {
                    if let Some(task) = self.node_task.take() {
                        return match task.await {
                            Ok(Ok(())) => {
                                anyhow::bail!("LiveNode stopped before reaching Running state")
                            }
                            Ok(Err(err)) => Err(err),
                            Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                        };
                    }
                    anyhow::bail!("LiveNode stopped before reaching Running state");
                }
                _ => {
                    if Instant::now() >= deadline {
                        anyhow::bail!("Timed out waiting for LiveNode startup");
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }

        while !*self.initial_ready_rx.borrow() {
            if let Some(task) = self.node_task.as_ref()
                && task.is_finished()
            {
                let task = self.node_task.take().expect("node task present");
                return match task.await {
                    Ok(Ok(())) => {
                        anyhow::bail!("LiveNode stopped during startup reconciliation")
                    }
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                anyhow::bail!("Timed out waiting for LiveNode startup reconciliation");
            }
            match timeout(remaining, self.initial_ready_rx.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => break,
                Err(_) => anyhow::bail!("Timed out waiting for LiveNode startup reconciliation"),
            }
        }
        if let Some(task) = self.node_task.as_ref()
            && task.is_finished()
        {
            let task = self.node_task.take().expect("node task present");
            return match task.await {
                Ok(Ok(())) => anyhow::bail!("LiveNode stopped during startup reconciliation"),
                Ok(Err(err)) => Err(err),
                Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
            };
        }
        if !*self.initial_ready_rx.borrow() {
            if let Some(task) = self.node_task.take() {
                return match task.await {
                    Ok(Ok(())) => {
                        anyhow::bail!("LiveNode stopped before completing startup reconciliation")
                    }
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            anyhow::bail!("LiveNode stopped before completing startup reconciliation");
        }
        if matches!(
            ctx.node_handle.state(),
            NodeState::ShuttingDown | NodeState::Stopped
        ) {
            if let Some(task) = self.node_task.take() {
                return match task.await {
                    Ok(Ok(())) => anyhow::bail!("LiveNode stopped before startup completed"),
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            anyhow::bail!("LiveNode stopped before startup completed");
        }
        Ok(())
    }

    /// Signals `LiveNode` to stop, awaits its task to finish, and ensures `LiveNodeHost::drop`
    /// (`LiveNode::dispose()`) has completed before returning.
    ///
    /// If `LiveNode` has not yet reached `NodeState::Running` (e.g. startup timeout or daemon
    /// shutdown while `connect_clients()` is still connecting), cancels the startup future
    /// immediately so `LiveNodeHost::drop` (`LiveNode::dispose()`) runs without waiting for
    /// `timeout_connection`.
    ///
    /// # Errors
    ///
    /// Propagates any error returned by `LiveNode::run_with_mode`.
    pub async fn stop_and_dispose(mut self) -> anyhow::Result<()> {
        self.stopping.store(true, Ordering::Release);
        self.nuke_state.abort_background_task();
        let _ = self.cancel_watcher.send(true);
        let state = self.stop_handle.state();
        self.stop_handle.stop();
        if matches!(state, NodeState::Idle | NodeState::Starting) {
            let _ = self.abort_startup.send(true);
        }
        if let Some(task) = self.node_task.take() {
            match task.await {
                Ok(res) => res,
                Err(join_err) => Err(anyhow::anyhow!("LiveNode task failed: {join_err}")),
            }
        } else {
            Ok(())
        }
    }
}

impl Drop for HostedLiveNode {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.nuke_state.abort_background_task();
        let _ = self.cancel_watcher.send(true);
        let _ = self.abort_startup.send(true);
        self.stop_handle.stop();
        if let Some(task) = self.node_task.take() {
            task.abort();
        }
    }
}

impl Drop for LiveNodeHost {
    fn drop(&mut self) {
        self.ctx.nuke_state.abort_background_task();
        // Nautilus `LiveNode` does not dispose itself on `Drop`. Without explicit disposal,
        // thread-local `MessageBus` handlers and actor/component registries retain
        // `Rc<RefCell<Cache>>` (and any attached `VeloIntentDatabase` with its background
        // writer/checkpointer threads) until process exit. On Windows, `ExitProcess` terminates
        // background threads before running main-thread TLS destructors, which causes
        // `IntentDbInner::drop` -> `JoinHandle::join()` to panic in `std/src/thread/lifecycle.rs`
        // ("threads should not terminate unexpectedly") and abort with `0xC0000409`.
        self.node.dispose();
    }
}

impl LiveNodeHost {
    /// Spawns this [`LiveNodeHost`] onto the current `LocalSet`, returning a [`LiveNodeContext`]
    /// and a [`HostedLiveNode`] handle that owns `self` until [`HostedLiveNode::stop_and_dispose`]
    /// is awaited.
    ///
    /// If `unexpected_exit` is provided and `LiveNode` terminates on its own before
    /// `stop_and_dispose` is called, the termination result is sent to `unexpected_exit`.
    #[must_use]
    pub fn spawn_hosted(
        mut self,
        unexpected_exit: Option<tokio::sync::mpsc::UnboundedSender<anyhow::Result<()>>>,
    ) -> (LiveNodeContext, HostedLiveNode) {
        self.ctx.prepare_startup_intent_cleanup();
        let ctx = self.ctx.clone();
        let ready_ctx = self.ctx.clone();
        let nuke_state = Rc::clone(&self.ctx.nuke_state);
        let stop_handle = self.ctx.node_handle.clone();
        let (cancel_watcher, cancel_rx) = watch::channel(false);
        let cancel_watcher_inner = cancel_watcher.clone();
        let (abort_startup, mut abort_startup_rx) = watch::channel(false);
        let (initial_ready_tx, initial_ready_rx) = watch::channel(false);
        let stopping = Arc::new(AtomicBool::new(false));
        let stopping_inner = Arc::clone(&stopping);
        let unexpected_exit_armed = Arc::new(AtomicBool::new(false));
        let unexpected_exit_armed_inner = Arc::clone(&unexpected_exit_armed);

        let node_task = tokio::task::spawn_local(async move {
            let mut watcher = spawn_ready_watcher(ready_ctx, cancel_rx, Some(initial_ready_tx));
            let node_result = {
                let mut node_fut = Box::pin(self.node.run_with_mode(NodeRunMode::Hosted));
                tokio::select! {
                    biased;
                    () = wait_watcher_cancel(&mut abort_startup_rx) => Ok(()),
                    res = &mut node_fut => res,
                }
            };
            watcher.finish(&cancel_watcher_inner).await;
            self.ctx.nuke_state.abort_background_task();
            tokio::task::yield_now().await;
            // Explicitly drop `self` here so `LiveNode::dispose()` completes before `node_task`
            // finishes and releases thread-local `MessageBus`, `Cache`, and `VeloIntentDatabase`.
            drop(self);
            if unexpected_exit_armed_inner.load(Ordering::Acquire)
                && !stopping_inner.load(Ordering::Acquire)
                && let Some(tx) = unexpected_exit
            {
                let notify_res = match &node_result {
                    Ok(()) => Ok(()),
                    Err(err) => Err(anyhow::anyhow!("{err:#}")),
                };
                let _ = tx.send(notify_res);
            }
            node_result
        });

        (
            ctx,
            HostedLiveNode {
                stop_handle,
                cancel_watcher,
                abort_startup,
                initial_ready_rx,
                stopping,
                unexpected_exit_armed,
                nuke_state,
                node_task: Some(node_task),
            },
        )
    }

    /// Runs `LiveNode` in `NodeRunMode::Hosted` on the current `LocalSet` alongside an
    /// arbitrary host task (e.g. IPC server + graceful shutdown coordinator).
    ///
    /// Automatically synchronizes persisted `paused` + `max_order_notional` into `RiskEngine`
    /// and opens the venue `recovery_gate` as soon as `LiveNode` transitions to `NodeState::Running`
    /// (after two-phase connect and `perform_startup_reconciliation()` complete).
    pub async fn run_hosted<F, Fut>(mut self, host_task: F) -> anyhow::Result<()>
    where
        F: FnOnce(LiveNodeContext) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<()>>,
    {
        self.ctx.prepare_startup_intent_cleanup();
        let ctx = self.ctx.clone();
        let ready_ctx = self.ctx.clone();
        let stop_handle = self.ctx.node_handle.clone();

        let (cancel_watcher, cancel_rx) = watch::channel(false);
        let mut watcher = spawn_ready_watcher(ready_ctx, cancel_rx, None);

        let mut node_fut = Box::pin(self.node.run_with_mode(NodeRunMode::Hosted));
        let mut host_fut = Box::pin(host_task(ctx));

        let host_result = tokio::select! {
            node_res = &mut node_fut => {
                watcher.finish(&cancel_watcher).await;
                self.ctx.nuke_state.abort_background_task();
                tokio::task::yield_now().await;
                drop(host_fut);
                drop(node_fut);
                return node_res;
            }
            host_res = &mut host_fut => host_res,
        };

        watcher.finish(&cancel_watcher).await;
        self.ctx.nuke_state.abort_background_task();
        tokio::task::yield_now().await;
        stop_handle.stop();
        let node_result = node_fut.await;
        drop(host_fut);

        host_result?;
        node_result
    }
}
