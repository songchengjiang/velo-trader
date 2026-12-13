use std::{
    io,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use nautilus_model::identifiers::StrategyId;
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, timeout_at},
};
use velo_command::{
    protocol::{CommandError, StrategyCommandExecution},
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine_core::backtest_strategy_core::bounded_message;
use velod::{
    backtest_host::{MountedBacktestStrategy, MountedHandler},
    bridge::{BacktestStepHandler, BridgeSubscriptions, BridgeTelemetry},
};

use crate::replay_manager::ReplayJobManager;

use super::{
    registry::{
        CancelOnDrop, Control, ControlAction, ManagedRun, NotifyOnDrop, PendingReplayStart,
        ReplayHostControl, SharedReply, StartupCancel, error, is_active, send_shared_reply,
    },
    supervisor::VeloStrategySupervisor,
};

impl VeloStrategySupervisor {
    #[cfg_attr(not(test), allow(dead_code))]
    #[expect(clippy::too_many_arguments)]
    pub(super) async fn start_replay_run<F>(
        &self,
        jobs: &Arc<ReplayJobManager>,
        started: u128,
        initial: StrategyStatus,
        candle_interval: Option<&str>,
        resolved_workdir: Option<PathBuf>,
        strategy_id: StrategyId,
        spawn_fn: F,
    ) -> Result<StrategyStatus, CommandError>
    where
        F: FnOnce(
                watch::Sender<StrategyStatus>,
                Arc<AtomicBool>,
                Arc<StartupCancel>,
            )
                -> io::Result<(Box<dyn BacktestStepHandler + Send>, BridgeSubscriptions)>
            + Send
            + 'static,
    {
        let epoch_gate = Arc::new(AtomicU64::new(initial.run_epoch.max(1)));
        self.start_replay_run_with_controls(
            jobs,
            started,
            initial,
            candle_interval,
            resolved_workdir,
            strategy_id,
            epoch_gate,
            None,
            None,
            spawn_fn,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn start_replay_run_with_controls<F>(
        &self,
        jobs: &Arc<ReplayJobManager>,
        started: u128,
        initial: StrategyStatus,
        candle_interval: Option<&str>,
        resolved_workdir: Option<PathBuf>,
        strategy_id: StrategyId,
        epoch_gate: Arc<AtomicU64>,
        replay_ctrl_tx: Option<mpsc::UnboundedSender<ReplayHostControl>>,
        deadline: Option<Instant>,
        spawn_fn: F,
    ) -> Result<StrategyStatus, CommandError>
    where
        F: FnOnce(
                watch::Sender<StrategyStatus>,
                Arc<AtomicBool>,
                Arc<StartupCancel>,
            )
                -> io::Result<(Box<dyn BacktestStepHandler + Send>, BridgeSubscriptions)>
            + Send
            + 'static,
    {
        let (status_tx, status_rx) = watch::channel(initial);
        let paused = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(StartupCancel::default());
        let (done_tx, done_rx) = oneshot::channel();

        {
            let mut runs = match deadline {
                Some(dl) => timeout_at(dl, self.runs.lock()).await.map_err(|_| {
                    error(
                        "handover_timeout",
                        "Timed out waiting for strategy registry lock before starting replay target",
                    )
                })?,
                None => self.runs.lock().await,
            };
            if runs.closing {
                return Err(error(
                    "strategy_control_unavailable",
                    "The service is shutting down",
                ));
            }
            runs.pending_replay_starts.insert(
                started,
                PendingReplayStart {
                    cancel: Arc::clone(&cancel),
                    done: done_rx,
                },
            );
        }

        let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancel));
        let (spawn_tx, spawn_rx) = oneshot::channel();
        let status_tx_clone = status_tx.clone();
        let paused_clone = Arc::clone(&paused);
        let cancel_clone = Arc::clone(&cancel);
        let spawn_thread = std::thread::Builder::new()
            .name("velo-strat-spawn".into())
            .spawn(move || {
                let _done_guard = NotifyOnDrop(Some(done_tx));
                let res = spawn_fn(status_tx_clone, paused_clone, cancel_clone);
                let _ = spawn_tx.send(res);
            });
        if let Err(err) = spawn_thread {
            cancel_guard.disarm();
            self.runs
                .lock()
                .await
                .pending_replay_starts
                .remove(&started);
            return Err(error("strategy_start_failed", err.to_string()));
        }

        let spawn_result = match deadline {
            Some(dl) => match timeout_at(dl, spawn_rx).await {
                Ok(res) => res,
                Err(_) => {
                    cancel.cancel();
                    cancel_guard.disarm();
                    let runs_cleanup = Rc::clone(&self.runs);
                    tokio::task::spawn_local(async move {
                        runs_cleanup
                            .lock()
                            .await
                            .pending_replay_starts
                            .remove(&started);
                    });
                    return Err(error(
                        "handover_timeout",
                        "Timed out starting replay target strategy",
                    ));
                }
            },
            None => spawn_rx.await,
        };
        cancel_guard.disarm();

        // Hold `runs` lock across the closing check, mounting into `jobs`, and inserting into
        // `runs.entries` so `shutdown()` can never race past a returning replay startup.
        let mut runs = match deadline {
            Some(dl) => match timeout_at(dl, self.runs.lock()).await {
                Ok(guard) => guard,
                Err(_) => {
                    drop(spawn_result);
                    let runs_cleanup = Rc::clone(&self.runs);
                    tokio::task::spawn_local(async move {
                        runs_cleanup
                            .lock()
                            .await
                            .pending_replay_starts
                            .remove(&started);
                    });
                    return Err(error(
                        "handover_timeout",
                        "Timed out waiting for strategy registry lock before mounting replay target",
                    ));
                }
            },
            None => self.runs.lock().await,
        };
        runs.pending_replay_starts.remove(&started);
        if runs.closing || cancel.is_cancelled() {
            // Explicitly drop any constructed handler before returning so no child or strategy
            // is ever mounted or published as Running after shutdown begins.
            drop(spawn_result);
            return Err(error(
                "strategy_control_unavailable",
                "The service is shutting down",
            ));
        }

        let (handler, subscriptions) = spawn_result
            .map_err(|_| {
                error(
                    "strategy_start_failed",
                    "Strategy host startup thread exited unexpectedly",
                )
            })?
            .map_err(|e| error("strategy_start_failed", e.to_string()))?;

        let telemetry = BridgeTelemetry::default();
        let telemetry_check = telemetry.clone();
        let activation_gate = if deadline.is_some() {
            velod::bridge::MountActivationGate::pending()
        } else {
            velod::bridge::MountActivationGate::committed()
        };
        let mounted = MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Ready {
                subscriptions,
                handler,
            },
            telemetry,
            activation_gate: activation_gate.clone(),
        };
        if deadline.is_some_and(|dl| Instant::now() >= dl) {
            activation_gate.cancel();
            drop(mounted);
            return Err(error(
                "handover_timeout",
                "Timed out before mounting replay target strategy",
            ));
        }
        // Keep `activation_gate` strictly in `PENDING` throughout mount, status transition, and
        // final validation so no startup order can flush and no market frame can step before the
        // single atomic commit point right before returning `Ok(Running)`.
        let mount_res = match deadline {
            Some(dl) => match timeout_at(
                dl,
                jobs.mount_strategy_with_gate(mounted, activation_gate.clone()),
            )
            .await
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => {
                    activation_gate.cancel();
                    Err(err)
                }
                Err(_) => {
                    activation_gate.cancel();
                    jobs.enqueue_detach_strategy(strategy_id).await;
                    Err(error(
                        "handover_timeout",
                        "Timed out mounting replay target strategy into replay engine",
                    ))
                }
            },
            None => {
                jobs.mount_strategy_with_gate(mounted, activation_gate.clone())
                    .await
            }
        };
        mount_res?;

        if let Some(fault_msg) = telemetry_check.fault.lock().unwrap().clone() {
            status_tx.send_modify(|s| {
                s.state = StrategyState::Faulted;
                s.last_error = Some(bounded_message(&fault_msg));
            });
        }

        status_tx.send_modify(|s| {
            if s.state == StrategyState::Starting {
                s.state = StrategyState::Running;
            }
            s.candle_interval = None;
        });

        let (commands, mut cmd_rx) = mpsc::channel::<Control>(8);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let paused_ctrl = Arc::clone(&paused);
        let status_ctrl = status_tx.clone();
        let runs_weak = Rc::downgrade(&self.runs);
        let jobs_ctrl = Arc::clone(jobs);
        let epoch_gate_ctrl = Arc::clone(&epoch_gate);
        let supervisor = tokio::task::spawn_local(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        status_ctrl.send_modify(|s| {
                            if is_active(s.state) {
                                s.state = StrategyState::Stopped;
                            }
                        });
                        break;
                    }
                    ctrl = cmd_rx.recv() => {
                        let Some(control) = ctrl else { break };
                        let cur = status_ctrl.borrow().state;
                        match control {
                            Control::Lifecycle { action: ControlAction::Pause, reply } if cur == StrategyState::Running => {
                                paused_ctrl.store(true, Ordering::Release);
                                let _ = jobs_ctrl.pause_strategy(strategy_id).await;
                                status_ctrl.send_modify(|s| s.state = StrategyState::Paused);
                                let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                            }
                            Control::Lifecycle { action: ControlAction::Resume, reply } if cur == StrategyState::Paused => {
                                let (run_id, run_epoch) = {
                                    let snap = status_ctrl.borrow();
                                    (snap.run_id.clone(), snap.run_epoch.max(1))
                                };
                                let gate_epoch = epoch_gate_ctrl.load(Ordering::Acquire);
                                if gate_epoch != run_epoch {
                                    let _ = reply.send(Err(error(
                                        "handover_frozen",
                                        format!(
                                            "Strategy run {run_id} is frozen by an incomplete handover (run_epoch={run_epoch}, current_epoch={gate_epoch}); resolve any pending orders and retry `handover` or run `strat stop`"
                                        ),
                                    )));
                                } else {
                                    paused_ctrl.store(false, Ordering::Release);
                                    let _ = jobs_ctrl.resume_strategy(strategy_id).await;
                                    status_ctrl.send_modify(|s| s.state = StrategyState::Running);
                                    let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                                }
                            }
                            Control::Lifecycle { action: ControlAction::Stop, reply } => {
                                paused_ctrl.store(true, Ordering::Release);
                                let _ = jobs_ctrl.detach_strategy(strategy_id).await;
                                status_ctrl.send_modify(|s| s.state = StrategyState::Stopped);
                                let st = status_ctrl.borrow().clone();
                                let _ = reply.send(Ok(st.clone()));
                                if let Some(runs) = runs_weak.upgrade() {
                                    runs.lock().await.record_stop(started, &st, true);
                                }
                                break;
                            }
                            Control::FreezeForHandover { new_epoch, reply }
                                if matches!(cur, StrategyState::Running | StrategyState::Paused) =>
                            {
                                paused_ctrl.store(true, Ordering::Release);
                                epoch_gate_ctrl.store(new_epoch, Ordering::Release);
                                status_ctrl.send_modify(|s| s.state = StrategyState::Paused);
                                let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                            }
                            Control::UpdateParams { updates, expected_version, reply }
                                if matches!(cur, StrategyState::Running | StrategyState::Paused) =>
                            {
                                if let Some(tx) = &replay_ctrl_tx {
                                    let shared_reply: SharedReply<StrategyStatus> =
                                        Arc::new(std::sync::Mutex::new(Some(reply)));
                                    if tx
                                        .send(ReplayHostControl::UpdateParams {
                                            updates,
                                            expected_version,
                                            reply: Arc::clone(&shared_reply),
                                        })
                                        .is_ok()
                                    {
                                        match jobs_ctrl.poll_strategy_controls(strategy_id).await {
                                            Ok(()) => send_shared_reply(
                                                &shared_reply,
                                                Err(error(
                                                    "strategy_control_unavailable",
                                                    "Replay strategy is no longer active",
                                                )),
                                            ),
                                            Err(err) => send_shared_reply(&shared_reply, Err(err)),
                                        }
                                    } else {
                                        send_shared_reply(
                                            &shared_reply,
                                            Err(error(
                                                "strategy_control_unavailable",
                                                "Replay strategy stopped before confirming the parameter update",
                                            )),
                                        );
                                    }
                                } else {
                                    let _ = reply.send(Err(error(
                                        "strategy_control_unavailable",
                                        "Replay strategy does not accept runtime controls",
                                    )));
                                }
                            }
                            Control::InvokeCommand { command, args, allow_trades, reply }
                                if matches!(cur, StrategyState::Running | StrategyState::Paused) =>
                            {
                                if let Some(tx) = &replay_ctrl_tx {
                                    let pre_mounted = jobs_ctrl.is_pre_mounted(strategy_id).await;
                                    // Pre-mounted replay strategies are not attached to an active
                                    // BacktestEngine yet and remain read-only until `replay start`.
                                    let effective =
                                        allow_trades && cur == StrategyState::Running && !pre_mounted;
                                    let shared_reply: SharedReply<StrategyCommandExecution> =
                                        Arc::new(std::sync::Mutex::new(Some(reply)));
                                    if tx
                                        .send(ReplayHostControl::InvokeCommand {
                                            command,
                                            args,
                                            allow_trades: effective,
                                            reply: Arc::clone(&shared_reply),
                                        })
                                        .is_ok()
                                    {
                                        match jobs_ctrl.poll_strategy_controls(strategy_id).await {
                                            Ok(()) => send_shared_reply(
                                                &shared_reply,
                                                Err(error(
                                                    "strategy_control_unavailable",
                                                    "Replay strategy is no longer active",
                                                )),
                                            ),
                                            Err(err) => send_shared_reply(&shared_reply, Err(err)),
                                        }
                                    } else {
                                        send_shared_reply(
                                            &shared_reply,
                                            Err(error(
                                                "strategy_control_unavailable",
                                                "Replay strategy stopped before completing the custom command",
                                            )),
                                        );
                                    }
                                } else {
                                    let _ = reply.send(Err(error(
                                        "strategy_control_unavailable",
                                        "Replay strategy does not accept custom commands",
                                    )));
                                }
                            }
                            Control::Lifecycle { reply, .. }
                            | Control::FreezeForHandover { reply, .. }
                            | Control::UpdateParams { reply, .. } => {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "This control does not apply to the current strategy state",
                                )));
                            }
                            Control::InvokeCommand { reply, .. } => {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "This control does not apply to the current strategy state",
                                )));
                            }
                        }
                    }
                }
            }
        });

        let current = status_rx.borrow().clone();
        if let Some(dl) = deadline {
            // Single atomic handover confirmation & activation commit point:
            // `activation_gate` is still `PENDING`, so zero startup orders have flushed and zero
            // market callbacks have run. Commit `PENDING -> COMMITTED` ONLY when the final status
            // is `Running`, no fault occurred, service is not closing, and deadline has not expired.
            let bridge_faulted = telemetry_check.fault.lock().unwrap().is_some();
            if runs.closing || Instant::now() >= dl {
                activation_gate.cancel();
                let _ = shutdown_tx.send(());
                supervisor.abort();
                jobs.enqueue_detach_strategy(strategy_id).await;
                return Err(error(
                    "handover_timeout",
                    "Handover deadline expired before replay target activation could commit",
                ));
            }
            if bridge_faulted || current.state != StrategyState::Running {
                activation_gate.cancel();
                let _ = shutdown_tx.send(());
                supervisor.abort();
                jobs.enqueue_detach_strategy(strategy_id).await;
                return Ok(current);
            }
            if !activation_gate.try_commit() {
                let _ = shutdown_tx.send(());
                supervisor.abort();
                jobs.enqueue_detach_strategy(strategy_id).await;
                return Err(error(
                    "handover_timeout",
                    "Replay target activation gate was cancelled before commit",
                ));
            }
        }
        runs.entries.push_front(ManagedRun {
            started,
            candle_interval: candle_interval.map(str::to_owned),
            workdir: resolved_workdir,
            epoch_gate,
            status: status_rx,
            telemetry: None,
            commands,
            shutdown: Some(shutdown_tx),
            supervisor: Some(supervisor),
        });
        Ok(current)
    }
}
