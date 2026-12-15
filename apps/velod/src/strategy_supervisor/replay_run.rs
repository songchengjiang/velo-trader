use std::{
    io,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use nautilus_model::identifiers::StrategyId;
use tokio::sync::{mpsc, oneshot, watch};
use velo_command::{
    protocol::CommandError,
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
        self.start_replay_run_with_controls(
            jobs,
            started,
            initial,
            candle_interval,
            resolved_workdir,
            strategy_id,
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
        replay_ctrl_tx: Option<mpsc::UnboundedSender<ReplayHostControl>>,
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
            let mut runs = self.runs.lock().await;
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

        let spawn_result = spawn_rx.await;
        cancel_guard.disarm();

        // Hold `runs` lock across the closing check, mounting into `jobs`, and inserting into
        // `runs.entries` so `shutdown()` can never race past a returning replay startup.
        let mut runs = self.runs.lock().await;
        runs.pending_replay_starts.remove(&started);
        if runs.closing || cancel.is_cancelled() {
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
        let mounted = MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Ready {
                subscriptions,
                handler,
            },
            telemetry,
        };
        jobs.mount_strategy(mounted).await?;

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
                                paused_ctrl.store(false, Ordering::Release);
                                let _ = jobs_ctrl.resume_strategy(strategy_id).await;
                                status_ctrl.send_modify(|s| s.state = StrategyState::Running);
                                let _ = reply.send(Ok(status_ctrl.borrow().clone()));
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
                            Control::Lifecycle { reply, .. }
                            | Control::UpdateParams { reply, .. } => {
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
        runs.entries.push_front(ManagedRun {
            started,
            candle_interval: candle_interval.map(str::to_owned),
            workdir: resolved_workdir,
            status: status_rx,
            telemetry: None,
            counters: None,
            commands,
            shutdown: Some(shutdown_tx),
            supervisor: Some(supervisor),
        });
        Ok(current)
    }
}
