use std::{
    env, io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use nautilus_model::{
    identifiers::{InstrumentId, StrategyId},
    instruments::Instrument,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    protocol::{CommandError, StrategyHandoverResult},
    strategy::{HANDOVER_DAEMON_TIMEOUT, StrategyState, StrategyStatus},
    strategy_workspace::valid_strategy_name,
};
use velo_engine_core::strategy_staging::{resolve_start_workdir, stage_source};
use velod::paper_sim::parse_candle_bar_type;

use super::{
    CONTROL_TIMEOUT,
    live_loop::{cancel_live_smart_orders_on_stop, detach_live, fence_live_smart_orders},
    process::{kill_child, spawn_and_handshake_with_deadline, strategy_host_executable},
    registry::{
        CancelOnDrop, Control, ControlAction, HandoverGuard, StartupCancel, SupervisorBackend,
        error, is_active, select_run, send_control,
    },
    supervisor::VeloStrategySupervisor,
};

impl VeloStrategySupervisor {
    /// Safe fail-closed strategy handover:
    /// 1. Resolve source uniquely (`Running` or `Paused`) & determine target instrument.
    /// 2. Stage and validate target strategy (including V8 handshake/schema/indicators) FIRST,
    ///    leaving source untouched on any target error.
    /// 3. Freeze source strategy (pause dispatch + advance monotonic `run_epoch` so stale trades
    ///    are deterministically rejected with `stale_run_epoch`).
    /// 4. Cancel source open orders and verify zero unresolved/unknown orders remain (holding
    ///    source paused and blocking target start if any remain unresolved).
    /// 5. Stop source cleanly and start target on the bound instrument with `new_run_epoch`.
    pub async fn handover(
        &self,
        launch: &velo_command::dsl::Launch,
        from: &str,
        to: &str,
        explicit_instrument: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<StrategyHandoverResult, CommandError> {
        self.handover_with_options(launch, from, to, explicit_instrument, workdir, None, None)
            .await
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn handover_with_options(
        &self,
        launch: &velo_command::dsl::Launch,
        from: &str,
        to: &str,
        explicit_instrument: Option<&str>,
        workdir: Option<&Path>,
        host_bin_override: Option<PathBuf>,
        timeout_override: Option<Duration>,
    ) -> Result<StrategyHandoverResult, CommandError> {
        self.check_binding(launch)?;
        let total_budget = timeout_override.unwrap_or(HANDOVER_DAEMON_TIMEOUT);
        let handover_deadline = Instant::now() + total_budget;
        // Reserve a tail margin for source stop + target startup confirmation when running under
        // the production budget so a slow cancellation always aborts fail-closed BEFORE stopping
        // the source or exceeding the daemon handover budget.
        let cancel_reserve = if total_budget > Duration::from_secs(6) {
            Duration::from_secs(3)
        } else {
            Duration::ZERO
        };
        let cancel_deadline = handover_deadline
            .checked_sub(cancel_reserve)
            .unwrap_or(handover_deadline);
        // Step 1: Resolve source strategy uniquely and guard against concurrent handovers.
        let (
            from_run_id,
            from_instrument_id,
            old_run_epoch,
            from_candle_interval,
            from_workdir,
            from_tx,
            from_epoch_gate,
            _handover_guard,
        ) = {
            let mut runs = timeout_at(handover_deadline, self.runs.lock())
                .await
                .map_err(|_| {
                    error(
                        "handover_timeout",
                        "Handover timed out waiting for strategy registry lock; source strategy left untouched",
                    )
                })?;
            let run = select_run(&runs.entries, from)?;
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Source strategy run {} is {}; handover requires a running or paused strategy",
                        status.run_id,
                        status.state.as_str()
                    ),
                ));
            }
            if runs.active_handovers.contains(&status.run_id) {
                return Err(error(
                    "handover_in_progress",
                    format!(
                        "Handover is already in progress for strategy run {}",
                        status.run_id
                    ),
                ));
            }
            let inst_id = status.instrument_id.ok_or_else(|| {
                error(
                    "invalid_strategy_state",
                    format!(
                        "Source strategy run {} has no bound instrument",
                        status.run_id
                    ),
                )
            })?;
            let run_id = status.run_id.clone();
            let old_epoch = status.run_epoch.max(1);
            let candle_interval = run.candle_interval.clone();
            let workdir = run.workdir.clone();
            let tx = run.commands.clone();
            let epoch_gate = Arc::clone(&run.epoch_gate);
            drop(status);
            runs.active_handovers.insert(run_id.clone());
            let guard = HandoverGuard::new(Rc::clone(&self.runs), run_id.clone());
            (
                run_id,
                inst_id,
                old_epoch,
                candle_interval,
                workdir,
                tx,
                epoch_gate,
                guard,
            )
        };
        let from_strategy_id = StrategyId::from(format!("VELO-STRAT-{from_run_id}").as_str());

        let target_selector = explicit_instrument
            .map(str::to_owned)
            .unwrap_or_else(|| from_instrument_id.to_string());
        let target_instrument = self.resolve_instrument(&target_selector)?;
        let target_instrument_id = target_instrument.id();

        let target_candle = from_candle_interval.clone();
        let target_bar_type = target_candle
            .as_deref()
            .map(|interval| parse_candle_bar_type(target_instrument_id, interval))
            .transpose()?;

        // Step 2: Stage AND validate target strategy (including subprocess Ready handshake!)
        // BEFORE freezing or modifying source, strictly bounded by `handover_deadline`.
        let to_name = to.strip_suffix(".ts").unwrap_or(to);
        if !valid_strategy_name(to_name) {
            return Err(error(
                "invalid_strategy_name",
                "Enter a strategy name from the local strategy directory",
            ));
        }
        let effective_workdir = workdir.map(Path::to_path_buf).or(from_workdir);
        let strategy_name_owned = to_name.to_owned();
        let wd_for_stage = effective_workdir.clone();
        let stage_task = tokio::task::spawn_blocking(move || {
            let wd = wd_for_stage
                .as_deref()
                .map(resolve_start_workdir)
                .transpose()?;
            let (staged, hash) =
                stage_source(&strategy_name_owned, wd.as_deref()).map_err(|failure| {
                    error(
                        "strategy_load_failed",
                        format!("Could not load {strategy_name_owned}.ts: {failure}"),
                    )
                })?;
            Ok::<_, CommandError>((staged, hash, wd))
        });
        let (staged, target_hash, resolved_workdir) = timeout_at(handover_deadline, stage_task)
            .await
            .map_err(|_| {
                error(
                    "handover_timeout",
                    "Handover timed out while staging target strategy; source strategy left untouched",
                )
            })?
            .map_err(|failure| error("strategy_load_failed", failure.to_string()))??;

        if Instant::now() >= handover_deadline {
            return Err(error(
                "handover_timeout",
                "Handover timed out before target strategy preflight; source strategy left untouched",
            ));
        }

        let host_bin = match host_bin_override {
            Some(path) => path,
            None => {
                let daemon = env::current_exe()
                    .map_err(|failure| error("strategy_host_unavailable", failure.to_string()))?;
                strategy_host_executable(&daemon)?
            }
        };

        // Pre-validate target by spawning its host and completing `WireReply::Ready` handshake
        // (validates TypeScript syntax, SDK imports, params schema, custom commands, indicators)
        // WITHOUT running `on_start` yet, bounded by `handover_deadline` with child cancellation.
        let preflight_cancel = Arc::new(StartupCancel::default());
        let mut preflight_cancel_guard = CancelOnDrop::new(Arc::clone(&preflight_cancel));
        let preflight_res = spawn_and_handshake_with_deadline(
            &host_bin,
            self.backend.environment(),
            staged.source.path(),
            staged.indicators.as_ref().map(|dir| dir.path()),
            self.backend.pending_trade_limit(),
            Some(Arc::clone(&preflight_cancel)),
            Some(handover_deadline),
        )
        .await;
        preflight_cancel_guard.disarm();
        let mut pre_handshake = match preflight_res {
            Ok(handshake) => handshake,
            Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                return Err(error(
                    "handover_timeout",
                    format!(
                        "Handover timed out during target strategy preflight ({err}); source strategy left untouched"
                    ),
                ));
            }
            Err(err) => return Err(error("strategy_load_failed", err.to_string())),
        };

        // Only a single, role-free tradable binding is executable. Both sides
        // must meet that contract and have identical data dependencies to inherit.
        if let Err(e) = self.validate_launch(
            launch,
            &mut pre_handshake,
            target_instrument_id,
            target_bar_type,
        ) {
            kill_child(&mut pre_handshake.child).await;
            return Err(e);
        }
        // Validate bar/indicator requirements before touching source!
        if pre_handshake.indicators.inputs.bar && target_bar_type.is_none() {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "strategy_load_failed",
                "Target strategy bar indicator has no timeframe; source left untouched",
            ));
        }
        for timeframe in &pre_handshake.indicators.timeframes {
            if let Err(err) = parse_candle_bar_type(target_instrument_id, timeframe) {
                kill_child(&mut pre_handshake.child).await;
                return Err(err);
            }
        }

        if Instant::now() >= handover_deadline {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "handover_timeout",
                "Handover timed out before freezing source strategy; source strategy left untouched",
            ));
        }

        // Step 3: Reserve control-queue capacity FIRST so advancing `instrument_epochs`,
        // updating `from_epoch_gate`, and enqueuing `FreezeForHandover` are indivisible.
        // If the bounded control queue is full or closed, abort cleanly with source untouched.
        let freeze_permit = match from_tx.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(error(
                    "strategy_control_unavailable",
                    "Source strategy control queue is full; handover aborted with source left untouched",
                ));
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(error(
                    "strategy_control_unavailable",
                    "Source strategy stopped before handover freeze could complete",
                ));
            }
        };

        let new_run_epoch = {
            let mut runs = match timeout_at(handover_deadline, self.runs.lock()).await {
                Ok(guard) => guard,
                Err(_) => {
                    drop(freeze_permit);
                    kill_child(&mut pre_handshake.child).await;
                    return Err(error(
                        "handover_timeout",
                        "Handover timed out waiting for strategy registry lock before freezing source; source strategy left untouched",
                    ));
                }
            };
            if Instant::now() >= handover_deadline {
                drop(runs);
                drop(freeze_permit);
                kill_child(&mut pre_handshake.child).await;
                return Err(error(
                    "handover_timeout",
                    "Handover timed out before freezing source strategy; source strategy left untouched",
                ));
            }
            let next = runs.advance_epoch(target_instrument_id, old_run_epoch);
            if from_instrument_id != target_instrument_id {
                runs.advance_epoch(from_instrument_id, next.saturating_sub(1));
            }
            from_epoch_gate.store(next, Ordering::Release);
            next
        };

        let (reply, completion) = oneshot::channel();
        freeze_permit.send(Control::FreezeForHandover {
            new_epoch: new_run_epoch,
            reply,
        });

        let freeze_deadline = handover_deadline.min(Instant::now() + CONTROL_TIMEOUT);
        let freeze_res: Result<Result<StrategyStatus, CommandError>, CommandError> = async {
            timeout_at(freeze_deadline, completion)
                .await
                .map_err(|_| {
                    error(
                        "strategy_control_timeout",
                        "Timed out freezing source strategy for handover",
                    )
                })?
                .map_err(|_| {
                    error(
                        "strategy_control_unavailable",
                        "Source strategy closed before confirming handover freeze",
                    )
                })
        }
        .await;
        match freeze_res {
            Ok(Ok(_)) => {}
            Ok(Err(err)) | Err(err) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(err);
            }
        }

        // Step 4: Cancel source open orders and native TWAPs within `cancel_deadline`, checking
        // unresolved/unknown orders. CRITICAL SAFETY INVARIANT: On any timeout, failure, or
        // unresolved orders, abort immediately, keep source paused/frozen, kill the unused staged
        // target child, and NEVER proceed to stop source or start target.
        let cancel_res = match &self.backend {
            SupervisorBackend::Live { .. } => {
                let slot = self.backend.live_slot()?;
                slot.ctx
                    .cancel_strategy_orders_for_handover(
                        from_strategy_id,
                        Some(from_instrument_id),
                        cancel_deadline,
                    )
                    .await
            }
            SupervisorBackend::Backtest { jobs, .. } => {
                match timeout_at(
                    cancel_deadline,
                    jobs.cancel_strategy_orders(from_strategy_id, from_instrument_id),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => Err(error(
                        "handover_unresolved_orders",
                        "Handover timed out canceling replay strategy orders; source strategy remains paused/frozen.",
                    )),
                }
            }
            SupervisorBackend::OfflinePaperFixture => Ok(0),
            SupervisorBackend::OfflineUnavailable(env) => Err(error(
                "strategy_market_data_unavailable",
                format!("Handover unavailable in offline {env} mode"),
            )),
        };
        let canceled_orders = match cancel_res {
            Ok(count) => count,
            Err(err) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(err);
            }
        };
        if Instant::now() >= handover_deadline {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "handover_unresolved_orders",
                "Handover budget exhausted after cancellation; source strategy remains paused/frozen.",
            ));
        }

        // Step 5a: Cleanly stop source strategy subprocess within the remaining handover deadline.
        let stop_res = match timeout_at(
            handover_deadline,
            send_control(from_tx, ControlAction::Stop),
        )
        .await
        {
            Ok(res) => res,
            Err(_) => Err(error(
                "strategy_control_timeout",
                "Timed out stopping source strategy during handover; target was not started",
            )),
        };
        if let Err(err) = stop_res {
            kill_child(&mut pre_handshake.child).await;
            return Err(err);
        }

        // Step 5b: Start target strategy with the incremented `new_run_epoch` using the staged source.
        // For Replay mode, spawn fresh on the replay OS thread (so its tokio runtime owns the sockets)
        // and clean up the pre-validation child; for Live/Paper/OfflineFixture, reuse `pre_handshake`
        // and await confirmed `StrategyState::Running` (post `on_start` + attach) before reporting success.
        if Instant::now() >= handover_deadline {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "handover_target_start_failed",
                format!(
                    "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but handover deadline expired before target strategy {to_name} could start"
                ),
            ));
        }
        let start_res = match &self.backend {
            SupervisorBackend::Backtest { .. } => {
                self.start_staged(
                    to_name,
                    target_instrument,
                    target_candle.as_deref(),
                    target_bar_type,
                    staged,
                    target_hash,
                    resolved_workdir,
                    host_bin,
                    Some(pre_handshake),
                    new_run_epoch,
                    Some(handover_deadline),
                )
                .await
            }
            SupervisorBackend::Live { .. } | SupervisorBackend::OfflinePaperFixture => {
                self.start_staged(
                    to_name,
                    target_instrument,
                    target_candle.as_deref(),
                    target_bar_type,
                    staged,
                    target_hash,
                    resolved_workdir,
                    host_bin,
                    Some(pre_handshake),
                    new_run_epoch,
                    Some(handover_deadline),
                )
                .await
            }
            SupervisorBackend::OfflineUnavailable(_) => {
                kill_child(&mut pre_handshake.child).await;
                unreachable!("rejected above")
            }
        };
        let to_status = match start_res {
            Ok(status) => status,
            Err(err) => {
                return Err(error(
                    "handover_target_start_failed",
                    format!(
                        "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but target strategy {to_name} failed to start: {}",
                        err.message
                    ),
                ));
            }
        };

        self.confirm_handover_target(
            &from_run_id,
            to_name,
            &to_status,
            target_instrument_id,
            new_run_epoch,
            canceled_orders,
            handover_deadline,
        )
        .await?;

        Ok(StrategyHandoverResult {
            from_run_id,
            to_run_id: to_status.run_id,
            instrument_id: target_instrument_id,
            old_run_epoch,
            new_run_epoch,
            canceled_orders,
        })
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn confirm_handover_target(
        &self,
        from_run_id: &str,
        to_name: &str,
        to_status: &StrategyStatus,
        target_instrument_id: InstrumentId,
        new_run_epoch: u64,
        canceled_orders: usize,
        handover_deadline: Instant,
    ) -> Result<(), CommandError> {
        let confirmed = if to_status.state == StrategyState::Starting {
            let mut status_rx = match timeout_at(handover_deadline, self.runs.lock()).await {
                Ok(runs) => runs
                    .entries
                    .iter()
                    .find(|run| run.status.borrow().run_id == to_status.run_id)
                    .map(|run| run.status.clone()),
                Err(_) => None,
            };
            if let Some(rx) = status_rx.as_mut() {
                let deadline = handover_deadline.min(Instant::now() + CONTROL_TIMEOUT);
                loop {
                    let snap = rx.borrow_and_update().clone();
                    if snap.state != StrategyState::Starting {
                        break Ok(snap);
                    }
                    match timeout_at(deadline, rx.changed()).await {
                        Ok(Ok(())) => continue,
                        Ok(Err(_)) => break Ok(rx.borrow().clone()),
                        Err(_) => {
                            break Err(format!(
                                "timed out waiting for target strategy {} to finish startup",
                                to_status.run_id
                            ));
                        }
                    }
                }
            } else if Instant::now() >= handover_deadline {
                Err(format!(
                    "timed out waiting for target strategy {} to finish startup",
                    to_status.run_id
                ))
            } else {
                Err(format!(
                    "target strategy {} exited before startup confirmation",
                    to_status.run_id
                ))
            }
        } else {
            Ok(to_status.clone())
        };
        match confirmed {
            Ok(snap) if snap.state == StrategyState::Running => Ok(()),
            Ok(snap) => {
                if is_active(snap.state) {
                    self.abort_unconfirmed_handover_target(
                        &to_status.run_id,
                        target_instrument_id,
                        new_run_epoch,
                    )
                    .await;
                } else if let SupervisorBackend::Backtest { jobs, .. } = &self.backend {
                    let to_strategy_id =
                        StrategyId::from(format!("VELO-STRAT-{}", to_status.run_id).as_str());
                    jobs.enqueue_detach_strategy(to_strategy_id).await;
                }
                let detail = snap
                    .last_error
                    .as_deref()
                    .unwrap_or("target strategy did not reach running state");
                Err(error(
                    "handover_target_start_failed",
                    format!(
                        "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but target strategy {to_name} (run_id={}) failed during startup (state={}): {detail}",
                        to_status.run_id,
                        snap.state.as_str()
                    ),
                ))
            }
            Err(timeout_msg) => {
                // Fence target's epoch, signal shutdown, kill/reap subprocess, and remove
                // from active runs BEFORE reporting failure so target can never transition to
                // Running or submit orders after handover reports timeout!
                self.abort_unconfirmed_handover_target(
                    &to_status.run_id,
                    target_instrument_id,
                    new_run_epoch,
                )
                .await;
                Err(error(
                    "handover_target_start_failed",
                    format!(
                        "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but target strategy {to_name} (run_id={}) failed during startup: {timeout_msg}",
                        to_status.run_id
                    ),
                ))
            }
        }
    }

    async fn abort_unconfirmed_handover_target(
        &self,
        run_id: &str,
        instrument_id: InstrumentId,
        run_epoch: u64,
    ) {
        let (shutdown, supervisor) = {
            let mut runs = self.runs.lock().await;
            let fenced_epoch = runs.advance_epoch(instrument_id, run_epoch);
            let mut found_shutdown = None;
            let mut found_supervisor = None;
            for run in &mut runs.entries {
                if run.status.borrow().run_id == run_id {
                    run.epoch_gate.store(fenced_epoch, Ordering::Release);
                    found_shutdown = run.shutdown.take();
                    found_supervisor = run.supervisor.take();
                    break;
                }
            }
            (found_shutdown, found_supervisor)
        };
        if let Some(tx) = shutdown {
            let _ = tx.send(());
        }
        if let Some(mut handle) = supervisor
            && timeout(Duration::from_secs(2), &mut handle).await.is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
        let owner_epoch = self
            .backend
            .live_slot()
            .map(|slot| slot.ctx.owner_epoch())
            .unwrap_or(1);
        fence_live_smart_orders(&self.backend, strategy_id, owner_epoch, run_epoch);
        cancel_live_smart_orders_on_stop(&self.backend, strategy_id, owner_epoch, run_epoch).await;
        detach_live(&self.backend, true, strategy_id, owner_epoch, run_epoch);
        let mut runs = self.runs.lock().await;
        runs.entries
            .retain(|run| run.status.borrow().run_id != run_id);
    }
}
