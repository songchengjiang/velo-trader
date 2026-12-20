use super::{
    CALLBACK_TIMEOUT, CONTROL_TIMEOUT,
    driver::{ReadyStrategy, spawn_strategy_for_run},
    history::HistoryWriter,
    live_loop::supervise_async,
    registry::{
        Control, ControlAction, ManagedRun, RunBars, RunCounters, RunRegistry, RunTask,
        SupervisorBackend, apply_bridge_drops, apply_run_counters, error, instrument_required,
        is_active, looks_like_run_id, matches_target, select_run, send_control,
        send_control_request, summarize_runs,
    },
};
use futures_util::future::join_all;
use nautilus_model::{
    data::BarType,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use serde_json::Value;
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    rc::{Rc, Weak},
    sync::Arc,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};
use velo_command::{
    command::{BindSpec, ParamAssignment, StratCmd},
    protocol::CommandError,
    strategy::{
        STRATEGY_STOP_TIMEOUT, StrategyParamSpec, StrategyParamType, StrategyState, StrategyStatus,
        validate_param_updates,
    },
    strategy_workspace::valid_strategy_name,
};
use velo_engine_core::{
    strategy_staging::{resolve_start_workdir, stage_source},
    strategy_status::bounded_message,
};
use velod::{bridge::BridgeTelemetry, paper_sim::parse_candle_bar_type_with_source};

/// Unified Nautilus-native TS strategy supervisor.
pub struct VeloStrategySupervisor {
    pub(super) backend: SupervisorBackend,
    pub(super) runs: Rc<RefCell<RunRegistry>>,
}

// IPC and the node share a deadline which can expire before our own timeout.
// Dropping a bare JoinHandle would leave an unsupervised callback running.
struct ShutdownGuard<'a> {
    runs: &'a Rc<RefCell<RunRegistry>>,
    tasks: Vec<(JoinHandle<()>, Weak<RunTask>)>,
}

impl Drop for ShutdownGuard<'_> {
    fn drop(&mut self) {
        for (handle, task) in &self.tasks {
            if handle.is_finished() {
                continue;
            }
            // abort() only schedules a drop. Complete the fence, cancellation
            // and all accepted Stop replies synchronously on this LocalSet.
            if let Some(task) = task.upgrade() {
                let result = task.finish_interruption(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy shutdown timed out or was cancelled",
                ));
                finish_run(Rc::downgrade(self.runs), &task, result);
            }
            handle.abort();
        }
    }
}

impl VeloStrategySupervisor {
    pub fn new(backend: SupervisorBackend) -> Self {
        Self {
            backend,
            runs: Rc::default(),
        }
    }

    pub async fn with_history(backend: SupervisorBackend) -> Self {
        let history = HistoryWriter::open(&backend).await;
        let supervisor = Self::new(backend);
        supervisor.runs.borrow_mut().history = history;
        supervisor
    }

    pub async fn shutdown(&self) {
        self.shutdown_with_timeout(STRATEGY_STOP_TIMEOUT + CALLBACK_TIMEOUT)
            .await;
    }

    pub(super) async fn shutdown_with_timeout(&self, wait: std::time::Duration) {
        let entries = {
            let mut runs = self.runs.borrow_mut();
            runs.closing = true;
            std::mem::take(&mut runs.entries)
        };
        let mut guard = ShutdownGuard {
            runs: &self.runs,
            tasks: Vec::new(),
        };
        for mut run in entries {
            if let Some(tx) = run.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(h) = run.supervisor.take() {
                guard.tasks.push((h, run.task));
            }
        }
        let _ = timeout(
            wait,
            join_all(guard.tasks.iter_mut().map(|(handle, _)| handle)),
        )
        .await;
        drop(guard);
        let history = self.runs.borrow_mut().history.take();
        if let Some(history) = history {
            history.close().await;
        }
    }

    pub async fn handle(
        &self,
        command: &StratCmd,
        session_instrument: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<Vec<StrategyStatus>, CommandError> {
        match command {
            StratCmd::List => self.status_list(None).await,
            StratCmd::Status { target, .. } => self.status_list(target.as_deref()).await,
            StratCmd::Start {
                name,
                symbol,
                bind,
                candle,
                bar_source,
                params,
            } => {
                if symbol.is_some() && !bind.is_empty() {
                    return Err(error(
                        "invalid_binding",
                        "Cannot combine --symbol with --bind",
                    ));
                }
                let explicit = if bind.is_empty() {
                    symbol.as_deref().or(session_instrument)
                } else {
                    None
                };
                let bars = RunBars {
                    candle: candle.clone(),
                    source: *bar_source,
                };
                self.start_target(name, explicit, bind, params, bars, workdir)
                    .await
                    .map(|s| vec![s])
            }
            StratCmd::Pause { target } => self.control(target, ControlAction::Pause).await,
            StratCmd::Resume { target } => self.control(target, ControlAction::Resume).await,
            StratCmd::Stop { target } => self.control(target, ControlAction::Stop).await,
            StratCmd::Set { target, params } => {
                self.set_params(target, params, None).await.map(|s| vec![s])
            }
        }
    }

    async fn status_list(&self, target: Option<&str>) -> Result<Vec<StrategyStatus>, CommandError> {
        let runs = self.runs.borrow();
        if let Some(t) = target
            && let Some(r) = runs.entries.iter().find(|r| r.status.borrow().run_id == t)
        {
            return Ok(vec![r.status_snapshot()]);
        }
        let statuses = runs
            .entries
            .iter()
            .filter_map(|r| {
                let matched = target.is_none_or(|t| matches_target(&r.status.borrow(), t));
                matched.then(|| r.status_snapshot())
            })
            .chain(runs.stopped.iter().filter_map(|r| {
                let s = r.historical_status.as_ref()?;
                target
                    .is_none_or(|t| t == s.run_id || matches_target(s, t))
                    .then(|| s.clone())
            }))
            .collect();
        Ok(summarize_runs(statuses))
    }

    /// Atomically updates hot parameters on a live or paused strategy run.
    pub async fn set_params(
        &self,
        target: &str,
        parameters: &[ParamAssignment],
        expected_version: Option<u64>,
    ) -> Result<StrategyStatus, CommandError> {
        let (tx, schema) = {
            let runs = self.runs.borrow();
            let run = select_run(&runs.entries, target)?;
            let s = run.status.borrow();
            if !matches!(s.state, StrategyState::Running | StrategyState::Paused) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Strategy run {} is {}; parameters can only be updated while running or paused",
                        s.run_id,
                        s.state.as_str()
                    ),
                ));
            }
            (run.commands.clone(), s.param_schema.clone())
        };
        let (reply, completion) = oneshot::channel();
        send_control_request(
            tx,
            Control::UpdateParams {
                updates: coerce_params(parameters, &schema),
                expected_version,
                reply,
            },
            completion,
            CONTROL_TIMEOUT,
            "The strategy did not confirm the parameter update in time.",
            "The strategy stopped before confirming the parameter update.",
        )
        .await
    }

    async fn start_target(
        &self,
        target: &str,
        explicit_instrument: Option<&str>,
        bind: &[BindSpec],
        params: &[ParamAssignment],
        bars: RunBars,
        workdir: Option<&Path>,
    ) -> Result<StrategyStatus, CommandError> {
        let resolved_bind = self.resolve_bindings(bind)?;
        let previous = {
            let runs = self.runs.borrow();
            runs.entries
                .iter()
                .find_map(|r| {
                    let s = r.status.borrow();
                    (s.run_id == target).then(|| {
                        (
                            s.name.clone(),
                            s.instrument_id,
                            s.state,
                            r.bars.clone(),
                            r.workdir.clone(),
                        )
                    })
                })
                .or_else(|| {
                    runs.stopped.iter().find(|r| r.run_id == target).map(|r| {
                        (
                            r.name.clone(),
                            r.instrument_id,
                            StrategyState::Stopped,
                            r.bars.clone(),
                            r.workdir.clone(),
                        )
                    })
                })
        };
        let (start_name, bound, prev_bars, start_wd) =
            if let Some((name, inst, state, prev_bars, prev_wd)) = previous {
                if is_active(state) {
                    return Err(error(
                        "invalid_strategy_state",
                        format!(
                            "Strategy run {target} is {}. Stop it before restarting by Run ID.",
                            state.as_str()
                        ),
                    ));
                }
                (
                    name,
                    inst,
                    prev_bars,
                    prev_wd.or_else(|| workdir.map(Path::to_path_buf)),
                )
            } else if looks_like_run_id(target) {
                return Err(error(
                    "strategy_not_found",
                    format!("No strategy run matches {target}"),
                ));
            } else {
                (
                    target.to_owned(),
                    None,
                    RunBars::default(),
                    workdir.map(Path::to_path_buf),
                )
            };

        let (instruments, roles) = if !resolved_bind.is_empty() {
            let (mut insts, mut roles) = (
                Vec::with_capacity(resolved_bind.len()),
                Vec::with_capacity(resolved_bind.len()),
            );
            for (role, inst) in resolved_bind {
                roles.push((role, inst.id()));
                insts.push(inst);
            }
            (insts, roles)
        } else {
            (
                vec![self.resolve_target(explicit_instrument, bound)?],
                Vec::new(),
            )
        };
        self.start(
            &start_name,
            instruments,
            roles,
            bars.inherit(prev_bars),
            start_wd,
            params,
        )
        .await
    }

    fn resolve_target(
        &self,
        explicit: Option<&str>,
        bound: Option<InstrumentId>,
    ) -> Result<InstrumentAny, CommandError> {
        if let Some(symbol) = explicit {
            return self.resolve_instrument(symbol);
        }
        let id = bound.ok_or_else(instrument_required)?;
        self.resolve_instrument(&id.to_string())
    }

    fn resolve_instrument(&self, selector: &str) -> Result<InstrumentAny, CommandError> {
        match &self.backend {
            SupervisorBackend::OfflineUnavailable(env) => Err(error(
                "strategy_market_data_unavailable",
                format!(
                    "Start velod without --offline to run strategies with live {env} market data"
                ),
            )),
            SupervisorBackend::OfflinePaperFixture => {
                let inst = crate::command::instrument()?;
                let trimmed = selector.trim();
                let upper = trimmed.to_ascii_uppercase();
                if inst.raw_symbol().as_str().eq_ignore_ascii_case(&upper)
                    || inst.id().to_string().eq_ignore_ascii_case(trimmed)
                    || inst.id().symbol.as_str().eq_ignore_ascii_case(&upper)
                {
                    Ok(InstrumentAny::CryptoPerpetual(inst))
                } else {
                    Err(error(
                        "unknown_instrument",
                        format!("Unknown offline instrument {selector:?}"),
                    ))
                }
            }
            SupervisorBackend::Live { .. } => {
                self.backend.live_slot()?.ctx.resolve_instrument(selector)
            }
        }
    }

    fn resolve_bindings(
        &self,
        bind: &[BindSpec],
    ) -> Result<Vec<(String, InstrumentAny)>, CommandError> {
        let (mut seen_roles, mut seen_ids, mut resolved) = (
            BTreeSet::new(),
            BTreeSet::new(),
            Vec::with_capacity(bind.len()),
        );
        for b in bind {
            let role = b.role.trim();
            if !velo_command::binding::valid_role_name(role) {
                return Err(error("invalid_binding", "invalid role name"));
            }
            if !seen_roles.insert(role.to_owned()) {
                return Err(error("invalid_binding", "duplicate role name"));
            }
            let inst = self.resolve_instrument(&b.symbol)?;
            if !seen_ids.insert(inst.id()) {
                return Err(error("invalid_binding", "duplicate role target"));
            }
            resolved.push((role.to_owned(), inst));
        }
        Ok(resolved)
    }

    fn validate_launch(
        &self,
        params: &[ParamAssignment],
        probe: &mut ReadyStrategy,
        _instruments: &[InstrumentAny],
        roles: &[(String, InstrumentId)],
        bar: Option<BarType>,
    ) -> Result<(), CommandError> {
        if !params.is_empty() {
            let updates = coerce_params(params, &probe.param_schema);
            probe.initial_params =
                validate_param_updates(&probe.param_schema, &probe.initial_params, &updates)
                    .map_err(|e| error("invalid_strategy_parameters", e))?;
        }
        let role_map: BTreeMap<String, InstrumentId> = roles.iter().cloned().collect();
        let plan = velo_command::binding::RolePlan::compile(&probe.indicators, &role_map)
            .map_err(|e| error("invalid_binding", e))?;
        if plan.is_some() {
            if bar.is_some() {
                return Err(error(
                    "invalid_binding",
                    "Role strategies declare bars per role, not via --candle",
                ));
            }
            return Ok(());
        }
        Ok(())
    }

    async fn start(
        &self,
        target: &str,
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
        bars: RunBars,
        workdir: Option<PathBuf>,
        params: &[ParamAssignment],
    ) -> Result<StrategyStatus, CommandError> {
        let instrument_id = instruments[0].id();
        let bar_source = bars.source.unwrap_or_default();
        let bar_type = bars
            .candle
            .as_deref()
            .map(|iv| parse_candle_bar_type_with_source(instrument_id, iv, bar_source))
            .transpose()?;
        let name = target.strip_suffix(".ts").unwrap_or(target);
        if !valid_strategy_name(name) {
            return Err(error(
                "invalid_strategy_name",
                "Enter a strategy name from the local strategy directory",
            ));
        }

        if let SupervisorBackend::Live { .. } = self.backend
            && self.backend.live_slot()?.ctx.is_nuke_in_progress()
        {
            return Err(error(
                "nuke_in_progress",
                "Cannot start strategies during emergency cancellation",
            ));
        }
        let run = self.runs.borrow_mut().register()?;
        let (run_epoch, started) = (run.generation, run.started);
        let prepare = async {
            let strategy_name = name.to_owned();
            let (staged, hash, resolved_workdir) = tokio::task::spawn_blocking(move || {
                let wd = workdir.as_deref().map(resolve_start_workdir).transpose()?;
                let (staged, hash) = stage_source(&strategy_name, wd.as_deref()).map_err(|e| {
                    error(
                        "strategy_load_failed",
                        format!("Could not load {strategy_name}.ts: {e}"),
                    )
                })?;
                Ok::<_, CommandError>((staged, hash, wd))
            })
            .await
            .map_err(|e| error("strategy_load_failed", e.to_string()))??;

            let pre_handshake = if !params.is_empty() || !roles.is_empty() {
                let mut probe = spawn_strategy_for_run(
                    staged.source.path(),
                    staged.indicators.as_ref().map(|d| d.path()),
                    self.backend.pending_trade_limit(),
                    &run.id,
                    run.stop.clone(),
                )
                .await
                .map_err(|e| error("strategy_load_failed", e.to_string()))?;
                self.validate_launch(params, &mut probe, &instruments, &roles, bar_type)?;
                Some(probe)
            } else {
                None
            };

            Ok::<_, CommandError>((staged, hash, resolved_workdir, pre_handshake))
        };
        let (staged, hash, resolved_workdir, pre_handshake) = tokio::select! {
            biased;
            _ = run.wake.notified() => return Err(error("strategy_start_cancelled", "Emergency cancellation interrupted strategy launch")),
            prepared = prepare => prepared?,
        };
        if self.runs.borrow().closing {
            return Err(error(
                "strategy_control_unavailable",
                "The service is shutting down",
            ));
        }

        let probed_ref = pre_handshake.as_ref();
        let initial = StrategyStatus {
            metrics: None,
            name: name.to_owned(),
            instrument_id: Some(instrument_id),
            run_id: run.id.clone(),
            version: hash,
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            conflated_quotes: 0,
            bars_dropped: 0,
            candle_interval: bars.candle.clone(),
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: probed_ref
                .map(|h| h.initial_params.clone())
                .unwrap_or_default(),
            param_schema: probed_ref
                .map(|h| h.param_schema.clone())
                .unwrap_or_default(),
            run_epoch,
        };

        match &self.backend {
            SupervisorBackend::Live { .. } | SupervisorBackend::OfflinePaperFixture => {
                let (status_tx, status_rx) = watch::channel(initial.clone());
                let ((commands, cmd_rx), (shutdown_tx, shutdown_rx)) =
                    (mpsc::channel(8), oneshot::channel());
                let (backend, runs_weak) = (self.backend.clone(), Rc::downgrade(&self.runs));
                let (telemetry, counters) =
                    (BridgeTelemetry::default(), Arc::new(RunCounters::default()));
                let (sup_telemetry, sup_counters) = (telemetry.clone(), Arc::clone(&counters));
                run.record_start(&initial, &roles, bar_source);
                let task = Rc::new(RunTask {
                    run,
                    status: status_tx,
                    commands: RefCell::new(cmd_rx),
                    stop_replies: Default::default(),
                    live: Default::default(),
                });
                let task_weak = Rc::downgrade(&task);

                let supervisor = tokio::task::spawn_local(async move {
                    let outcome = supervise_async(
                        staged,
                        instruments,
                        roles,
                        bar_type,
                        bar_source,
                        backend,
                        &task,
                        sup_telemetry.clone(),
                        Arc::clone(&sup_counters),
                        pre_handshake,
                        shutdown_rx,
                    )
                    .await;
                    task.status.send_modify(|c| {
                        apply_bridge_drops(c, &sup_telemetry);
                        apply_run_counters(c, &sup_counters);
                    });
                    finish_run(runs_weak, &task, outcome);
                });

                self.runs.borrow_mut().entries.push_front(ManagedRun {
                    task: task_weak,
                    started,
                    bars,
                    workdir: resolved_workdir,
                    status: status_rx,
                    telemetry: Some(telemetry),
                    counters: Some(counters),
                    commands,
                    shutdown: Some(shutdown_tx),
                    supervisor: Some(supervisor),
                });
                Ok(initial)
            }
            SupervisorBackend::OfflineUnavailable(_) => {
                unreachable!("rejected in resolve_instrument")
            }
        }
    }

    async fn control(
        &self,
        target: &str,
        action: ControlAction,
    ) -> Result<Vec<StrategyStatus>, CommandError> {
        let targets: Vec<_> = {
            let runs = self.runs.borrow();
            if target == "*" {
                runs.entries
                    .iter()
                    .filter_map(|r| {
                        let s = r.status.borrow();
                        action
                            .applies_to(s.state)
                            .then(|| (s.run_id.clone(), r.commands.clone()))
                    })
                    .collect()
            } else {
                let run = select_run(&runs.entries, target)?;
                let s = run.status.borrow();
                if !action.applies_to(s.state) {
                    return Err(error(
                        "invalid_strategy_state",
                        format!("Strategy run {} is {}", s.run_id, s.state.as_str()),
                    ));
                }
                vec![(s.run_id.clone(), run.commands.clone())]
            }
        };
        if targets.is_empty() {
            return Ok(Vec::new());
        }
        if targets.len() == 1 {
            let (_, tx) = targets.into_iter().next().unwrap();
            return Ok(vec![send_control(tx, action).await?]);
        }
        let total = targets.len();
        let results = join_all(
            targets
                .into_iter()
                .map(|(id, tx)| async move { (id, send_control(tx, action).await) }),
        )
        .await;
        let (mut confirmed, mut failed) = (Vec::new(), Vec::new());
        for (id, res) in results {
            match res {
                Ok(s) => confirmed.push(s),
                Err(e) => failed.push(format!("{id}: {}", e.message)),
            }
        }
        if !failed.is_empty() {
            return Err(error(
                "strategy_control_incomplete",
                format!(
                    "Confirmed {} of {total} strategy controls; failed: {}",
                    confirmed.len(),
                    failed.join("; ")
                ),
            ));
        }
        Ok(confirmed)
    }
}

fn finish_run(runs: Weak<RefCell<RunRegistry>>, task: &RunTask, outcome: io::Result<()>) {
    // Also covers early startup returns, emergency wake and forced abort.
    task.close_controls();
    let (run, status) = (&task.run, &task.status);
    let started = run.started;
    let response = match outcome {
        Ok(()) => {
            status.send_modify(|c| {
                c.state = StrategyState::Stopped;
                c.last_error = None;
            });
            let final_status = status.borrow().clone();
            run.record_status(&final_status);
            if let Some(runs) = runs.upgrade() {
                runs.borrow_mut().record_stop(started, &final_status, false);
            }
            Ok(final_status)
        }
        Err(failure) => {
            let message = bounded_message(&failure.to_string());
            status.send_modify(|c| {
                c.state = StrategyState::Faulted;
                c.last_error = Some(message.clone());
            });
            run.record_status(&status.borrow());
            if let Some(runs) = runs.upgrade() {
                runs.borrow_mut().record_finish(started);
            }
            Err(error("strategy_stop_failed", message))
        }
    };
    for reply in task.stop_replies.take() {
        let _ = reply.send(response.clone());
    }
}

#[async_trait::async_trait(?Send)]
impl velod::nuke_manager::EmergencyStopParticipant for VeloStrategySupervisor {
    fn participant_name(&self) -> &'static str {
        "strategies"
    }

    async fn freeze_and_cancel_pending(&self) -> velod::nuke_manager::EmergencyFreezeSummary {
        let frozen_ids = self.runs.borrow_mut().freeze();
        velod::nuke_manager::EmergencyFreezeSummary {
            participant: self.participant_name().to_owned(),
            frozen_count: frozen_ids.len(),
            frozen_ids,
            ..Default::default()
        }
    }
}

fn coerce_params(
    params: &[ParamAssignment],
    schema: &BTreeMap<String, StrategyParamSpec>,
) -> BTreeMap<String, Value> {
    params
        .iter()
        .map(|p| {
            (
                p.key.clone(),
                coerce_param_value(&p.value, schema.get(&p.key).map(|s| s.param_type)),
            )
        })
        .collect()
}

fn coerce_param_value(raw: &str, expected: Option<StrategyParamType>) -> Value {
    match expected {
        Some(StrategyParamType::String | StrategyParamType::Decimal) => {
            Value::String(raw.to_owned())
        }
        Some(StrategyParamType::Boolean) => match raw {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => Value::String(raw.to_owned()),
        },
        Some(StrategyParamType::Integer) => raw
            .parse::<i64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(raw.to_owned())),
        Some(StrategyParamType::Number) | None => match raw {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => raw
                .parse::<i64>()
                .map(Value::from)
                .or_else(|_| {
                    raw.parse::<f64>()
                        .ok()
                        .filter(|n| n.is_finite())
                        .and_then(serde_json::Number::from_f64)
                        .map(Value::Number)
                        .ok_or(())
                })
                .unwrap_or_else(|_| Value::String(raw.to_owned())),
        },
    }
}
