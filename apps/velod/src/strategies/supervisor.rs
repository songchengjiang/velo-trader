use super::registry::RunTelemetry;
use super::{
    CALLBACK_TIMEOUT, CONTROL_TIMEOUT,
    driver::{ReadyStrategy, spawn_logged_strategy},
    history::HistoryWriter,
    live_loop::supervise_async,
    registry::{
        Control, ControlAction, ManagedRun, RunBars, RunCounters, RunRegistry, RunTask,
        SupervisorBackend, apply_bridge_drops, apply_run_counters, error, instrument_required,
        matches_target, select_run, send_control, send_control_request, summarize_runs,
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
    strategy_bundle::{
        BundleRef, DeployStrategyPayload, DeployedArtifact, check_parity, parse_artifact_id,
    },
    strategy_project::valid_strategy_name,
};
use velo_engine_core::{strategy_staging::stage, strategy_status::bounded_message};
use velod::paper_sim::parse_candle_bar_type_with_source;

/// Unified Nautilus-native TS strategy supervisor.
pub struct VeloStrategySupervisor {
    pub(crate) audit: Option<velo_storage::audit_log::AuditLog>,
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

enum LaunchSource<'a> {
    Project(&'a BundleRef),
    Artifact(&'a str),
}

fn artifacts_root() -> Result<std::path::PathBuf, CommandError> {
    velo_command::data_dir::velo_data_dir()
        .map(|p| p.join("artifacts"))
        .map_err(|e| error("strategy_storage_failed", e.to_string()))
}

impl VeloStrategySupervisor {
    pub async fn deploy(
        &self,
        payload: &DeployStrategyPayload,
    ) -> Result<DeployedArtifact, CommandError> {
        use velo_storage::audit_log::{AuditEvent, AuditRecord};
        if self.backend.environment() == velo_command::protocol::Environment::Backtest {
            return Err(error(
                "wrong_environment",
                "Deploy requires a trading environment",
            ));
        }
        let root = artifacts_root()?;
        let payload = payload.clone();
        let artifact = tokio::task::spawn_blocking(move || {
            velo_engine_core::strategy_staging::store_deployed_artifact(
                &root,
                &payload,
                velo_command::strategy_log::now_ms(),
            )
        })
        .await
        .map_err(|e| error("strategy_storage_failed", e.to_string()))??;
        if let Some(audit) = &self.audit {
            audit.record(AuditRecord::now(AuditEvent::StrategyDeployed {
                strategy_id: artifact.name.clone(),
                artifact_id: artifact.artifact_id.clone(),
                bundle_sha256: artifact.bundle_sha256.clone(),
                tier: match artifact.tier {
                    velo_command::strategy_project::Tier::Standard => "standard",
                    velo_command::strategy_project::Tier::Extended => "extended",
                }
                .into(),
            }));
        }
        Ok(artifact)
    }

    pub fn new(backend: SupervisorBackend) -> Self {
        Self {
            backend,
            audit: None,
            runs: Rc::default(),
        }
    }

    pub async fn with_history(backend: SupervisorBackend) -> Self {
        let history = HistoryWriter::open(&backend).await;
        let dir = velo_storage::strategy_log::directory(backend.environment());
        let supervisor = Self::new(backend);
        match dir {
            Ok(dir) => supervisor.runs.borrow_mut().log_dir = Some(dir),
            Err(e) => eprintln!("velod [strategy_log_disabled]: {e}"),
        }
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
        let writers = std::mem::take(&mut self.runs.borrow_mut().writers);
        if !writers.is_empty() {
            let _ = tokio::task::spawn_blocking(move || {
                for writer in writers {
                    let _ = writer.join();
                }
            })
            .await;
        }
        let history = self.runs.borrow_mut().history.take();
        if let Some(history) = history {
            history.close().await;
        }
    }

    pub async fn handle(
        &self,
        command: &StratCmd,
        session_instrument: Option<&str>,
        project_scoped: bool,
    ) -> Result<Vec<StrategyStatus>, CommandError> {
        // A project name can itself look like a run id. Never resolve it as an explicit id.
        if project_scoped {
            let target = match command {
                StratCmd::Status {
                    target: Some(name), ..
                } => {
                    let runs = self.runs.borrow();
                    let all = runs.entries.iter().map(|r| r.status_snapshot()).chain(
                        runs.stopped
                            .iter()
                            .filter_map(|r| r.historical_status.clone()),
                    );
                    return Ok(summarize_runs(all.filter(|s| s.name == *name).collect()));
                }
                StratCmd::Pause { target }
                | StratCmd::Resume { target }
                | StratCmd::Stop { target }
                | StratCmd::Set { target, .. } => target,
                _ => {
                    return Err(error(
                        "invalid_strategy_target",
                        "expected a scoped command",
                    ));
                }
            };
            let id = {
                let runs = self.runs.borrow();
                let run =
                    super::registry::active_by_name(&runs.entries, target)?.ok_or_else(|| {
                        error("strategy_not_found", format!("No active run for {target}"))
                    })?;
                run.status.borrow().run_id.clone()
            };
            return match command {
                StratCmd::Pause { .. } => self.control(&id, ControlAction::Pause).await,
                StratCmd::Resume { .. } => self.control(&id, ControlAction::Resume).await,
                StratCmd::Stop { .. } => self.control(&id, ControlAction::Stop).await,
                StratCmd::Set { params, .. } => {
                    self.set_params(&id, params, None).await.map(|s| vec![s])
                }
                _ => unreachable!("scoped command checked above"),
            };
        }
        match command {
            StratCmd::Deploy { .. } | StratCmd::Logs { .. } => Err(error(
                "invalid_strategy_target",
                "use the log query handler",
            )),
            StratCmd::List => self.status_list(None).await,
            StratCmd::Status { target, .. } => self.status_list(target.as_deref()).await,
            StratCmd::Start {
                name,
                bundle,
                prebuilt: _,
                artifact,
                expected_engine_parity_version,
                expected_ipc_schema_version,
                expected_sdk_sha256,
                decision_log,
                decision_sample,
                log_level,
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
                if *decision_sample == 0 {
                    return Err(error("invalid_input", "decision-sample must be positive"));
                }
                check_parity(
                    expected_ipc_schema_version.unwrap_or_default(),
                    expected_engine_parity_version.unwrap_or_default(),
                    velo_command::sdk_assets::SDK_VERSION,
                    expected_sdk_sha256.as_deref().unwrap_or_default(),
                )?;
                let bars = RunBars {
                    decision: (*decision_log, *decision_sample),
                    log_level: *log_level,
                    candle: candle.clone(),
                    source: *bar_source,
                };
                let reference = match (bundle.as_deref(), artifact.as_deref()) {
                    (Some(b), None) if b.name == *name => LaunchSource::Project(b),
                    (None, Some(id)) if parse_artifact_id(id).is_ok_and(|(n, _)| n == name) => {
                        LaunchSource::Artifact(id)
                    }
                    _ => {
                        return Err(error(
                            "invalid_strategy_project",
                            "Expected one verified bundle or deployed NAME@SHA256",
                        ));
                    }
                };
                self.start_target(name, explicit, bind, params, bars, reference)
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
        reference: LaunchSource<'_>,
    ) -> Result<StrategyStatus, CommandError> {
        let resolved_bind = self.resolve_bindings(bind)?;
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
                vec![
                    self.resolve_instrument(explicit_instrument.ok_or_else(instrument_required)?)?,
                ],
                Vec::new(),
            )
        };
        self.start(target, instruments, roles, bars, reference, params)
            .await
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
        let plan = velo_strategy_step::RolePlan::compile(&probe.indicators, &role_map)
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
        reference: LaunchSource<'_>,
        params: &[ParamAssignment],
    ) -> Result<StrategyStatus, CommandError> {
        let instrument_id = instruments[0].id();
        let bar_source = bars.source.unwrap_or_default();
        let bar_type = bars
            .candle
            .as_deref()
            .map(|iv| parse_candle_bar_type_with_source(instrument_id, iv, bar_source))
            .transpose()?;
        let name = target;
        if !valid_strategy_name(name) {
            return Err(error("invalid_strategy_name", "Invalid project name"));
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
        let logs = super::logs::RunLog::new(run.id.clone(), name.into(), bars.log_level);
        if bars.decision.0 != velo_command::strategy_log::DecisionLogMode::Off {
            let _ = logs.decision.set(bars.decision);
        }
        let _ = run.logs.set(logs.clone());
        let (run_epoch, started) = (run.generation, run.started);
        let prepare = async {
            let (staged, hash, defaults) = match reference {
                LaunchSource::Project(reference) => {
                    let reference = reference.clone();
                    let hash = reference.expected_sha256.clone();
                    let staged = tokio::task::spawn_blocking(move || stage(&reference))
                        .await
                        .map_err(|e| error("strategy_load_failed", e.to_string()))?
                        .map_err(|e| {
                            error(
                                if e.starts_with("bundle_hash_mismatch") {
                                    "bundle_hash_mismatch"
                                } else {
                                    "strategy_load_failed"
                                },
                                e,
                            )
                        })?;
                    (staged, hash, BTreeMap::new())
                }
                LaunchSource::Artifact(id) => {
                    let id = id.to_owned();
                    let root = artifacts_root()?;
                    let (staged, meta) = tokio::task::spawn_blocking(move || {
                        velo_engine_core::strategy_staging::stage_deployed_artifact(&root, &id)
                    })
                    .await
                    .map_err(|e| error("strategy_load_failed", e.to_string()))??;
                    (staged, meta.artifact.bundle_sha256, meta.params_snapshot)
                }
            };
            let params: Vec<_> = defaults
                .into_iter()
                .map(|(key, value)| ParamAssignment {
                    key,
                    value: match value {
                        Value::String(s) => s,
                        v => v.to_string(),
                    },
                })
                .chain(params.iter().cloned())
                .collect();
            let pre_handshake = if !params.is_empty() || !roles.is_empty() {
                let mut probe = spawn_logged_strategy(
                    staged.source.path(),
                    staged.sourcemap.as_ref().map(|d| d.path()),
                    self.backend.pending_trade_limit(),
                    &run.id,
                    run.stop.clone(),
                    run.logs.get().map(|log| log.config()).unwrap_or_default(),
                )
                .await
                .map_err(|e| error("strategy_load_failed", e.to_string()))?;
                self.validate_launch(&params, &mut probe, &instruments, &roles, bar_type)?;
                Some(probe)
            } else {
                None
            };

            Ok::<_, CommandError>((staged, hash, pre_handshake))
        };
        let (staged, hash, pre_handshake) = tokio::select! {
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
            instrument_id: Some(instrument_id.to_string()),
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
                    (RunTelemetry::default(), Arc::new(RunCounters::default()));
                let (sup_telemetry, sup_counters) = (telemetry.clone(), Arc::clone(&counters));
                {
                    let mut registry = self.runs.borrow_mut();
                    if let Some(dir) = registry.log_dir.clone() {
                        registry.writers.retain(|w| !w.is_finished());
                        match logs.persist(dir) {
                            Ok(handle) => registry.writers.push(handle),
                            Err(e) => eprintln!("velod [strategy_log_disabled]: {e}"),
                        }
                    }
                }
                logs.event("starting", None);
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
                    logs,
                    task: task_weak,
                    started,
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
