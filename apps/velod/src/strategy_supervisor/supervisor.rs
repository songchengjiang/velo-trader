use std::{
    collections::BTreeMap,
    env, io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{Arc, atomic::AtomicU64},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::future::join_all;
use nautilus_model::{
    data::BarType,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    dsl::{Launch, StrategyArgValue, StrategyCommand, StrategyParameter},
    protocol::{CommandError, RegisteredStrategyCommand, StrategyCommandExecution},
    strategy::{STRATEGY_STOP_TIMEOUT, StrategyState, StrategyStatus},
    strategy_workspace::valid_strategy_name,
};
use velo_engine_core::{
    backtest_strategy_core::bounded_message,
    strategy_staging::{StagedStrategy, resolve_start_workdir, stage_source},
};
use velod::{bridge::BridgeTelemetry, paper_sim::parse_candle_bar_type};

use super::{
    CALLBACK_TIMEOUT, CONTROL_TIMEOUT,
    backtest_handler::SubprocessBacktestStepHandler,
    live_loop::supervise_async,
    process::{WireHostHandshake, kill_child, strategy_host_executable},
    registry::{
        Control, ControlAction, ControlReply, ManagedRun, RunRegistry, SupervisorBackend,
        apply_bridge_drops, error, instrument_required, is_active, looks_like_run_id,
        matches_target, select_run, send_control, summarize_runs,
    },
};

/// Unified Nautilus-native TS strategy supervisor.
pub struct VeloStrategySupervisor {
    pub(super) backend: SupervisorBackend,
    pub(super) runs: Rc<Mutex<RunRegistry>>,
}

impl VeloStrategySupervisor {
    pub fn new(backend: SupervisorBackend) -> Self {
        Self {
            backend,
            runs: Rc::new(Mutex::new(RunRegistry::default())),
        }
    }

    /// Returns `true` if any strategy run is non-terminal (`Starting`, `Running`, `Paused`,
    /// stopping/cleaning up) or if a strategy handover is in progress.
    pub async fn has_active_runs(&self) -> bool {
        let runs = self.runs.lock().await;
        if !runs.active_handovers.is_empty() || !runs.pending_replay_starts.is_empty() {
            return true;
        }
        runs.entries.iter().any(|run| {
            let state = run.status.borrow().state;
            is_active(state) || run.supervisor.as_ref().is_some_and(|h| !h.is_finished())
        })
    }

    #[cfg(test)]
    pub(crate) async fn insert_test_run_for_hot_swap(&self, run_id: &str, state: StrategyState) {
        let (status_tx, status_rx) = watch::channel(StrategyStatus {
            name: "test_strat".into(),
            instrument_id: None,
            candle_interval: None,
            run_id: run_id.to_owned(),
            version: "v1".into(),
            state,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            last_error: None,
            recent_logs: Vec::new(),
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            param_version: 1,
            commands: Vec::new(),
            run_epoch: 1,
        });
        // Keep sender alive in a leaked/parked task only if active; dropping immediately still keeps
        // latest value in `status_rx.borrow()`.
        drop(status_tx);
        let (cmd_tx, _cmd_rx) = mpsc::channel(1);
        let mut runs = self.runs.lock().await;
        runs.last_started += 1;
        let started = runs.last_started;
        runs.entries.push_back(ManagedRun {
            started,
            candle_interval: None,
            workdir: None,
            epoch_gate: Arc::new(AtomicU64::new(1)),
            status: status_rx,
            telemetry: None,
            commands: cmd_tx,
            shutdown: None,
            supervisor: None,
        });
    }

    pub async fn shutdown(&self) {
        let (entries, pending_replays) = {
            let mut runs = self.runs.lock().await;
            runs.closing = true;
            (
                std::mem::take(&mut runs.entries),
                std::mem::take(&mut runs.pending_replay_starts),
            )
        };
        let mut pending_done = Vec::with_capacity(pending_replays.len());
        for (_, pending) in pending_replays {
            pending.cancel.cancel();
            pending_done.push(pending.done);
        }
        let mut supervisors = Vec::new();
        for mut run in entries {
            if let Some(tx) = run.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(handle) = run.supervisor.take() {
                supervisors.push(handle);
            }
        }
        if timeout(
            STRATEGY_STOP_TIMEOUT + CALLBACK_TIMEOUT,
            join_all(supervisors.iter_mut()),
        )
        .await
        .is_err()
        {
            for supervisor in supervisors {
                supervisor.abort();
            }
        }
        if !pending_done.is_empty() {
            let _ = timeout(
                CALLBACK_TIMEOUT + Duration::from_secs(1),
                join_all(pending_done),
            )
            .await;
        }
    }

    pub async fn handle(
        &self,
        command: &StrategyCommand,
        explicit_instrument: Option<&str>,
        _session_instrument: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<Vec<StrategyStatus>, CommandError> {
        match command {
            StrategyCommand::Status { target } => {
                let runs = self.runs.lock().await;
                if let Some(target) = target
                    && let Some(run) = runs
                        .entries
                        .iter()
                        .find(|run| run.status.borrow().run_id == *target)
                {
                    return Ok(vec![run.status_snapshot()]);
                }
                let statuses = runs
                    .entries
                    .iter()
                    .filter_map(|run| {
                        let matches = {
                            let status = run.status.borrow();
                            target
                                .as_deref()
                                .is_none_or(|target| matches_target(&status, target))
                        };
                        matches.then(|| run.status_snapshot())
                    })
                    .chain(runs.stopped.iter().filter_map(|run| {
                        let status = run.historical_status.as_ref()?;
                        target
                            .as_deref()
                            .is_none_or(|target| {
                                target == status.run_id || matches_target(status, target)
                            })
                            .then(|| status.clone())
                    }))
                    .collect();
                Ok(summarize_runs(statuses))
            }
            StrategyCommand::Start {
                launch,
                target,
                candle_interval,
            } => self
                .start_target(
                    target,
                    explicit_instrument,
                    launch,
                    candle_interval.as_deref(),
                    workdir,
                )
                .await
                .map(|status| vec![status]),
            StrategyCommand::Pause { target } => self.control(target, ControlAction::Pause).await,
            StrategyCommand::Resume { target } => self.control(target, ControlAction::Resume).await,
            StrategyCommand::Stop { target } => self.control(target, ControlAction::Stop).await,
            StrategyCommand::Set {
                target,
                parameters,
                expected_version,
            } => self
                .set_params(target, parameters, *expected_version)
                .await
                .map(|status| vec![status]),
            StrategyCommand::Commands { .. } | StrategyCommand::InvokeCommand { .. } => Err(error(
                "unsupported_strategy_control",
                "Use dedicated command discovery/invocation dispatch",
            )),
        }
    }

    /// Atomically updates hot parameters on a live or paused strategy run.
    pub async fn set_params(
        &self,
        target: &str,
        parameters: &[StrategyParameter],
        expected_version: Option<u64>,
    ) -> Result<StrategyStatus, CommandError> {
        let (tx, schema) = {
            let runs = self.runs.lock().await;
            let run = select_run(&runs.entries, target)?;
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Strategy run {} is {}; parameters can only be updated while running or paused",
                        status.run_id,
                        status.state.as_str()
                    ),
                ));
            }
            (run.commands.clone(), status.param_schema.clone())
        };

        let mut updates = BTreeMap::new();
        for param in parameters {
            let expected_ty = schema.get(&param.name).map(|spec| spec.param_type);
            updates.insert(param.name.clone(), param.value.to_json_value(expected_ty));
        }

        let (reply, completion) = oneshot::channel();
        tx.try_send(Control::UpdateParams {
            updates,
            expected_version,
            reply,
        })
        .map_err(|_| {
            error(
                "strategy_control_unavailable",
                "The strategy is stopped or processing too many controls. Run 'strat status'.",
            )
        })?;
        timeout(CONTROL_TIMEOUT, completion)
            .await
            .map_err(|_| {
                error(
                    "strategy_control_timeout",
                    "The strategy did not confirm the parameter update in time.",
                )
            })?
            .map_err(|_| {
                error(
                    "strategy_control_unavailable",
                    "The strategy stopped before confirming the parameter update.",
                )
            })?
    }

    /// Lists custom commands registered by active strategy instances.
    pub async fn list_commands(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<RegisteredStrategyCommand>, CommandError> {
        let runs = self.runs.lock().await;
        let mut out = Vec::new();
        for run in &runs.entries {
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                continue;
            }
            if let Some(t) = target
                && !matches_target(&status, t)
            {
                continue;
            }
            for cmd in &status.commands {
                out.push(RegisteredStrategyCommand {
                    run_id: status.run_id.clone(),
                    strategy: status.name.clone(),
                    version: status.version.clone(),
                    command: cmd.clone(),
                });
            }
        }
        Ok(out)
    }

    /// Invokes a registered custom command explicitly on `target` (`run_id` or unique strategy name).
    pub async fn invoke_command(
        &self,
        target: &str,
        command: &str,
        raw_args: &BTreeMap<String, StrategyArgValue>,
        expected_version: Option<&str>,
    ) -> Result<StrategyCommandExecution, CommandError> {
        let (tx, cmd_spec, allow_trades) = {
            let runs = self.runs.lock().await;
            let run = select_run(&runs.entries, target)?;
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Strategy run {} is {}; commands can only run while running or paused",
                        status.run_id,
                        status.state.as_str()
                    ),
                ));
            }
            if let Some(expected) = expected_version
                && status.version != expected
            {
                return Err(error(
                    "strategy_version_mismatch",
                    format!(
                        "Strategy run {} has version {}, expected {expected}",
                        status.run_id, status.version
                    ),
                ));
            }
            let cmd_spec = status
                .commands
                .iter()
                .find(|c| c.name == command)
                .cloned()
                .ok_or_else(|| {
                    error(
                        "unknown_strategy_command",
                        format!(
                            "Strategy run {} ({}) does not register command {:?}",
                            status.run_id, status.name, command
                        ),
                    )
                })?;
            let allow_trades =
                status.state == StrategyState::Running && self.backend.trades_enabled();
            (run.commands.clone(), cmd_spec, allow_trades)
        };

        let mut args = BTreeMap::new();
        for (key, val) in raw_args {
            let expected_ty = cmd_spec.args.get(key).map(|a| a.arg_type);
            args.insert(key.clone(), val.to_json_value(expected_ty));
        }

        let (reply, completion) = oneshot::channel();
        tx.try_send(Control::InvokeCommand {
            command: command.to_owned(),
            args,
            allow_trades,
            reply,
        })
        .map_err(|_| {
            error(
                "strategy_control_unavailable",
                "The strategy is stopped or processing too many controls. Run 'strat status'.",
            )
        })?;
        timeout(CONTROL_TIMEOUT, completion)
            .await
            .map_err(|_| {
                error(
                    "strategy_control_timeout",
                    "The strategy custom command timed out.",
                )
            })?
            .map_err(|_| {
                error(
                    "strategy_control_unavailable",
                    "The strategy stopped before completing the custom command.",
                )
            })?
    }

    /// Invokes a custom strategy command via direct CLI shorthand (`<command> [key=value ...]`).
    pub async fn invoke_shorthand_command(
        &self,
        command: &str,
        raw_args: &BTreeMap<String, StrategyArgValue>,
    ) -> Result<StrategyCommandExecution, CommandError> {
        let matching: Vec<(String, String)> = {
            let runs = self.runs.lock().await;
            runs.entries
                .iter()
                .filter_map(|run| {
                    let status = run.status.borrow();
                    if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                        return None;
                    }
                    status
                        .commands
                        .iter()
                        .any(|c| c.name == command)
                        .then(|| (status.run_id.clone(), status.name.clone()))
                })
                .collect()
        };

        match matching.as_slice() {
            [] => Err(error(
                "unknown_action",
                format!("Unknown command {command:?}"),
            )),
            [(run_id, _)] => self.invoke_command(run_id, command, raw_args, None).await,
            many => {
                let candidates = many
                    .iter()
                    .map(|(id, name)| format!("{name} ({id})"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(error(
                    "strategy_command_ambiguous",
                    format!(
                        "Command {command:?} is registered by multiple active strategies: {candidates}. Specify a target with 'strat cmd <run-id> {command}'."
                    ),
                ))
            }
        }
    }

    async fn start_target(
        &self,
        target: &str,
        explicit_instrument: Option<&str>,
        launch: &Launch,
        candle_interval: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<StrategyStatus, CommandError> {
        self.check_binding(launch)?;
        let previous = {
            let runs = self.runs.lock().await;
            runs.entries
                .iter()
                .find_map(|run| {
                    let status = run.status.borrow();
                    (status.run_id == target).then(|| {
                        (
                            status.name.clone(),
                            status.instrument_id,
                            status.state,
                            run.candle_interval.clone(),
                            run.workdir.clone(),
                        )
                    })
                })
                .or_else(|| {
                    runs.stopped
                        .iter()
                        .find(|run| run.run_id == target)
                        .map(|run| {
                            (
                                run.name.clone(),
                                run.instrument_id,
                                StrategyState::Stopped,
                                run.candle_interval.clone(),
                                run.workdir.clone(),
                            )
                        })
                })
        };

        if let Some((name, instrument, state, previous_interval, previous_workdir)) = previous {
            if is_active(state) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Strategy run {target} is {}. Stop it before restarting by Run ID.",
                        state.as_str()
                    ),
                ));
            }
            let instrument = self.resolve_target(explicit_instrument, instrument)?;
            let interval = candle_interval.or(previous_interval.as_deref());
            let start_workdir = previous_workdir.or_else(|| workdir.map(Path::to_path_buf));
            return self
                .start(&name, instrument, interval, start_workdir, launch)
                .await;
        }

        if looks_like_run_id(target) {
            return Err(error(
                "strategy_not_found",
                format!("No strategy run matches {target}"),
            ));
        }

        self.start(
            target,
            self.resolve_target(explicit_instrument, None)?,
            candle_interval,
            workdir.map(Path::to_path_buf),
            launch,
        )
        .await
    }

    pub(super) fn resolve_target(
        &self,
        explicit: Option<&str>,
        bound: Option<InstrumentId>,
    ) -> Result<InstrumentAny, CommandError> {
        if let Some(symbol) = explicit {
            return self.resolve_instrument(symbol);
        }
        let id = bound.ok_or_else(instrument_required)?;
        if let SupervisorBackend::Backtest { jobs, .. } = &self.backend {
            return jobs.resolve_bound(id);
        }
        self.resolve_instrument(&id.to_string())
    }

    pub(super) fn resolve_instrument(&self, selector: &str) -> Result<InstrumentAny, CommandError> {
        match &self.backend {
            SupervisorBackend::OfflineUnavailable(env) => Err(error(
                "strategy_market_data_unavailable",
                format!(
                    "Start velod without --offline to run strategies with live {env} market data"
                ),
            )),
            SupervisorBackend::OfflinePaperFixture => {
                let inst = crate::command::instrument()?;
                let upper = selector.trim().to_ascii_uppercase();
                if inst.raw_symbol().as_str().eq_ignore_ascii_case(&upper)
                    || inst.id().to_string().eq_ignore_ascii_case(selector.trim())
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
            SupervisorBackend::Backtest { jobs, .. } => jobs.resolve_instrument(selector),
        }
    }

    pub(super) fn check_binding(&self, launch: &Launch) -> Result<(), CommandError> {
        if launch.roles.is_empty() {
            return Ok(());
        }
        let mut seen = std::collections::BTreeSet::new();
        for (_, symbol) in &launch.roles {
            if !seen.insert(self.resolve_instrument(symbol)?.id()) {
                return Err(error("invalid_binding", "duplicate role target"));
            }
        }
        Err(error(
            "unsupported_binding",
            "multi-role execution requires P0-3b",
        ))
    }

    pub(super) fn validate_launch(
        &self,
        launch: &Launch,
        probe: &mut WireHostHandshake,
        id: nautilus_model::identifiers::InstrumentId,
        bar: Option<BarType>,
    ) -> Result<(), CommandError> {
        if !launch.params.is_empty() {
            let updates = launch
                .params
                .iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.to_json_value(probe.param_schema.get(k).map(|spec| spec.param_type)),
                    )
                })
                .collect();
            probe.initial_params = velo_command::strategy::validate_param_updates(
                &probe.param_schema,
                &probe.initial_params,
                &updates,
            )
            .map_err(|e| error("invalid_strategy_parameters", e))?;
        }
        if let SupervisorBackend::Backtest { jobs, .. } = &self.backend {
            let mut bars: Vec<_> = bar.into_iter().collect();
            for timeframe in &probe.indicators.timeframes {
                bars.push(parse_candle_bar_type(id, timeframe)?);
            }
            if (probe.indicators.inputs.bar || probe.callbacks.bar) && bar.is_none() {
                return Err(error(
                    "strategy_load_failed",
                    "Specify candle <interval> for bar callbacks",
                ));
            }
            jobs.check_subscription(&velod::bridge::BridgeSubscriptions {
                instrument_id: id,
                quotes: true,
                book_deltas: true,
                trades: probe.callbacks.trade || probe.indicators.inputs.trade,
                bar_types: bars,
            })?;
        }
        Ok(())
    }

    async fn start(
        &self,
        target: &str,
        instrument: InstrumentAny,
        candle_interval: Option<&str>,
        workdir: Option<PathBuf>,
        launch: &Launch,
    ) -> Result<StrategyStatus, CommandError> {
        let instrument_id = instrument.id();

        if matches!(&self.backend,SupervisorBackend::Backtest{jobs,..} if !jobs.has_catalog())
            && candle_interval.is_some()
        {
            return Err(error(
                "unsupported_replay_market",
                "Historical L2 backtest/replay has no candle input",
            ));
        }

        let bar_type = candle_interval
            .map(|interval| parse_candle_bar_type(instrument_id, interval))
            .transpose()?;

        let name = target.strip_suffix(".ts").unwrap_or(target);
        if !valid_strategy_name(name) {
            return Err(error(
                "invalid_strategy_name",
                "Enter a strategy name from the local strategy directory",
            ));
        }

        let strategy_name = name.to_owned();
        let (staged, hash, resolved_workdir) = tokio::task::spawn_blocking(move || {
            let wd = workdir.as_deref().map(resolve_start_workdir).transpose()?;
            let (staged, hash) =
                stage_source(&strategy_name, wd.as_deref()).map_err(|failure| {
                    error(
                        "strategy_load_failed",
                        format!("Could not load {strategy_name}.ts: {failure}"),
                    )
                })?;
            Ok::<_, CommandError>((staged, hash, wd))
        })
        .await
        .map_err(|failure| error("strategy_load_failed", failure.to_string()))??;

        let daemon = env::current_exe()
            .map_err(|failure| error("strategy_host_unavailable", failure.to_string()))?;
        let host_bin = strategy_host_executable(&daemon)?;
        let run_epoch = self.runs.lock().await.current_epoch(instrument_id);

        let probe = if !launch.params.is_empty()
            || matches!(&self.backend,SupervisorBackend::Backtest{jobs,..} if jobs.has_catalog())
        {
            let mut probe = super::process::spawn_and_handshake(
                &host_bin,
                self.backend.environment(),
                staged.source.path(),
                staged.indicators.as_ref().map(|d| d.path()),
                self.backend.pending_trade_limit(),
                None,
            )
            .await
            .map_err(|e| error("strategy_load_failed", e.to_string()))?;
            if let Err(e) = self.validate_launch(launch, &mut probe, instrument_id, bar_type) {
                kill_child(&mut probe.child).await;
                return Err(e);
            }
            Some(probe)
        } else {
            None
        };
        self.start_staged(
            name,
            instrument,
            candle_interval,
            bar_type,
            staged,
            hash,
            resolved_workdir,
            host_bin,
            probe,
            run_epoch,
            None,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn start_staged(
        &self,
        name: &str,
        instrument: InstrumentAny,
        candle_interval: Option<&str>,
        bar_type: Option<BarType>,
        staged: StagedStrategy,
        hash: String,
        resolved_workdir: Option<PathBuf>,
        host_bin: PathBuf,
        mut pre_handshake: Option<WireHostHandshake>,
        run_epoch: u64,
        deadline: Option<Instant>,
    ) -> Result<StrategyStatus, CommandError> {
        let instrument_id = instrument.id();
        let started_res = {
            let mut runs = match deadline {
                Some(dl) => match timeout_at(dl, self.runs.lock()).await {
                    Ok(guard) => guard,
                    Err(_) => {
                        if let Some(mut probe) = pre_handshake.take() {
                            kill_child(&mut probe.child).await;
                        }
                        return Err(error(
                            "handover_timeout",
                            "Timed out waiting for strategy registry lock to start target strategy",
                        ));
                    }
                },
                None => self.runs.lock().await,
            };
            if runs.closing {
                Err(error(
                    "strategy_control_unavailable",
                    "The service is shutting down",
                ))
            } else {
                match SystemTime::now().duration_since(UNIX_EPOCH) {
                    Ok(dur) => {
                        let now_ns = dur.as_nanos();
                        runs.last_started = now_ns.max(runs.last_started.saturating_add(1));
                        let started = runs.last_started;
                        let run_id = format!("{}-{started}", std::process::id());
                        Ok((started, run_id))
                    }
                    Err(failure) => Err(error("strategy_clock_failed", failure.to_string())),
                }
            }
        };
        let (started, run_id) = match started_res {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(mut probe) = pre_handshake.take() {
                    kill_child(&mut probe.child).await;
                }
                return Err(err);
            }
        };

        let initial = StrategyStatus {
            name: name.to_owned(),
            instrument_id: Some(instrument_id),
            run_id: run_id.clone(),
            version: hash,
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: candle_interval.map(str::to_owned),
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: pre_handshake
                .as_ref()
                .map(|h| h.initial_params.clone())
                .unwrap_or_default(),
            param_schema: pre_handshake
                .as_ref()
                .map(|h| h.param_schema.clone())
                .unwrap_or_default(),
            commands: pre_handshake
                .as_ref()
                .map(|h| h.commands.clone())
                .unwrap_or_default(),
            run_epoch,
        };
        let epoch_gate = Arc::new(AtomicU64::new(run_epoch));

        match &self.backend {
            SupervisorBackend::Backtest { jobs, .. } => {
                // Pre-validation handshake used the parent Tokio runtime; terminate that probe
                // child cleanly before spawning the replay subprocess on its dedicated runtime.
                if let Some(mut probe) = pre_handshake {
                    kill_child(&mut probe.child).await;
                }
                // Replay: initialize host on a helper OS thread & mount into ReplayJobManager
                let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
                let pending_limit = self.backend.pending_trade_limit();
                let environment = self.backend.environment();
                let host_bin_clone = host_bin.clone();
                let instrument_clone = instrument.clone();
                let (replay_ctrl_tx, replay_ctrl_rx) = mpsc::unbounded_channel();

                self.start_replay_run_with_controls(
                    jobs,
                    started,
                    initial,
                    candle_interval,
                    resolved_workdir,
                    strategy_id,
                    epoch_gate,
                    Some(replay_ctrl_tx),
                    deadline,
                    move |status_tx, paused, cancel| {
                        let (handler, subscriptions) =
                            SubprocessBacktestStepHandler::spawn_and_start_with_controls(
                                &host_bin_clone,
                                environment,
                                staged,
                                strategy_id,
                                instrument_clone,
                                pending_limit,
                                status_tx,
                                paused,
                                Some(cancel),
                                Some(replay_ctrl_rx),
                            )?;
                        Ok((Box::new(handler), subscriptions))
                    },
                )
                .await
            }
            SupervisorBackend::Live { .. } | SupervisorBackend::OfflinePaperFixture => {
                let (status_tx, status_rx) = watch::channel(initial.clone());
                let (commands, cmd_rx) = mpsc::channel(8);
                let (shutdown_tx, shutdown_rx) = oneshot::channel();
                let backend = self.backend.clone();
                let runs_weak = Rc::downgrade(&self.runs);
                let epoch_gate_run = Arc::clone(&epoch_gate);
                let telemetry = BridgeTelemetry::default();
                let supervisor_telemetry = telemetry.clone();

                let supervisor = tokio::task::spawn_local(async move {
                    let outcome = supervise_async(
                        host_bin,
                        staged,
                        instrument,
                        bar_type,
                        backend,
                        run_id,
                        run_epoch,
                        epoch_gate_run,
                        supervisor_telemetry.clone(),
                        pre_handshake,
                        &status_tx,
                        cmd_rx,
                        shutdown_rx,
                    )
                    .await;
                    status_tx.send_modify(|current| {
                        apply_bridge_drops(current, &supervisor_telemetry);
                    });
                    finish_run(runs_weak, started, status_tx, outcome, false).await;
                });

                self.runs.lock().await.entries.push_front(ManagedRun {
                    started,
                    candle_interval: candle_interval.map(str::to_owned),
                    workdir: resolved_workdir,
                    epoch_gate,
                    status: status_rx,
                    telemetry: Some(telemetry),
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
            let runs = self.runs.lock().await;
            if target == "*" {
                runs.entries
                    .iter()
                    .filter_map(|run| {
                        let status = run.status.borrow();
                        action
                            .applies_to(status.state)
                            .then(|| (status.run_id.clone(), run.commands.clone()))
                    })
                    .collect()
            } else {
                let run = select_run(&runs.entries, target)?;
                let status = run.status.borrow();
                if !action.applies_to(status.state) {
                    return Err(error(
                        "invalid_strategy_state",
                        format!(
                            "Strategy run {} is {}",
                            status.run_id,
                            status.state.as_str()
                        ),
                    ));
                }
                vec![(status.run_id.clone(), run.commands.clone())]
            }
        };

        if targets.is_empty() {
            return Ok(Vec::new());
        }

        if targets.len() == 1 {
            let (_, tx) = targets.into_iter().next().unwrap();
            let status = send_control(tx, action).await?;
            return Ok(vec![status]);
        }

        let total = targets.len();
        let results = join_all(
            targets
                .into_iter()
                .map(|(id, tx)| async move { (id, send_control(tx, action).await) }),
        )
        .await;
        let mut confirmed = Vec::new();
        let mut failed = Vec::new();
        for (id, res) in results {
            match res {
                Ok(status) => confirmed.push(status),
                Err(err) => failed.push(format!("{id}: {}", err.message)),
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

async fn finish_run(
    runs: std::rc::Weak<Mutex<RunRegistry>>,
    started: u128,
    status: watch::Sender<StrategyStatus>,
    outcome: io::Result<Option<ControlReply>>,
    keep_status: bool,
) {
    match outcome {
        Ok(reply) => {
            status.send_modify(|current| {
                current.state = StrategyState::Stopped;
                current.last_error = None;
            });
            let final_status = status.borrow().clone();
            if let Some(runs) = runs.upgrade() {
                runs.lock()
                    .await
                    .record_stop(started, &final_status, keep_status);
            }
            if let Some(reply) = reply {
                let _ = reply.send(Ok(final_status));
            }
        }
        Err(failure) => {
            status.send_modify(|current| {
                current.state = StrategyState::Faulted;
                current.last_error = Some(bounded_message(&failure.to_string()));
            });
            if let Some(runs) = runs.upgrade() {
                runs.lock().await.record_finish(started);
            }
        }
    }
}

#[async_trait::async_trait(?Send)]
impl velod::nuke_manager::EmergencyStopParticipant for VeloStrategySupervisor {
    fn participant_name(&self) -> &'static str {
        "strategy_supervisor"
    }

    async fn freeze_and_cancel_pending(&self) -> velod::nuke_manager::EmergencyFreezeSummary {
        let mut summary = velod::nuke_manager::EmergencyFreezeSummary {
            participant: self.participant_name().to_owned(),
            ..Default::default()
        };
        let pending_replays = {
            let mut runs = self.runs.lock().await;
            std::mem::take(&mut runs.pending_replay_starts)
        };
        for (_, pending) in pending_replays {
            pending.cancel.cancel();
            summary.canceled_pending_count += 1;
            let _ = timeout(CALLBACK_TIMEOUT, pending.done).await;
        }
        match self
            .handle(
                &StrategyCommand::Stop { target: "*".into() },
                None,
                None,
                None,
            )
            .await
        {
            Ok(runs) => {
                for run in runs {
                    summary.frozen_count += 1;
                    summary.frozen_ids.push(run.run_id);
                }
            }
            Err(err) if err.code == "strategy_not_found" => {}
            Err(err) => summary.errors.push(err.to_string()),
        }
        summary
    }
}
