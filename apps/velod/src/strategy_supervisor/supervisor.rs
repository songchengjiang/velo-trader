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
    time::timeout,
};
use velo_command::{
    command::{BindSpec, ParamAssignment, StratCmd},
    protocol::CommandError,
    strategy::{STRATEGY_STOP_TIMEOUT, StrategyParamType, StrategyState, StrategyStatus},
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
        Control, ControlAction, ControlReply, ManagedRun, RunCounters, RunRegistry,
        SupervisorBackend, apply_bridge_drops, apply_run_counters, error, instrument_required,
        is_active, looks_like_run_id, matches_target, select_run, send_control, summarize_runs,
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
                params,
                ..
            } => self
                .start_target(
                    name,
                    symbol.as_deref().or(session_instrument),
                    bind,
                    params,
                    candle.as_deref(),
                    workdir,
                )
                .await
                .map(|status| vec![status]),
            StratCmd::Pause { target } => self.control(target, ControlAction::Pause).await,
            StratCmd::Resume { target } => self.control(target, ControlAction::Resume).await,
            StratCmd::Stop { target } => self.control(target, ControlAction::Stop).await,
            StratCmd::Set { target, params } => self
                .set_params(target, params, None)
                .await
                .map(|status| vec![status]),
        }
    }

    async fn status_list(&self, target: Option<&str>) -> Result<Vec<StrategyStatus>, CommandError> {
        let runs = self.runs.lock().await;
        if let Some(target) = target
            && let Some(run) = runs
                .entries
                .iter()
                .find(|run| run.status.borrow().run_id == target)
        {
            return Ok(vec![run.status_snapshot()]);
        }
        let statuses = runs
            .entries
            .iter()
            .filter_map(|run| {
                let matches = {
                    let status = run.status.borrow();
                    target.is_none_or(|t| matches_target(&status, t))
                };
                matches.then(|| run.status_snapshot())
            })
            .chain(runs.stopped.iter().filter_map(|run| {
                let status = run.historical_status.as_ref()?;
                target
                    .is_none_or(|t| t == status.run_id || matches_target(status, t))
                    .then(|| status.clone())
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
            let expected_ty = schema.get(&param.key).map(|spec| spec.param_type);
            updates.insert(param.key.clone(), coerce_param_value(&param.value, expected_ty));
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

    async fn start_target(
        &self,
        target: &str,
        explicit_instrument: Option<&str>,
        bind: &[BindSpec],
        params: &[ParamAssignment],
        candle_interval: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<StrategyStatus, CommandError> {
        let resolved_bind = self.resolve_bindings(bind)?;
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
            let (instruments, roles) = if !resolved_bind.is_empty() {
                split_resolved_bindings(resolved_bind)
            } else {
                (
                    vec![self.resolve_target(explicit_instrument, instrument)?],
                    Vec::new(),
                )
            };
            let interval = candle_interval.or(previous_interval.as_deref());
            let start_workdir = previous_workdir.or_else(|| workdir.map(Path::to_path_buf));
            return self
                .start(&name, instruments, roles, interval, start_workdir, params)
                .await;
        }

        if looks_like_run_id(target) {
            return Err(error(
                "strategy_not_found",
                format!("No strategy run matches {target}"),
            ));
        }

        let (instruments, roles) = if !resolved_bind.is_empty() {
            split_resolved_bindings(resolved_bind)
        } else {
            (
                vec![self.resolve_target(explicit_instrument, None)?],
                Vec::new(),
            )
        };
        self.start(
            target,
            instruments,
            roles,
            candle_interval,
            workdir.map(Path::to_path_buf),
            params,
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

    pub(super) fn resolve_bindings(
        &self,
        bind: &[BindSpec],
    ) -> Result<Vec<(String, InstrumentAny)>, CommandError> {
        if bind.is_empty() {
            return Ok(Vec::new());
        }
        let mut seen_roles = std::collections::BTreeSet::new();
        let mut seen_ids = std::collections::BTreeSet::new();
        let mut resolved = Vec::with_capacity(bind.len());
        for b in bind {
            let role = b.role.trim();
            if role.is_empty() || role == "*" {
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

    pub(super) fn validate_launch(
        &self,
        params: &[ParamAssignment],
        probe: &mut WireHostHandshake,
        instruments: &[InstrumentAny],
        bar: Option<BarType>,
    ) -> Result<(), CommandError> {
        let id = instruments[0].id();
        let extra_instruments: Vec<InstrumentId> =
            instruments.iter().skip(1).map(Instrument::id).collect();
        if !params.is_empty() {
            let updates = params
                .iter()
                .map(|p| {
                    (
                        p.key.clone(),
                        coerce_param_value(
                            &p.value,
                            probe.param_schema.get(&p.key).map(|spec| spec.param_type),
                        ),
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
                extra_instruments,
                quotes: true,
                book_deltas: true,
                trades: probe.callbacks.trade || probe.indicators.inputs.trade,
                bar_types: bars,
                mark_funding: probe.callbacks.mark_funding,
                timer_ms: probe.callbacks.timer_ms,
            })?;
        }
        Ok(())
    }

    async fn start(
        &self,
        target: &str,
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
        candle_interval: Option<&str>,
        workdir: Option<PathBuf>,
        params: &[ParamAssignment],
    ) -> Result<StrategyStatus, CommandError> {
        let instrument_id = instruments[0].id();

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

        let probe = if !params.is_empty()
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
            if let Err(e) = self.validate_launch(params, &mut probe, &instruments, bar_type) {
                kill_child(&mut probe.child).await;
                return Err(e);
            }
            Some(probe)
        } else {
            None
        };
        self.start_staged(
            name,
            instruments,
            roles,
            candle_interval,
            bar_type,
            staged,
            hash,
            resolved_workdir,
            host_bin,
            probe,
            run_epoch,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn start_staged(
        &self,
        name: &str,
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
        candle_interval: Option<&str>,
        bar_type: Option<BarType>,
        staged: StagedStrategy,
        hash: String,
        resolved_workdir: Option<PathBuf>,
        host_bin: PathBuf,
        mut pre_handshake: Option<WireHostHandshake>,
        run_epoch: u64,
    ) -> Result<StrategyStatus, CommandError> {
        let instrument_id = instruments[0].id();
        let started_res = {
            let mut runs = self.runs.lock().await;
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
            conflated_quotes: 0,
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
            run_epoch,
        };
        let epoch_gate = Arc::new(AtomicU64::new(run_epoch));

        match &self.backend {
            SupervisorBackend::Backtest { jobs, .. } => {
                if let Some(mut probe) = pre_handshake {
                    kill_child(&mut probe.child).await;
                }
                let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
                let pending_limit = self.backend.pending_trade_limit();
                let environment = self.backend.environment();
                let host_bin_clone = host_bin.clone();
                let instruments_clone = instruments.clone();
                let roles_clone = roles.clone();
                let (replay_ctrl_tx, replay_ctrl_rx) = mpsc::unbounded_channel();

                self.start_replay_run_with_controls(
                    jobs,
                    started,
                    initial,
                    candle_interval,
                    resolved_workdir,
                    strategy_id,
                    Some(replay_ctrl_tx),
                    move |status_tx, paused, cancel| {
                        let (handler, subscriptions) =
                            SubprocessBacktestStepHandler::spawn_and_start_with_controls(
                                &host_bin_clone,
                                environment,
                                staged,
                                strategy_id,
                                instruments_clone,
                                roles_clone,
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
                let counters = Arc::new(RunCounters::default());
                let supervisor_counters = Arc::clone(&counters);

                let supervisor = tokio::task::spawn_local(async move {
                    let outcome = supervise_async(
                        host_bin,
                        staged,
                        instruments,
                        roles,
                        bar_type,
                        backend,
                        run_id,
                        run_epoch,
                        epoch_gate_run,
                        supervisor_telemetry.clone(),
                        Arc::clone(&supervisor_counters),
                        pre_handshake,
                        &status_tx,
                        cmd_rx,
                        shutdown_rx,
                    )
                    .await;
                    status_tx.send_modify(|current| {
                        apply_bridge_drops(current, &supervisor_telemetry);
                        apply_run_counters(current, &supervisor_counters);
                    });
                    finish_run(runs_weak, started, status_tx, outcome, false).await;
                });

                self.runs.lock().await.entries.push_front(ManagedRun {
                    started,
                    candle_interval: candle_interval.map(str::to_owned),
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
                &StratCmd::Stop { target: "*".into() },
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

fn split_resolved_bindings(
    pairs: Vec<(String, InstrumentAny)>,
) -> (Vec<InstrumentAny>, Vec<(String, InstrumentId)>) {
    let mut instruments = Vec::with_capacity(pairs.len());
    let mut roles = Vec::with_capacity(pairs.len());
    for (role, inst) in pairs {
        roles.push((role, inst.id()));
        instruments.push(inst);
    }
    (instruments, roles)
}

fn coerce_param_value(raw: &str, expected: Option<StrategyParamType>) -> serde_json::Value {
    match expected {
        Some(StrategyParamType::String | StrategyParamType::Decimal) => {
            serde_json::Value::String(raw.to_owned())
        }
        Some(StrategyParamType::Boolean) => match raw {
            "true" => serde_json::Value::Bool(true),
            "false" => serde_json::Value::Bool(false),
            _ => serde_json::Value::String(raw.to_owned()),
        },
        Some(StrategyParamType::Integer) => raw
            .parse::<i64>()
            .map(serde_json::Value::from)
            .unwrap_or_else(|_| serde_json::Value::String(raw.to_owned())),
        Some(StrategyParamType::Number) | None => {
            if raw == "true" {
                serde_json::Value::Bool(true)
            } else if raw == "false" {
                serde_json::Value::Bool(false)
            } else if let Ok(n) = raw.parse::<i64>() {
                serde_json::Value::from(n)
            } else if let Ok(n) = raw.parse::<f64>()
                && n.is_finite()
                && let Some(num) = serde_json::Number::from_f64(n)
            {
                serde_json::Value::Number(num)
            } else {
                serde_json::Value::String(raw.to_owned())
            }
        }
    }
}
