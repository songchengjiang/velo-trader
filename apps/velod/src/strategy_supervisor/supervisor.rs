use super::{
    CALLBACK_TIMEOUT, CONTROL_TIMEOUT,
    backtest_handler::SubprocessBacktestStepHandler,
    live_loop::supervise_async,
    process::{WireHostHandshake, kill_child, spawn_and_handshake, strategy_host_executable},
    registry::{
        Control, ControlAction, ControlReply, ManagedRun, RunCounters, RunRegistry,
        SupervisorBackend, apply_bridge_drops, apply_run_counters, error, instrument_required,
        is_active, looks_like_run_id, matches_target, select_run, send_control,
        send_control_request, summarize_runs,
    },
};
use futures_util::future::join_all;
use nautilus_model::{
    data::BarType,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    env, io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{Arc, atomic::AtomicU64},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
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
    backtest_strategy_core::bounded_message,
    strategy_staging::{resolve_start_workdir, stage_source},
};
use velod::{bridge::BridgeTelemetry, paper_sim::parse_candle_bar_type};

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
        let pending_done: Vec<_> = pending_replays
            .into_values()
            .map(|p| {
                p.cancel.cancel();
                p.done
            })
            .collect();
        let mut supervisors = Vec::new();
        for mut run in entries {
            if let Some(tx) = run.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(h) = run.supervisor.take() {
                supervisors.push(h);
            }
        }
        if timeout(
            STRATEGY_STOP_TIMEOUT + CALLBACK_TIMEOUT,
            join_all(supervisors.iter_mut()),
        )
        .await
        .is_err()
        {
            for s in supervisors {
                s.abort();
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
                self.start_target(name, explicit, bind, params, candle.as_deref(), workdir)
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
        let runs = self.runs.lock().await;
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
            let runs = self.runs.lock().await;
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
        candle_interval: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<StrategyStatus, CommandError> {
        let resolved_bind = self.resolve_bindings(bind)?;
        let previous = {
            let runs = self.runs.lock().await;
            runs.entries
                .iter()
                .find_map(|r| {
                    let s = r.status.borrow();
                    (s.run_id == target).then(|| {
                        (
                            s.name.clone(),
                            s.instrument_id,
                            s.state,
                            r.candle_interval.clone(),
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
                            r.candle_interval.clone(),
                            r.workdir.clone(),
                        )
                    })
                })
        };
        let (start_name, bound, prev_iv, start_wd) =
            if let Some((name, inst, state, prev_iv, prev_wd)) = previous {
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
                    prev_iv,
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
                    None,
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
            candle_interval.or(prev_iv.as_deref()),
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
        if let SupervisorBackend::Backtest { jobs, .. } = &self.backend {
            return jobs.resolve_bound(id);
        }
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
            SupervisorBackend::Backtest { jobs, .. } => jobs.resolve_instrument(selector),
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
        probe: &mut WireHostHandshake,
        instruments: &[InstrumentAny],
        roles: &[(String, InstrumentId)],
        bar: Option<BarType>,
    ) -> Result<(), CommandError> {
        let id = instruments[0].id();
        if !params.is_empty() {
            let updates = coerce_params(params, &probe.param_schema);
            probe.initial_params =
                validate_param_updates(&probe.param_schema, &probe.initial_params, &updates)
                    .map_err(|e| error("invalid_strategy_parameters", e))?;
        }
        let role_map: BTreeMap<String, InstrumentId> = roles.iter().cloned().collect();
        let plan = velo_command::binding::RolePlan::compile(&probe.indicators, &role_map)
            .map_err(|e| error("invalid_binding", e))?;
        if let Some(plan) = plan {
            if bar.is_some() {
                return Err(error(
                    "invalid_binding",
                    "Role strategies declare bars per role, not via --candle",
                ));
            }
            if let SupervisorBackend::Backtest { jobs, .. } = &self.backend {
                let ordered: Vec<InstrumentAny> = plan
                    .session
                    .instrument_table
                    .iter()
                    .map(|iid| {
                        instruments
                            .iter()
                            .find(|i| i.id() == *iid)
                            .cloned()
                            .ok_or_else(|| {
                                error("unknown_instrument", format!("Missing instrument {iid}"))
                            })
                    })
                    .collect::<Result<_, _>>()?;
                let gate = velo_engine_core::role_gate::RoleGate::new(plan, ordered);
                jobs.check_subscription(
                    &gate.bridge_subscriptions(
                        probe.callbacks.mark_funding,
                        probe.callbacks.timer_ms,
                    ),
                )?;
            }
            return Ok(());
        }
        if let SupervisorBackend::Backtest { jobs, .. } = &self.backend {
            let mut bars: Vec<_> = bar.into_iter().collect();
            for tf in &probe.indicators.timeframes {
                bars.push(parse_candle_bar_type(id, tf)?);
            }
            if (probe.indicators.inputs.bar || probe.callbacks.bar) && bar.is_none() {
                return Err(error(
                    "strategy_load_failed",
                    "Specify candle <interval> for bar callbacks",
                ));
            }
            jobs.check_subscription(&velod::bridge::BridgeSubscriptions {
                instrument_id: id,
                extra_instruments: instruments.iter().skip(1).map(Instrument::id).collect(),
                quotes: true,
                book_deltas: true,
                trades: probe.callbacks.trade || probe.indicators.inputs.trade,
                bar_types: bars,
                mark_funding: probe.callbacks.mark_funding,
                timer_ms: probe.callbacks.timer_ms,
                role_gate: None,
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
        if matches!(&self.backend, SupervisorBackend::Backtest { jobs, .. } if !jobs.has_catalog())
            && candle_interval.is_some()
        {
            return Err(error(
                "unsupported_replay_market",
                "Historical L2 backtest/replay has no candle input",
            ));
        }
        let bar_type = candle_interval
            .map(|iv| parse_candle_bar_type(instrument_id, iv))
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

        let daemon =
            env::current_exe().map_err(|e| error("strategy_host_unavailable", e.to_string()))?;
        let host_bin = strategy_host_executable(&daemon)?;
        let run_epoch = self.runs.lock().await.current_epoch(instrument_id);

        let needs_probe = !params.is_empty()
            || !roles.is_empty()
            || matches!(&self.backend, SupervisorBackend::Backtest { jobs, .. } if jobs.has_catalog());
        let is_backtest = matches!(&self.backend, SupervisorBackend::Backtest { .. });
        let (mut pre_handshake, mut pre_backtest): (
            Option<WireHostHandshake>,
            Option<(tokio::runtime::Runtime, WireHostHandshake)>,
        ) = if needs_probe && is_backtest {
            let (bin, env, src, inds, limit) = (
                host_bin.clone(),
                self.backend.environment(),
                staged.source.path().to_path_buf(),
                staged.indicators.as_ref().map(|d| d.path().to_path_buf()),
                self.backend.pending_trade_limit(),
            );
            let (rt, mut probe) = tokio::task::spawn_blocking(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                let h = rt.block_on(spawn_and_handshake(
                    &bin,
                    env,
                    &src,
                    inds.as_deref(),
                    limit,
                    None,
                ))?;
                Ok::<_, io::Error>((rt, h))
            })
            .await
            .map_err(|e| error("strategy_load_failed", e.to_string()))?
            .map_err(|e| error("strategy_load_failed", e.to_string()))?;
            if let Err(e) = self.validate_launch(params, &mut probe, &instruments, &roles, bar_type)
            {
                let _ = tokio::task::spawn_blocking(move || {
                    drop(probe.reader);
                    drop(probe.writer);
                    rt.block_on(kill_child(&mut probe.child));
                })
                .await;
                return Err(e);
            }
            (None, Some((rt, probe)))
        } else if needs_probe {
            let mut probe = spawn_and_handshake(
                &host_bin,
                self.backend.environment(),
                staged.source.path(),
                staged.indicators.as_ref().map(|d| d.path()),
                self.backend.pending_trade_limit(),
                None,
            )
            .await
            .map_err(|e| error("strategy_load_failed", e.to_string()))?;
            if let Err(e) = self.validate_launch(params, &mut probe, &instruments, &roles, bar_type)
            {
                kill_child(&mut probe.child).await;
                return Err(e);
            }
            (Some(probe), None)
        } else {
            (None, None)
        };

        let started_res = {
            let mut runs = self.runs.lock().await;
            if runs.closing {
                Err(error(
                    "strategy_control_unavailable",
                    "The service is shutting down",
                ))
            } else {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|dur| {
                        runs.last_started = dur.as_nanos().max(runs.last_started.saturating_add(1));
                        let started = runs.last_started;
                        (started, format!("{}-{started}", std::process::id()))
                    })
                    .map_err(|e| error("strategy_clock_failed", e.to_string()))
            }
        };
        let (started, run_id) = match started_res {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(mut probe) = pre_handshake.take() {
                    kill_child(&mut probe.child).await;
                }
                if let Some((rt, mut probe)) = pre_backtest.take() {
                    let _ = tokio::task::spawn_blocking(move || {
                        drop(probe.reader);
                        drop(probe.writer);
                        rt.block_on(kill_child(&mut probe.child));
                    })
                    .await;
                }
                return Err(err);
            }
        };

        let probed_ref = pre_handshake
            .as_ref()
            .or_else(|| pre_backtest.as_ref().map(|(_, h)| h));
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
            params: probed_ref
                .map(|h| h.initial_params.clone())
                .unwrap_or_default(),
            param_schema: probed_ref
                .map(|h| h.param_schema.clone())
                .unwrap_or_default(),
            run_epoch,
        };

        match &self.backend {
            SupervisorBackend::Backtest { jobs, .. } => {
                let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
                let (pending_limit, environment) = (
                    self.backend.pending_trade_limit(),
                    self.backend.environment(),
                );
                let market_resolver = jobs.market_resolver();
                let risk_gate = Some(jobs.risk_gate());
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
                        let (handler, subs) =
                            SubprocessBacktestStepHandler::spawn_and_start_with_controls(
                                &host_bin,
                                environment,
                                staged,
                                strategy_id,
                                instruments,
                                roles,
                                market_resolver,
                                risk_gate,
                                pending_limit,
                                pre_backtest,
                                status_tx,
                                paused,
                                Some(cancel),
                                Some(replay_ctrl_rx),
                            )?;
                        Ok((Box::new(handler), subs))
                    },
                )
                .await
            }
            SupervisorBackend::Live { .. } | SupervisorBackend::OfflinePaperFixture => {
                let (status_tx, status_rx) = watch::channel(initial.clone());
                let ((commands, cmd_rx), (shutdown_tx, shutdown_rx)) =
                    (mpsc::channel(8), oneshot::channel());
                let (backend, runs_weak, epoch_gate) = (
                    self.backend.clone(),
                    Rc::downgrade(&self.runs),
                    Arc::new(AtomicU64::new(run_epoch)),
                );
                let (telemetry, counters) =
                    (BridgeTelemetry::default(), Arc::new(RunCounters::default()));
                let (sup_telemetry, sup_counters) = (telemetry.clone(), Arc::clone(&counters));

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
                        epoch_gate,
                        sup_telemetry.clone(),
                        Arc::clone(&sup_counters),
                        pre_handshake,
                        &status_tx,
                        cmd_rx,
                        shutdown_rx,
                    )
                    .await;
                    status_tx.send_modify(|c| {
                        apply_bridge_drops(c, &sup_telemetry);
                        apply_run_counters(c, &sup_counters);
                    });
                    finish_run(runs_weak, started, status_tx, outcome).await;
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

async fn finish_run(
    runs: std::rc::Weak<Mutex<RunRegistry>>,
    started: u128,
    status: watch::Sender<StrategyStatus>,
    outcome: io::Result<Option<ControlReply>>,
) {
    match outcome {
        Ok(reply) => {
            status.send_modify(|c| {
                c.state = StrategyState::Stopped;
                c.last_error = None;
            });
            let final_status = status.borrow().clone();
            if let Some(runs) = runs.upgrade() {
                runs.lock().await.record_stop(started, &final_status, false);
            }
            if let Some(reply) = reply {
                let _ = reply.send(Ok(final_status));
            }
        }
        Err(failure) => {
            status.send_modify(|c| {
                c.state = StrategyState::Faulted;
                c.last_error = Some(bounded_message(&failure.to_string()));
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
        let pending_replays = std::mem::take(&mut self.runs.lock().await.pending_replay_starts);
        for (_, pending) in pending_replays {
            pending.cancel.cancel();
            summary.canceled_pending_count += 1;
            let _ = timeout(CALLBACK_TIMEOUT, pending.done).await;
        }
        match self
            .handle(&StratCmd::Stop { target: "*".into() }, None, None)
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
