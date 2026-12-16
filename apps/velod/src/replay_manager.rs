//! Replay job manager for `--environment replay`, backed by Nautilus `BacktestEngine`.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::reporting::{Report, Reports};
use nautilus_model::{
    identifiers::{InstrumentId, StrategyId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use tokio::sync::Mutex;
use velo_command::{
    command::{Command, QueryTarget, ReplayCmd, ReplayLoadArgs, RiskCmd},
    protocol::{
        BookLevel, BookSnapshotResult, CloseBatchOutcome, CommandError, CommandResult, Environment,
        ExchangeResult, InstrumentPage, NukeCloseAttempt, NukeOrderSummary, NukeParticipantSummary,
        NukeReport, NukeResidualPosition, NukeScope, NukeTaskState, RecoveryState, RecoveryStatus,
        ReplayState, ReplayStatus,
    },
};
use velo_replay::{Catalog, ReplayReader, run::Dataset};
use velo_storage::PersistedRiskConfig;
use velo_venues::HyperliquidAdapter;
use velo_venues_core::{SimExecutionParams, default_decoder_for_venue};
use velod::{
    backtest_host::{
        BacktestHostHandle, BacktestRunConfig, BacktestRunMode, BacktestRunStatus,
        BacktestSnapshot, MountedBacktestStrategy, MountedHandler, validate_historical_instrument,
    },
    live_host::instrument_to_info,
    risk_gate::{RiskAdmissionGate, RiskLimitUpdate},
};

const DEFAULT_INITIAL_BALANCE_USDC: &str = "10000 USDC";

#[derive(Clone, Debug)]
struct ConfiguredInput {
    path: PathBuf,
    from_ms: u64,
    to_ms: u64,
    speed: Decimal,
    latency_ms: u64,
    sim: SimExecutionParams,
}

struct InnerState {
    input: Option<ConfiguredInput>,
    initial_balance: Money,
    active: Option<Arc<BacktestHostHandle>>,
    last_status: Option<BacktestRunStatus>,
    last_snapshot: Option<BacktestSnapshot>,
    pre_mounted: Vec<MountedBacktestStrategy>,
}
impl InnerState {
    fn active_running(&self) -> Option<Arc<BacktestHostHandle>> {
        self.active
            .as_ref()
            .filter(|h| h.backtest_status().state.is_active())
            .cloned()
    }
}

pub struct ReplayJobManager {
    venue: Venue,
    reports: Reports,
    risk_gate: Arc<RiskAdmissionGate>,
    default_instrument: InstrumentAny,
    dataset: RwLock<Option<Dataset>>,
    transition: Mutex<()>,
    next_job_id: AtomicU64,
    state: Mutex<InnerState>,
}

impl ReplayJobManager {
    #[cfg(test)]
    pub fn new(
        reports: Reports,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<Self> {
        Self::new_with_config(
            reports,
            PersistedRiskConfig {
                max_order_notional,
                max_market_exposure,
                ..Default::default()
            },
        )
    }

    pub fn new_with_config(
        reports: Reports,
        risk_config: PersistedRiskConfig,
    ) -> anyhow::Result<Self> {
        let venue = HyperliquidAdapter::venue_id();
        let default_instrument = default_decoder_for_venue(venue)?.instrument().clone();
        let risk_gate = Arc::new(
            RiskAdmissionGate::in_memory_with_config(risk_config).map_err(anyhow::Error::msg)?,
        );
        Ok(Self {
            venue,
            reports,
            risk_gate,
            default_instrument,
            dataset: RwLock::default(),
            transition: Mutex::new(()),
            next_job_id: AtomicU64::new(1),
            state: Mutex::new(InnerState {
                input: None,
                initial_balance: Money::from(DEFAULT_INITIAL_BALANCE_USDC),
                active: None,
                last_status: None,
                last_snapshot: None,
                pre_mounted: Vec::new(),
            }),
        })
    }

    pub fn resolve_instrument(&self, query: &str) -> Result<InstrumentAny, CommandError> {
        if let Some(ds) = self.dataset.read().unwrap().as_ref() {
            return ds
                .resolve(query)
                .cloned()
                .map_err(|e| CommandError::new("unknown_instrument", e.to_string()));
        }
        validate_historical_instrument(&self.default_instrument, query)?;
        Ok(self.default_instrument.clone())
    }

    pub fn resolve_bound(&self, id: InstrumentId) -> Result<InstrumentAny, CommandError> {
        if let Some(ds) = self.dataset.read().unwrap().as_ref() {
            return ds
                .instrument_by_id(id)
                .cloned()
                .map_err(|e| CommandError::new("unknown_instrument", e.to_string()));
        }
        if self.default_instrument.id() == id {
            return Ok(self.default_instrument.clone());
        }
        Err(CommandError::new(
            "unknown_instrument",
            format!("Instrument {id} is unavailable"),
        ))
    }

    fn resolve_selection(
        &self,
        explicit: Option<&str>,
        selection: Option<&str>,
    ) -> Result<Option<InstrumentAny>, CommandError> {
        if let Some(symbol) = explicit {
            return self.resolve_instrument(symbol).map(Some);
        }
        selection
            .map(|n| {
                Catalog::canonical_id(n)
                    .map_or_else(|| self.resolve_instrument(n), |id| self.resolve_bound(id))
            })
            .transpose()
    }

    pub fn has_catalog(&self) -> bool {
        self.dataset.read().unwrap().is_some()
    }
    pub fn risk_gate(&self) -> Arc<RiskAdmissionGate> {
        Arc::clone(&self.risk_gate)
    }

    pub fn market_resolver(
        &self,
    ) -> Option<velo_engine_core::backtest_strategy_core::MarketResolver> {
        self.dataset.read().unwrap().as_ref().map(|ds| {
            let cat = Arc::clone(ds.catalog());
            Arc::new(move |s: &str| cat.lookup(s)) as _
        })
    }

    pub fn check_subscription(
        &self,
        sub: &velod::bridge::BridgeSubscriptions,
    ) -> Result<(), CommandError> {
        if let Some(ds) = self.dataset.read().unwrap().as_ref() {
            ds.check_inputs(sub)
                .map_err(|e| CommandError::new("invalid_replay_input", e.to_string()))?;
        } else if sub.instrument_id != self.default_instrument.id()
            || !sub.extra_instruments.is_empty()
            || sub.role_gate.is_some()
        {
            return Err(CommandError::new(
                "unknown_instrument",
                "The selected instrument is unavailable in this input",
            ));
        }
        Ok(())
    }

    async fn load_input(&self, args: &ReplayLoadArgs) -> Result<ReplayStatus, CommandError> {
        let (path, from, to, speed, latency_ms, cancel_latency_ms, balance) = (
            args.path.as_path(),
            args.from,
            args.to,
            args.speed,
            args.latency_ms,
            args.cancel_latency_ms,
            args.balance,
        );
        let mut sim = SimExecutionParams::default();
        if let Some(v) = args.leverage {
            sim.default_leverage = v;
        }
        if let Some(v) = args.maker_fee {
            sim.maker_fee = v;
        }
        if let Some(v) = args.taker_fee {
            sim.taker_fee = v;
        }
        if let Some(v) = args.prob_fill_on_limit {
            sim.prob_fill_on_limit = v
                .to_f64()
                .filter(|p| p.is_finite() && (0.0..=1.0).contains(p))
                .ok_or_else(|| {
                    CommandError::new("invalid_input", "prob_fill_on_limit must be in [0, 1]")
                })?;
        }
        if let Some(v) = args.prob_slippage {
            sim.prob_slippage = v
                .to_f64()
                .filter(|p| p.is_finite() && (0.0..=1.0).contains(p))
                .ok_or_else(|| {
                    CommandError::new("invalid_input", "prob_slippage must be in [0, 1]")
                })?;
        }
        let is_parquet = path.is_file()
            && path
                .extension()
                .and_then(|s| s.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("parquet"));
        let _guard;
        let (loaded_ds, mut input, run_balance) = if is_parquet {
            let (from_ms, to_ms, speed_val) = (
                from.unwrap_or(0),
                to.unwrap_or(u64::MAX),
                speed.unwrap_or(Decimal::ONE),
            );
            if speed_val <= Decimal::ZERO {
                return Err(CommandError::new(
                    "invalid_replay_speed",
                    "Replay speed must be positive",
                ));
            }
            _guard = self.transition.lock().await;
            self.validate_input(path, from_ms, to_ms).await?;
            (
                None,
                ConfiguredInput {
                    path: path.to_path_buf(),
                    from_ms,
                    to_ms,
                    speed: speed_val,
                    latency_ms: latency_ms.unwrap_or(0),
                    sim,
                },
                None,
            )
        } else {
            _guard = self.transition.lock().await;
            let path_owned = path.to_owned();
            let (mut ds, mut input, run_bal) =
                tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                    let run = (!path_owned.is_dir())
                        .then(|| {
                            velo_command::manifest::RunFile::load(&path_owned)
                                .map_err(anyhow::Error::msg)
                        })
                        .transpose()?;
                    let dir = run.as_ref().map_or(path_owned, |r| r.data_dir.clone());
                    let mut ds = Dataset::load(&dir, run.as_ref())?;
                    if from.is_some() || to.is_some() {
                        ds.set_window(from, to)?;
                    }
                    let bal = run
                        .as_ref()
                        .and_then(|r| r.balance)
                        .map(|d| Money::from_decimal_exact(d, Currency::USDC()))
                        .transpose()?;
                    let input = ConfiguredInput {
                        path: dir,
                        from_ms: ds.from,
                        to_ms: ds.to,
                        speed: Decimal::ONE,
                        latency_ms: run.as_ref().map_or(0, |r| r.latency_ms),
                        sim,
                    };
                    Ok((ds, input, bal))
                })
                .await
                .map_err(|e| CommandError::new("replay_load_failed", e.to_string()))?
                .map_err(|e| CommandError::new("invalid_replay_input", e.to_string()))?;
            if let Some(s) = speed {
                input.speed = s;
            }
            if let Some(l) = latency_ms {
                input.latency_ms = l;
            }
            let _ = &mut ds;
            (Some(ds), input, run_bal)
        };
        input.sim = input
            .sim
            .with_latencies(input.latency_ms, None, cancel_latency_ms);
        let mut st = self.state.lock().await;
        if st.active_running().is_some() {
            return Err(CommandError::new(
                "replay_already_running",
                if is_parquet {
                    "Stop the running replay before changing its input"
                } else {
                    "Stop the active job before loading a dataset"
                },
            ));
        }
        for strategy in &st.pre_mounted {
            if let MountedHandler::Ready { subscriptions, .. } = &strategy.handler {
                if let Some(ds) = &loaded_ds {
                    ds.check_inputs(subscriptions)
                        .map_err(|e| CommandError::new("invalid_replay_input", e.to_string()))?;
                } else if subscriptions.instrument_id != self.default_instrument.id()
                    || !subscriptions.extra_instruments.is_empty()
                    || subscriptions.role_gate.is_some()
                    || subscriptions.trades
                    || !subscriptions.bar_types.is_empty()
                {
                    return Err(CommandError::new(
                        "invalid_replay_input",
                        "The L2 file cannot serve a mounted strategy's subscriptions",
                    ));
                }
            }
        }
        if let Some(bal) = balance {
            st.initial_balance = Money::from_decimal_exact(bal, Currency::USDC())
                .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
        } else if let Some(bal) = run_balance {
            st.initial_balance = bal;
        }
        (st.input, st.active, st.last_status, st.last_snapshot) = (Some(input), None, None, None);
        *self.dataset.write().unwrap() = loaded_ds;
        Ok(to_replay_status(&BacktestRunStatus {
            state: ReplayState::Ready,
            configured_initial_balance: Some(st.initial_balance),
            ..Default::default()
        }))
    }

    pub async fn mount_strategy(
        &self,
        strategy: MountedBacktestStrategy,
    ) -> Result<(), CommandError> {
        let active_handle = {
            let mut st = self.state.lock().await;
            if let MountedHandler::Ready { subscriptions, .. } = &strategy.handler {
                self.check_subscription(subscriptions)?;
            }
            if let Some(handle) = st.active_running() {
                handle
            } else {
                st.pre_mounted.push(strategy);
                return Ok(());
            }
        };
        active_handle.attach_strategy(strategy).await
    }

    pub async fn poll_strategy_controls(
        &self,
        strategy_id: StrategyId,
    ) -> Result<(), CommandError> {
        let active_handle = {
            let mut st = self.state.lock().await;
            if let Some(idx) = st
                .pre_mounted
                .iter()
                .position(|s| s.strategy_id == strategy_id)
            {
                let mut strat = st.pre_mounted.remove(idx);
                let (strat, out) = tokio::task::spawn_blocking(move || {
                    let out = if let MountedHandler::Ready { handler, .. } = &mut strat.handler {
                        handler.poll_controls(&nautilus_common::cache::Cache::default(), 0)
                    } else {
                        velod::bridge::BacktestStepOutput::default()
                    };
                    (strat, out)
                })
                .await
                .map_err(|_| {
                    CommandError::new(
                        "strategy_control_failed",
                        "Replay pre-mount control task exited unexpectedly",
                    )
                })?;
                if let Some(faulted) = out.faulted {
                    drop(tokio::task::spawn_blocking(move || drop(strat)));
                    return Err(CommandError::new("strategy_control_failed", faulted));
                }
                let pos = idx.min(st.pre_mounted.len());
                st.pre_mounted.insert(pos, strat);
                return Ok(());
            }
            st.active_running()
        };
        if let Some(handle) = active_handle {
            return handle.poll_strategy_controls(strategy_id).await;
        }
        Err(CommandError::new(
            "replay_not_active",
            "Replay engine is not active; strategy cannot process controls",
        ))
    }

    pub async fn detach_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        let (removed_premount, active_handle) = {
            let mut st = self.state.lock().await;
            match st
                .pre_mounted
                .iter()
                .position(|s| s.strategy_id == strategy_id)
            {
                Some(idx) => (Some(st.pre_mounted.remove(idx)), None),
                None => (None, st.active_running()),
            }
        };
        if let Some(mut removed) = removed_premount {
            let _ = tokio::task::spawn_blocking(move || {
                if let MountedHandler::Ready { handler, .. } = &mut removed.handler {
                    handler.on_finish_with_context(Vec::new(), Vec::new());
                }
                drop(removed);
            })
            .await;
            return Ok(());
        }
        if let Some(handle) = active_handle {
            handle.detach_strategy(strategy_id).await?;
        }
        Ok(())
    }

    pub async fn pause_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        if let Some(handle) = self.state.lock().await.active_running() {
            handle.pause_strategy(strategy_id).await?;
        }
        Ok(())
    }

    pub async fn resume_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        if let Some(handle) = self.state.lock().await.active_running() {
            handle.resume_strategy(strategy_id).await?;
        }
        Ok(())
    }

    pub async fn handle_replay(&self, command: &ReplayCmd) -> Result<ReplayStatus, CommandError> {
        match command {
            ReplayCmd::Status => Ok(self.current_replay_status().await),
            ReplayCmd::Load(args) => self.load_input(args).await,
            ReplayCmd::Start => Ok(to_replay_status(&self.start_job().await?)),
            ReplayCmd::Pause => self.active_handle().await?.pause().await,
            ReplayCmd::Resume => self.active_handle().await?.resume().await,
            ReplayCmd::Speed { speed } => {
                let active = {
                    let mut st = self.state.lock().await;
                    if let Some(input) = st.input.as_mut() {
                        input.speed = *speed;
                    }
                    st.active_running()
                };
                if let Some(handle) = active {
                    return handle.set_speed(*speed).await;
                }
                Ok(self.current_replay_status().await)
            }
            ReplayCmd::Seek { ts_ms } => {
                let active_paused = {
                    let st = self.state.lock().await;
                    match st.active_running() {
                        Some(h) if h.backtest_status().state == ReplayState::Paused => Some(h),
                        Some(_) => {
                            return Err(CommandError::new(
                                "replay_already_running",
                                "Pause or stop the running replay before seeking",
                            ));
                        }
                        None => None,
                    }
                };
                if let Some(h) = active_paused {
                    let _ = h.stop().await?;
                }
                let mut st = self.state.lock().await;
                let input = st.input.as_mut().ok_or_else(|| {
                    CommandError::new(
                        "replay_input_required",
                        "Load a dataset first with `replay load`",
                    )
                })?;
                if *ts_ms >= input.to_ms {
                    return Err(CommandError::new(
                        "invalid_time_range",
                        format!(
                            "Seek timestamp {ts_ms} must be before end timestamp {}",
                            input.to_ms
                        ),
                    ));
                }
                if let Some(ds) = self.dataset.write().unwrap().as_mut() {
                    ds.seek(*ts_ms)
                        .map_err(|e| CommandError::new("invalid_time_range", e.to_string()))?;
                }
                input.from_ms = *ts_ms;
                st.active = None;
                st.last_status = None;
                drop(st);
                Ok(self.current_replay_status().await)
            }
            ReplayCmd::Stop => Ok(to_replay_status(&self.stop_job().await?)),
        }
    }

    async fn validate_input(
        &self,
        path: &Path,
        from_ms: u64,
        to_ms: u64,
    ) -> Result<(), CommandError> {
        if !path.is_file() {
            return Err(CommandError::new(
                "replay_input_not_found",
                format!("Input Parquet file not found: {}", path.display()),
            ));
        }
        if to_ms < from_ms {
            return Err(CommandError::new(
                "invalid_time_range",
                "End timestamp `to` must be at or after `from`",
            ));
        }
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            ReplayReader::open(&path, from_ms, to_ms)
                .map(|_| ())
                .map_err(|e| {
                    CommandError::new("invalid_replay_input", format!("{}: {e}", path.display()))
                })
        })
        .await
        .map_err(|e| CommandError::new("invalid_replay_input", e.to_string()))?
    }

    async fn start_job(&self) -> Result<BacktestRunStatus, CommandError> {
        let _guard = self.transition.lock().await;
        let (input, initial_balance, strategies) = {
            let mut st = self.state.lock().await;
            if st.active_running().is_some() {
                return Err(CommandError::new(
                    "replay_already_running",
                    "A replay job is already active; stop it before starting another",
                ));
            }
            let input = st.input.clone().ok_or_else(|| CommandError::new("replay_input_required", "Load a dataset first with `replay load <path> [--from MS] [--to MS] [--speed N]`"))?;
            (
                input,
                st.initial_balance,
                std::mem::take(&mut st.pre_mounted),
            )
        };
        let decoder = default_decoder_for_venue(self.venue)
            .map_err(|e| CommandError::new("replay_init_failed", e.to_string()))?;
        let run_cfg = BacktestRunConfig {
            job_id: self.next_job_id.fetch_add(1, Ordering::Relaxed),
            trader_id: TraderId::from("TRADER-REPLAY"),
            venue: self.venue,
            parquet_path: input.path,
            from_ms: input.from_ms,
            to_ms: input.to_ms,
            initial_balance,
            mode: BacktestRunMode::Replay { speed: input.speed },
            risk_gate: (*self.risk_gate).clone(),
            strategies,
            latency_ms: 0, // Action delays are already resolved in the simulation parameters.
        };
        let sim_params = input.sim.clone();
        let handle = Arc::new(
            if let Some(ds) = self.dataset.read().unwrap().clone() {
                velod::engine_adapters::simulated_venue_spec_for_hyperliquid_with_params(
                    initial_balance,
                    sim_params,
                )
                .and_then(|sim| BacktestHostHandle::spawn(sim, ds, run_cfg))
            } else {
                velod::engine_adapters::spawn_backtest_host_with_params(
                    decoder, run_cfg, sim_params,
                )
            }
            .map_err(|e| CommandError::new("replay_start_failed", e.to_string()))?,
        );
        let (initial_status, mut status_rx) = (handle.backtest_status(), handle.subscribe_status());
        {
            let mut st = self.state.lock().await;
            (st.active, st.last_status, st.last_snapshot) = (
                Some(Arc::clone(&handle)),
                Some(initial_status.clone()),
                Some(handle.snapshot()),
            );
        }
        let (reports, handle_watch) = (self.reports.clone(), Arc::clone(&handle));
        tokio::task::spawn_local(async move {
            loop {
                let s = status_rx.borrow().clone();
                if matches!(
                    s.state,
                    ReplayState::Completed | ReplayState::Stopped | ReplayState::Failed
                ) {
                    let snap = handle_watch.snapshot();
                    let fmt_usdc = |d: Decimal| {
                        Money::from_decimal(d, Currency::USDC())
                            .map_or_else(|_| format!("{d} USDC"), |m| m.to_string())
                    };
                    reports.send(Report::Replay(serde_json::json!({
                        "event": "replay_finished", "status": to_replay_status(&s),
                        "summary": {
                            "account": snap.account, "net_realized_pnl": fmt_usdc(snap.summary.realized_pnl),
                            "unrealized_pnl": snap.summary.unrealized_pnl.to_string(), "commission": fmt_usdc(snap.summary.total_fees),
                            "fills_count": snap.summary.fill_count, "max_drawdown": snap.summary.max_drawdown.to_string(),
                            "pending_unsubmitted_commands": snap.summary.pending_unsubmitted_commands,
                        },
                    })));
                    break;
                }
                if status_rx.changed().await.is_err() {
                    break;
                }
            }
        });
        Ok(initial_status)
    }

    async fn stop_job(&self) -> Result<BacktestRunStatus, CommandError> {
        let active = self.state.lock().await.active.clone();
        match active {
            Some(h) => h.stop().await,
            None => Ok(self.current_status().await),
        }
    }

    async fn active_handle(&self) -> Result<Arc<BacktestHostHandle>, CommandError> {
        self.state
            .lock()
            .await
            .active
            .clone()
            .ok_or_else(|| CommandError::new("replay_not_active", "No active replay job"))
    }

    async fn current_status(&self) -> BacktestRunStatus {
        let mut st = self.state.lock().await;
        if let Some(handle) = &st.active {
            let mut s = handle.backtest_status();
            s.configured_initial_balance = Some(st.initial_balance);
            if !s.state.is_active() {
                st.last_snapshot = Some(handle.snapshot());
            }
            st.last_status = Some(s.clone());
            return s;
        }
        if let Some(mut s) = st.last_status.clone() {
            s.configured_initial_balance = Some(st.initial_balance);
            return s;
        }
        BacktestRunStatus {
            state: if st.input.is_some() {
                ReplayState::Ready
            } else {
                ReplayState::Idle
            },
            configured_initial_balance: Some(st.initial_balance),
            ..Default::default()
        }
    }

    async fn current_replay_status(&self) -> ReplayStatus {
        to_replay_status(&self.current_status().await)
    }

    pub async fn latest_snapshot(&self) -> BacktestSnapshot {
        let st = self.state.lock().await;
        if let Some(handle) = &st.active {
            return handle.snapshot();
        }
        st.last_snapshot
            .clone()
            .unwrap_or_else(|| BacktestSnapshot {
                instrument: Some(self.default_instrument.clone()),
                ..Default::default()
            })
    }

    /// Executes a CLI/strategy `query`, `use`, `risk`, `halt`, `resume`, `nuke`, or manual replay trading command.
    pub async fn execute_command(
        &self,
        command: &Command,
        instrument_query: Option<&str>,
    ) -> Result<CommandResult, CommandError> {
        let canonical = command.clone().canonicalize();
        let mut result = CommandResult {
            command: canonical.clone(),
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: None,
        };

        match &canonical {
            Command::Use { symbol, clear } => {
                if !clear && let Some(sym) = symbol.as_deref() {
                    result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(
                        &self.resolve_instrument(sym)?,
                    )));
                }
                return Ok(result);
            }
            Command::Halt | Command::Resume => {
                if let Some(handle) = self.state.lock().await.active_running() {
                    match handle.execute_manual_command(canonical.clone(), None).await {
                        Ok(res) => return Ok(res),
                        Err(err) if err.code == "replay_not_active" => {}
                        Err(err) => return Err(err),
                    }
                }
                result.exchange = Some(ExchangeResult::RiskStatus(
                    self.risk_gate
                        .set_paused(matches!(&canonical, Command::Halt), None)?,
                ));
                return Ok(result);
            }
            Command::Risk { cmd } => {
                let status = match cmd {
                    RiskCmd::Status => self.risk_gate.status(),
                    RiskCmd::Set {
                        max_order_notional,
                        max_market_exposure,
                        max_account_exposure,
                        max_adverse_price_bps,
                        max_spread_bps,
                        max_daily_loss,
                        max_drawdown_pct,
                        max_open_orders,
                        max_order_submit_rate,
                        max_cancel_rate,
                        strategy,
                        strategy_paused,
                    } => {
                        if strategy_paused.is_some() && strategy.is_none() {
                            return Err(CommandError::new(
                                "invalid_argument",
                                "--strategy-paused requires --strategy <STRATEGY_ID>",
                            ));
                        }
                        let update = RiskLimitUpdate {
                            max_order_notional: *max_order_notional,
                            max_market_exposure: *max_market_exposure,
                            max_account_exposure: *max_account_exposure,
                            max_adverse_price_bps: *max_adverse_price_bps,
                            max_spread_bps: *max_spread_bps,
                            max_daily_loss: *max_daily_loss,
                            max_drawdown_pct: *max_drawdown_pct,
                            max_open_orders: *max_open_orders,
                            max_order_submit_rate: max_order_submit_rate.clone(),
                            max_cancel_rate: max_cancel_rate.clone(),
                            strategy: strategy.clone(),
                        };
                        let mut last = (!update.is_empty())
                            .then(|| self.risk_gate.configure(update, None))
                            .transpose()?;
                        if let (Some(sid), Some(p)) = (strategy.as_deref(), *strategy_paused) {
                            last = Some(self.risk_gate.set_strategy_paused(sid, p)?);
                        }
                        last.ok_or_else(|| {
                            CommandError::new(
                                "invalid_argument",
                                "Specify at least one risk limit or --strategy-paused",
                            )
                        })?
                    }
                    RiskCmd::Clear { strategy } => match strategy.as_deref() {
                        Some(sid) => self.risk_gate.clear_strategy_limits(sid)?,
                        None => self.risk_gate.clear_limits(None)?,
                    },
                    RiskCmd::ResetDrawdown => self.risk_gate.reset_drawdown_watermarks()?,
                };
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            Command::Nuke { force, symbol } => {
                result.exchange = Some(ExchangeResult::Nuke(
                    self.execute_nuke(*force, symbol.as_deref(), Vec::new())
                        .await?,
                ));
                return Ok(result);
            }
            Command::Query { target } => {
                let _transition = self.transition.lock().await;
                let selected = match target {
                    QueryTarget::Instruments { .. }
                    | QueryTarget::Status
                    | QueryTarget::Risk
                    | QueryTarget::Order { .. } => None,
                    _ => self.resolve_selection(target.symbol(), instrument_query)?,
                };
                if selected.is_none()
                    && matches!(target, QueryTarget::Quote { .. } | QueryTarget::Book { .. })
                    && self.has_catalog()
                {
                    return Err(CommandError::new(
                        "instrument_required",
                        "Select an instrument with `use <symbol>` or `--symbol`",
                    ));
                }
                let is_cache_query = matches!(
                    target,
                    QueryTarget::Quote { .. }
                        | QueryTarget::Book { .. }
                        | QueryTarget::Balance
                        | QueryTarget::Positions { .. }
                        | QueryTarget::Orders { .. }
                        | QueryTarget::Order { .. }
                        | QueryTarget::Fills { .. }
                );
                if is_cache_query && let Some(handle) = self.state.lock().await.active_running() {
                    match handle
                        .query_live_cache(target.clone(), selected.as_ref().map(Instrument::id))
                        .await
                    {
                        Ok(res) => return Ok(res),
                        Err(err) if err.code == "replay_not_active" => {}
                        Err(err) => return Err(err),
                    }
                }
                let mut snap = self.latest_snapshot().await;
                if let Some(inst) = &selected {
                    let id = inst.id();
                    snap.orders.retain(|o| o.instrument_id == id);
                    snap.fills.retain(|o| o.instrument_id == id);
                    snap.positions.retain(|p| p.instrument_id == id);
                    snap.quote = snap.quotes.get(&id).copied();
                }
                let missing_quote = || {
                    CommandError::new(
                        "market_data_unavailable",
                        "No historical quote has been processed yet",
                    )
                };
                match target {
                    QueryTarget::Instrument { .. } => {
                        let inst = selected.ok_or_else(|| CommandError::new("instrument_required", "Select an instrument first with `use <symbol>` or run `query instruments`."))?;
                        result.exchange =
                            Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
                    }
                    QueryTarget::Instruments { page } => {
                        let all: Vec<_> = self.dataset.read().unwrap().as_ref().map_or_else(
                            || vec![instrument_to_info(&self.default_instrument)],
                            |ds| ds.instruments.iter().map(instrument_to_info).collect(),
                        );
                        let (per_page, total) = (50_u32, all.len());
                        let requested =
                            (*page).clamp(1, total.div_ceil(per_page as usize).max(1) as u32);
                        result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                            page: requested,
                            page_size: per_page,
                            total: total as u32,
                            instruments: all
                                .into_iter()
                                .skip(((requested - 1) * per_page) as usize)
                                .take(per_page as usize)
                                .collect(),
                        }));
                    }
                    QueryTarget::Quote { .. } => {
                        result.quote = Some(snap.quote.ok_or_else(missing_quote)?)
                    }
                    QueryTarget::Book { .. } => {
                        let q = snap.quote.ok_or_else(missing_quote)?;
                        result.exchange = Some(ExchangeResult::Book(BookSnapshotResult {
                            instrument: q.instrument_id,
                            bids: vec![BookLevel {
                                price: q.bid_price,
                                size: q.bid_size,
                            }],
                            asks: vec![BookLevel {
                                price: q.ask_price,
                                size: q.ask_size,
                            }],
                            ts_event: q.ts_event.as_u64(),
                        }));
                    }
                    QueryTarget::Balance => {
                        result.exchange =
                            Some(ExchangeResult::Account(snap.account.ok_or_else(|| {
                                CommandError::new(
                                    "account_not_configured",
                                    "Start a replay job to initialize the simulated account",
                                )
                            })?))
                    }
                    QueryTarget::Positions { .. } => {
                        result.exchange = Some(ExchangeResult::Positions(snap.positions))
                    }
                    QueryTarget::Orders { .. } => {
                        result.exchange = Some(ExchangeResult::Orders(
                            snap.orders
                                .into_iter()
                                .filter(|o| !o.order_status.is_closed())
                                .collect(),
                        ))
                    }
                    QueryTarget::Order { order_id } => {
                        result.exchange = Some(ExchangeResult::OrderStatus(
                            snap.orders.into_iter().find(|o| {
                                o.venue_order_id.as_str() == order_id.as_str()
                                    || o.client_order_id
                                        .is_some_and(|c| c.as_str() == order_id.as_str())
                            }),
                        ))
                    }
                    QueryTarget::Fills { .. } => {
                        snap.fills.reverse();
                        result.exchange = Some(ExchangeResult::Fills(snap.fills));
                    }
                    QueryTarget::Status => {
                        result.exchange = Some(ExchangeResult::RecoveryStatus(RecoveryStatus {
                            state: RecoveryState::Ready,
                            pending_count: 0,
                            native_unconfirmed_count: 0,
                            orphan_open_order_count: 0,
                            account_configured: true,
                            execution_connected: true,
                            last_error: None,
                            nuke_task: None,
                        }))
                    }
                    QueryTarget::Risk => {
                        result.exchange = Some(ExchangeResult::RiskStatus(self.risk_gate.status()))
                    }
                    QueryTarget::Funding { .. } | QueryTarget::Leverage { .. } => {
                        return Err(CommandError::new(
                            "unsupported_query",
                            format!("Unsupported query target in {}", Environment::Replay),
                        ));
                    }
                }
                return Ok(result);
            }
            _ => {}
        }

        let _guard = self.transition.lock().await;
        let id = match &canonical {
            Command::Close {
                all: true,
                symbol: None,
                ..
            } => None,
            Command::CancelAll { symbol } => self
                .resolve_selection(symbol.as_deref(), instrument_query)?
                .map(|inst| inst.id().to_string()),
            _ => Some(
                self.resolve_selection(canonical.explicit_symbol(), instrument_query)?
                    .ok_or_else(|| {
                        CommandError::new(
                            "instrument_required",
                            "Select a replay instrument with `use <symbol>` or `--symbol`",
                        )
                    })?
                    .id()
                    .to_string(),
            ),
        };
        let handle = self.active_handle().await?;
        drop(_guard);
        handle.execute_manual_command(canonical, id).await
    }

    pub async fn execute_nuke(
        &self,
        force: bool,
        symbol: Option<&str>,
        frozen_participants: Vec<NukeParticipantSummary>,
    ) -> Result<NukeReport, CommandError> {
        let started_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let scope_inst = symbol.map(|s| self.resolve_instrument(s)).transpose()?;
        let scope_str = scope_inst.as_ref().map(|i| i.id().to_string());
        self.risk_gate.set_paused_in_memory(true, None);
        let gate = self.risk_gate.clone();
        let persist = tokio::task::spawn_blocking(move || gate.set_paused(true, None));
        let (mut canceled_orders, mut close_attempts, mut residual_positions, mut failure_reasons) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        if let Some(handle) = self.state.lock().await.active_running() {
            if let Err(err) = handle.execute_manual_command(Command::Halt, None).await {
                failure_reasons.push(err.message);
            }
            match handle
                .execute_manual_command(
                    Command::Nuke {
                        force: false,
                        symbol: scope_str.clone(),
                    },
                    scope_str.clone(),
                )
                .await
            {
                Ok(res) => {
                    if let Some(ExchangeResult::CancelBatch(b)) = res.exchange {
                        for item in b.items {
                            canceled_orders.push(NukeOrderSummary {
                                instrument: scope_str.clone().unwrap_or_else(|| "ALL".to_owned()),
                                client_order_id: Some(item.order_id),
                                venue_order_id: None,
                                cloid: None,
                                side: "unknown".to_owned(),
                                quantity: Decimal::ZERO,
                                filled_qty: Decimal::ZERO,
                                status: format!("{:?}", item.status).to_ascii_lowercase(),
                                message: item.message,
                            });
                        }
                    }
                }
                Err(err) => failure_reasons.push(format!("cancel_all failed: {}", err.message)),
            }
            if force {
                match handle
                    .execute_manual_command(
                        Command::Close {
                            all: true,
                            symbol: scope_str.clone(),
                            amount: None,
                            ttl_ms: None,
                        },
                        scope_str.clone(),
                    )
                    .await
                {
                    Ok(res) => {
                        if let Some(ExchangeResult::CloseBatch(b)) = res.exchange {
                            for (idx, item) in b.items.into_iter().enumerate() {
                                let inst_s = item.instrument.to_string();
                                match item.outcome {
                                    CloseBatchOutcome::Submitted(ord) => {
                                        close_attempts.push(NukeCloseAttempt {
                                            instrument: inst_s,
                                            action_id: format!("replay-close-{idx}"),
                                            side: format!("{:?}", ord.order_side)
                                                .to_ascii_lowercase(),
                                            requested_qty: ord.quantity.as_decimal(),
                                            filled_qty: ord.filled_qty.as_decimal(),
                                            status: format!("{:?}", ord.order_status)
                                                .to_ascii_lowercase(),
                                            venue_order_id: Some(ord.venue_order_id.to_string()),
                                            message: None,
                                        })
                                    }
                                    CloseBatchOutcome::Flat => {}
                                    CloseBatchOutcome::Unknown(err)
                                    | CloseBatchOutcome::Failed(err) => {
                                        failure_reasons.push(format!(
                                            "close {inst_s} failed: {}",
                                            err.message
                                        ));
                                        close_attempts.push(NukeCloseAttempt {
                                            instrument: inst_s.clone(),
                                            action_id: format!("replay-close-{idx}"),
                                            side: "unknown".to_owned(),
                                            requested_qty: Decimal::ZERO,
                                            filled_qty: Decimal::ZERO,
                                            status: "failed".to_owned(),
                                            venue_order_id: None,
                                            message: Some(err.message),
                                        });
                                        residual_positions.push(NukeResidualPosition {
                                            instrument: inst_s,
                                            side: "unknown".to_owned(),
                                            quantity: Decimal::ZERO,
                                            unattributed: false,
                                        });
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => failure_reasons.push(format!("close_all failed: {}", err.message)),
                }
            }
        } else {
            failure_reasons.push("Replay cache unavailable for verification".into());
        }
        match persist.await {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => failure_reasons.push(err.message),
            Err(err) => failure_reasons.push(err.to_string()),
        }
        let cancel_pending = canceled_orders.iter().any(|item| item.status != "canceled");
        let close_pending = close_attempts
            .iter()
            .any(|a| a.filled_qty < a.requested_qty);
        let finished_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        Ok(NukeReport {
            task_id: format!("replay-nuke-{started_ms}"),
            account_id: format!("{}-001", self.venue),
            state: if failure_reasons.is_empty() && cancel_pending {
                NukeTaskState::Canceling
            } else if failure_reasons.is_empty() && close_pending {
                NukeTaskState::Reducing
            } else if failure_reasons.is_empty() {
                NukeTaskState::CompletedLatched
            } else {
                NukeTaskState::HaltedForManualReview
            },
            force_close_all: force,
            latched: true,
            created_at_ms: started_ms,
            updated_at_ms: finished_ms,
            verified_at_ms: (!cancel_pending && !close_pending && failure_reasons.is_empty())
                .then_some(finished_ms),
            scope: match &scope_str {
                Some(s) => NukeScope::Instrument {
                    instrument: s.clone(),
                },
                None => NukeScope::All,
            },
            instrument_scope: scope_str,
            frozen_participants,
            canceled_orders,
            close_attempts,
            residual_positions,
            failure_reasons,
        })
    }

    pub fn shutdown_nonblocking(&self) {
        if let Ok(st) = self.state.try_lock()
            && let Some(active) = &st.active
        {
            active.request_stop_nonblocking();
        }
    }
}

fn to_replay_status(s: &BacktestRunStatus) -> ReplayStatus {
    ReplayStatus {
        state: s.state,
        job_id: s.job_id,
        frames: s.frames,
        time_ms: s.time_ms,
        error: s.error.clone(),
        configured_initial_balance: s.configured_initial_balance,
        job_initial_balance: s.job_initial_balance,
    }
}

#[cfg(test)]
mod tests {
    use std::{fs::File, time::Duration};

    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use nautilus_model::{enums::OrderSide, identifiers::ClientOrderId, types::Price};
    use parquet::arrow::ArrowWriter;
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use tempfile::TempDir;
    use tokio::{task::LocalSet, time::timeout};
    use velod::risk_gate::ProposedRiskOrder;

    use crate::reporting::Reporter;

    use super::*;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str_exact(s).unwrap()
    }

    fn write_test_l2_parquet(path: &Path, frames: &[(i64, &str, &str)]) {
        let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
            vec![
                Field::new("px", DataType::Utf8, false),
                Field::new("sz", DataType::Utf8, false),
                Field::new("n", DataType::Int32, false),
            ],
            frames.len() * 2,
        )));
        let mut times = Vec::with_capacity(frames.len());
        for &(ts, bid, ask) in frames {
            times.push(ts);
            for price in [bid, ask] {
                let side = levels.values();
                let level = side.values();
                level
                    .field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(price);
                level
                    .field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value("5.0000");
                level
                    .field_builder::<Int32Builder>(2)
                    .unwrap()
                    .append_value(1);
                level.append(true);
                side.append(true);
            }
            levels.append(true);
        }
        let batch = RecordBatch::try_from_iter([
            ("time", Arc::new(Int64Array::from(times)) as _),
            ("levels", Arc::new(levels.finish()) as _),
        ])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn stale_session_rejection_preserves_the_full_risk_budget() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        LocalSet::new().block_on(&rt, async {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("book.parquet");
            write_test_l2_parquet(&path, &[(1000, "49999", "50001"), (3000, "49999", "50001")]);
            let hash = format!("{:x}", Sha256::digest(std::fs::read(&path).unwrap()));
            let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
            let writer = Reporter::start().unwrap();
            let cap = dec("600");
            let mgr = ReplayJobManager::new(writer.sender(), None, Some(cap)).unwrap();
            let check_budget = || {
                for instrument_id in [btc, eth] {
                    let probe = ProposedRiskOrder {
                        client_order_id: ClientOrderId::from("BUDGET-PROBE"),
                        instrument_id,
                        strategy_id: None,
                        side: OrderSide::Buy,
                        price: Price::from("600.0"),
                        quantity: Decimal::ONE,
                        reduce_only: false,
                        notional: Some(cap),
                        is_resting_limit: true,
                    };
                    mgr.risk_gate.admit(std::slice::from_ref(&probe)).unwrap();
                    mgr.risk_gate.release(&probe.client_order_id);
                }
            };
            for aliases in [json!(["BTC"]), json!(["BTC", eth]), json!(["BTC", "ETH"])] {
                let doc = json!({"version":1,"instruments":[{
                    "instrument_id":btc,"aliases":aliases,
                    "specs":[{"version":1,"from":1000,"to":4000,"szDecimals":5}],
                    "shards":[{"source":"l2_book","from":1000,"to":4000,
                        "time_unit":"ms","path":"book.parquet","sha256":hash}]
                }]});
                std::fs::write(dir.path().join("catalog.json"), doc.to_string()).unwrap();
                mgr.load_input(&ReplayLoadArgs {
                    path: dir.path().to_path_buf(),
                    ..Default::default()
                })
                .await
                .unwrap();
                mgr.handle_replay(&ReplayCmd::Start).await.unwrap();
                timeout(Duration::from_secs(5), async {
                    while mgr.current_replay_status().await.frames == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                mgr.handle_replay(&ReplayCmd::Pause).await.unwrap();
                check_budget();
                for expr in [
                    "query instrument",
                    "buy 0.01",
                    "limit sell 0.01 50001",
                    "cancel-all",
                ] {
                    let err = mgr
                        .execute_command(
                            &Command::parse_repl(expr).unwrap(),
                            Some(&eth.to_string()),
                        )
                        .await
                        .unwrap_err();
                    assert_eq!(err.code, "unknown_instrument", "{expr}");
                }
                check_budget();
                let snap = mgr.latest_snapshot().await;
                assert!(
                    snap.orders.is_empty() && snap.fills.is_empty() && snap.positions.is_empty()
                );
                mgr.handle_replay(&ReplayCmd::Stop).await.unwrap();
            }

            // Seek rejects running replay & out-of-range timestamps, updates dataset bounds when idle.
            let err = mgr
                .handle_replay(&ReplayCmd::Seek { ts_ms: 4000 })
                .await
                .unwrap_err();
            assert_eq!(err.code, "invalid_time_range");
            mgr.handle_replay(&ReplayCmd::Seek { ts_ms: 2000 })
                .await
                .unwrap();
            mgr.handle_replay(&ReplayCmd::Start).await.unwrap();
            let err = mgr
                .handle_replay(&ReplayCmd::Seek { ts_ms: 2500 })
                .await
                .unwrap_err();
            assert_eq!(err.code, "replay_already_running");
            mgr.handle_replay(&ReplayCmd::Speed { speed: dec("10") })
                .await
                .unwrap();
            mgr.handle_replay(&ReplayCmd::Stop).await.unwrap();
        });
    }
}
