//! Replay job manager for `--environment replay`, backed by Nautilus `BacktestEngine`
//! ([`velod::backtest_host::BacktestHostHandle`]).
//!
//! Zero direct Hyperliquid coupling: resolves simulated venue configuration through
//! [`velo_venues::VenueRegistry`] and injects decoders from [`velo_venues_core::default_decoder_for_venue`].
//!
//! Local `replay` operates strictly on local Parquet data with zero exchange connection or capital
//! risk, so it does not require `--execute`.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use nautilus_model::{
    identifiers::{InstrumentId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use tokio::sync::Mutex;
use velo_command::{
    dsl::{CompiledCommand, ReplayCommand, ReplayInput},
    protocol::{
        CommandError, CommandResult, Environment, ExchangeResult, InstrumentInfo, InstrumentPage,
        MarketProduct, PendingOrders, RecoveryState, RecoveryStatus, ReplayState, ReplayStatus,
    },
};
use velo_replay::{Catalog, ReplayReader, run::Dataset};
use velo_venues::VenueRegistry;
use velo_venues_core::default_decoder_for_venue;

use velod::{
    backtest_host::{
        BacktestHostHandle, BacktestRunConfig, BacktestRunMode, BacktestRunStatus,
        BacktestSnapshot, MountedBacktestStrategy, validate_historical_instrument,
    },
    risk_gate::RiskAdmissionGate,
};

use crate::reporting::{Report, Reports};

const DEFAULT_INITIAL_BALANCE_USDC: &str = "10000 USDC";

#[derive(Clone, Debug)]
struct ConfiguredInput {
    path: PathBuf,
    from_ms: u64,
    to_ms: u64,
    speed: Decimal,
    latency_ms: u64,
}

struct InnerState {
    input: Option<ConfiguredInput>,
    initial_balance: Money,
    active: Option<Arc<BacktestHostHandle>>,
    last_status: Option<BacktestRunStatus>,
    last_snapshot: Option<BacktestSnapshot>,
    pre_mounted: Vec<MountedBacktestStrategy>,
}

/// Manages configured inputs, pre-mounted TS strategies, active `BacktestEngine` replay jobs,
/// and cached snapshots for `--environment replay`.
pub struct ReplayJobManager {
    venue: Venue,
    registry: Arc<VenueRegistry>,
    reports: Reports,
    risk_gate: Arc<RiskAdmissionGate>,
    default_instrument: InstrumentAny,
    dataset: std::sync::RwLock<Option<Dataset>>,
    transition: Mutex<()>,
    next_job_id: AtomicU64,
    state: Mutex<InnerState>,
}

impl ReplayJobManager {
    pub fn new(
        registry: Arc<VenueRegistry>,
        reports: Reports,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<Self> {
        let venue = registry.default_venue();
        let decoder = default_decoder_for_venue(venue)?;
        let default_instrument = decoder.instrument().clone();
        let initial_balance = Money::from(DEFAULT_INITIAL_BALANCE_USDC);
        let risk_gate = Arc::new(RiskAdmissionGate::in_memory(
            max_order_notional,
            max_market_exposure,
        ));
        Ok(Self {
            venue,
            registry,
            reports,
            risk_gate,
            default_instrument,
            dataset: Default::default(),
            transition: Mutex::new(()),
            next_job_id: AtomicU64::new(1),
            state: Mutex::new(InnerState {
                input: None,
                initial_balance,
                active: None,
                last_status: None,
                last_snapshot: None,
                pre_mounted: Vec::new(),
            }),
        })
    }

    /// Resolve a fresh selector (use, for, --bind or --instrument).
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
        // Replay sessions store canonical IDs. The same IPC field also carries
        // fresh --instrument names, which can never occupy the ID namespace.
        selection
            .map(|name| match Catalog::canonical_id(name) {
                Some(id) => self.resolve_bound(id),
                None => self.resolve_instrument(name),
            })
            .transpose()
    }

    pub fn has_catalog(&self) -> bool {
        self.dataset.read().unwrap().is_some()
    }
    pub fn check_subscription(
        &self,
        sub: &velod::bridge::BridgeSubscriptions,
    ) -> Result<(), CommandError> {
        if let Some(ds) = self.dataset.read().unwrap().as_ref() {
            ds.check_inputs(sub)
                .map_err(|e| CommandError::new("invalid_replay_input", e.to_string()))?;
        } else if sub.instrument_id != self.default_instrument.id() {
            return Err(CommandError::new(
                "unknown_instrument",
                "The selected instrument is unavailable in this input",
            ));
        }
        Ok(())
    }

    async fn load_catalog(&self, path: &Path) -> Result<ReplayStatus, CommandError> {
        let _guard = self.transition.lock().await;
        let path = path.to_owned();
        let (ds, input, balance) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let run = if path.is_dir() {
                None
            } else {
                Some(velo_command::manifest::RunFile::load(&path).map_err(anyhow::Error::msg)?)
            };
            let dir = run.as_ref().map_or(path, |r| r.data_dir.clone());
            let ds = Dataset::load(&dir, run.as_ref())?;
            let balance = run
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
            };
            Ok((ds, input, balance))
        })
        .await
        .map_err(|e| CommandError::new("replay_load_failed", e.to_string()))?
        .map_err(|e| CommandError::new("invalid_replay_input", e.to_string()))?;
        let mut st = self.state.lock().await;
        if st.active.as_ref().is_some_and(|h| {
            matches!(
                h.backtest_status().state,
                ReplayState::Running | ReplayState::Paused
            )
        }) {
            return Err(CommandError::new(
                "replay_already_running",
                "Stop the active job before loading a dataset",
            ));
        }
        for strategy in &st.pre_mounted {
            if let velod::backtest_host::MountedHandler::Ready { subscriptions, .. } =
                &strategy.handler
            {
                ds.check_inputs(subscriptions)
                    .map_err(|e| CommandError::new("invalid_replay_input", e.to_string()))?;
            }
        }
        if let Some(balance) = balance {
            st.initial_balance = balance;
        }
        st.input = Some(input);
        st.active = None;
        st.last_status = None;
        st.last_snapshot = None;
        *self.dataset.write().unwrap() = Some(ds);
        Ok(to_replay_status(&BacktestRunStatus {
            state: ReplayState::Ready,
            configured_initial_balance: Some(st.initial_balance),
            ..Default::default()
        }))
    }

    /// Mounts a TS strategy either into the pre-mount queue (before `replay start`, zero missed
    /// frames) or dynamically into an active/paused replay engine.
    pub async fn mount_strategy(
        &self,
        strategy: MountedBacktestStrategy,
    ) -> Result<(), CommandError> {
        let active_handle = {
            let mut st = self.state.lock().await;
            if let velod::backtest_host::MountedHandler::Ready { subscriptions, .. } =
                &strategy.handler
            {
                self.check_subscription(subscriptions)?;
            }
            if let Some(handle) = &st.active {
                let status = handle.backtest_status();
                if matches!(status.state, ReplayState::Running | ReplayState::Paused) {
                    Some(Arc::clone(handle))
                } else {
                    st.pre_mounted.push(strategy);
                    return Ok(());
                }
            } else {
                st.pre_mounted.push(strategy);
                return Ok(());
            }
        };
        if let Some(handle) = active_handle {
            handle.attach_strategy(strategy).await?;
        }
        Ok(())
    }

    /// Triggers out-of-band strategy control processing (`strat set`) for a
    /// replay strategy, whether pre-mounted or attached to an active/paused replay engine.
    pub async fn poll_strategy_controls(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
    ) -> Result<(), CommandError> {
        let active_handle = {
            let mut st = self.state.lock().await;
            if let Some(idx) = st
                .pre_mounted
                .iter()
                .position(|s| s.strategy_id == strategy_id)
            {
                let mut strat = st.pre_mounted.remove(idx);
                let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                // Pre-mounted subprocess handlers own a nested Tokio runtime (`block_on`), so
                // execute `poll_controls` on a non-Tokio OS thread while keeping `st` locked
                // to prevent `replay start` from racing past the strategy.
                std::thread::Builder::new()
                    .name("velo-replay-premount-ctrl".into())
                    .spawn(move || {
                        let out =
                            if let velod::backtest_host::MountedHandler::Ready { handler, .. } =
                                &mut strat.handler
                            {
                                let empty_cache = nautilus_common::cache::Cache::default();
                                handler.poll_controls(&empty_cache, 0)
                            } else {
                                velod::bridge::BacktestStepOutput::default()
                            };
                        let _ = done_tx.send((strat, out));
                    })
                    .map_err(|err| {
                        CommandError::new(
                            "strategy_control_failed",
                            format!("Failed to spawn replay control thread: {err}"),
                        )
                    })?;
                let (strat, out) = done_rx.await.map_err(|_| {
                    CommandError::new(
                        "strategy_control_failed",
                        "Replay pre-mount control thread exited unexpectedly",
                    )
                })?;
                if let Some(faulted) = out.faulted {
                    let _ = std::thread::Builder::new()
                        .name("velo-replay-premount-drop".into())
                        .spawn(move || drop(strat));
                    return Err(CommandError::new("strategy_control_failed", faulted));
                }
                let pos = idx.min(st.pre_mounted.len());
                st.pre_mounted.insert(pos, strat);
                return Ok(());
            }
            st.active.clone()
        };
        if let Some(handle) = active_handle {
            let state = handle.backtest_status().state;
            if matches!(state, ReplayState::Running | ReplayState::Paused) {
                return handle.poll_strategy_controls(strategy_id).await;
            }
        }
        Err(CommandError::new(
            "replay_not_active",
            "Replay engine is not active; strategy cannot process controls",
        ))
    }

    /// Detaches and cleanly stops a replay strategy (either pre-mounted or running/paused).
    pub async fn detach_strategy(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
    ) -> Result<(), CommandError> {
        let (removed_premount, active_handle) = {
            let mut st = self.state.lock().await;
            if let Some(idx) = st
                .pre_mounted
                .iter()
                .position(|s| s.strategy_id == strategy_id)
            {
                (Some(st.pre_mounted.remove(idx)), None)
            } else {
                (None, st.active.clone())
            }
        };
        if let Some(mut removed) = removed_premount {
            let (done_tx, done_rx) = tokio::sync::oneshot::channel();
            // Run `on_finish_with_context` and `Drop` on a non-Tokio OS thread so the
            // subprocess handler's internal Tokio runtime can `block_on` cleanly.
            let _ = std::thread::Builder::new()
                .name("velo-replay-premount-stop".into())
                .spawn(move || {
                    if let velod::backtest_host::MountedHandler::Ready { handler, .. } =
                        &mut removed.handler
                    {
                        handler.on_finish_with_context(Vec::new(), Vec::new());
                    }
                    drop(removed);
                    let _ = done_tx.send(());
                });
            let _ = done_rx.await;
            return Ok(());
        }
        if let Some(handle) = active_handle
            && matches!(
                handle.backtest_status().state,
                ReplayState::Running | ReplayState::Paused
            )
        {
            handle.detach_strategy(strategy_id).await?;
        }
        Ok(())
    }

    /// Pauses active smart-order parents owned by `strategy_id` in the active replay engine.
    pub async fn pause_strategy(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
    ) -> Result<(), CommandError> {
        let active_handle = self.state.lock().await.active.clone();
        if let Some(handle) = active_handle
            && matches!(
                handle.backtest_status().state,
                ReplayState::Running | ReplayState::Paused
            )
        {
            handle.pause_strategy(strategy_id).await?;
        }
        Ok(())
    }

    /// Resumes paused smart-order parents owned by `strategy_id` in the active replay engine.
    pub async fn resume_strategy(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
    ) -> Result<(), CommandError> {
        let active_handle = self.state.lock().await.active.clone();
        if let Some(handle) = active_handle
            && matches!(
                handle.backtest_status().state,
                ReplayState::Running | ReplayState::Paused
            )
        {
            handle.resume_strategy(strategy_id).await?;
        }
        Ok(())
    }

    /// Handles `replay ...` commands (`--environment replay`).
    pub async fn handle_replay(
        &self,
        command: &ReplayCommand,
    ) -> Result<ReplayStatus, CommandError> {
        match command {
            ReplayCommand::Status { .. } => Ok(self.current_replay_status().await),
            ReplayCommand::Load { path } => self.load_catalog(path).await,
            ReplayCommand::Input { spec } => {
                let st = self.configure_replay_input(spec).await?;
                Ok(to_replay_status(&st))
            }
            ReplayCommand::Account { balance_usdc } => {
                self.configure_balance(*balance_usdc).await?;
                Ok(self.current_replay_status().await)
            }
            ReplayCommand::Start => {
                let st = self.start_job().await?;
                Ok(to_replay_status(&st))
            }
            ReplayCommand::Pause => {
                let handle = self.active_handle().await?;
                handle.pause().await
            }
            ReplayCommand::Resume => {
                let handle = self.active_handle().await?;
                handle.resume().await
            }
            ReplayCommand::Stop => {
                let st = self.stop_job().await?;
                Ok(to_replay_status(&st))
            }
        }
    }

    async fn configure_replay_input(
        &self,
        input: &ReplayInput,
    ) -> Result<BacktestRunStatus, CommandError> {
        let _guard = self.transition.lock().await;
        self.validate_input(&input.path, input.from, input.to)
            .await?;
        if input.speed <= Decimal::ZERO {
            return Err(CommandError::new(
                "invalid_replay_speed",
                "Replay speed must be positive",
            ));
        }
        let mut st = self.state.lock().await;
        if let Some(active) = &st.active
            && matches!(
                active.backtest_status().state,
                ReplayState::Running | ReplayState::Paused
            )
        {
            return Err(CommandError::new(
                "replay_already_running",
                "Stop the running replay before changing its input",
            ));
        }
        for strategy in &st.pre_mounted {
            if let velod::backtest_host::MountedHandler::Ready { subscriptions, .. } =
                &strategy.handler
                && (subscriptions.instrument_id != self.default_instrument.id()
                    || subscriptions.trades
                    || !subscriptions.bar_types.is_empty())
            {
                return Err(CommandError::new(
                    "invalid_replay_input",
                    "The L2 file cannot serve a mounted strategy's subscriptions",
                ));
            }
        }
        *self.dataset.write().unwrap() = None;
        st.input = Some(ConfiguredInput {
            path: input.path.clone(),
            from_ms: input.from,
            to_ms: input.to,
            speed: input.speed,
            latency_ms: 0,
        });
        st.active = None;
        st.last_status = None;
        st.last_snapshot = None;
        Ok(BacktestRunStatus {
            state: ReplayState::Ready,
            configured_initial_balance: Some(st.initial_balance),
            ..BacktestRunStatus::default()
        })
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
                .map_err(|error| {
                    CommandError::new(
                        "invalid_replay_input",
                        format!("{}: {error}", path.display()),
                    )
                })
        })
        .await
        .map_err(|error| CommandError::new("invalid_replay_input", error.to_string()))?
    }

    async fn configure_balance(&self, balance: Decimal) -> Result<(), CommandError> {
        if balance <= Decimal::ZERO {
            return Err(CommandError::new(
                "invalid_input",
                "Initial balance must be positive",
            ));
        }
        let money = Money::from_decimal_exact(balance, Currency::USDC())
            .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
        let mut st = self.state.lock().await;
        st.initial_balance = money;
        Ok(())
    }

    async fn start_job(&self) -> Result<BacktestRunStatus, CommandError> {
        let _guard = self.transition.lock().await;
        let (input, initial_balance, strategies) = {
            let mut st = self.state.lock().await;
            if let Some(active) = &st.active {
                let s = active.backtest_status();
                if matches!(s.state, ReplayState::Running | ReplayState::Paused) {
                    return Err(CommandError::new(
                        "replay_already_running",
                        "A replay job is already active; stop it before starting another",
                    ));
                }
            }
            let input = st.input.clone().ok_or_else(|| {
                CommandError::new(
                    "replay_input_required",
                    "Configure a catalog with `replay load <dir|manifest>` or a Parquet file with `replay input <path> from <ms> to <ms> speed <multiplier>` first",
                )
            })?;
            let strategies = std::mem::take(&mut st.pre_mounted);
            (input, st.initial_balance, strategies)
        };

        let job_id = self.next_job_id.fetch_add(1, Ordering::Relaxed);
        let decoder = default_decoder_for_venue(self.venue)
            .map_err(|e| CommandError::new("replay_init_failed", e.to_string()))?;
        let run_cfg = BacktestRunConfig {
            job_id,
            trader_id: TraderId::from("TRADER-REPLAY"),
            venue: self.venue,
            parquet_path: input.path,
            from_ms: input.from_ms,
            to_ms: input.to_ms,
            initial_balance,
            mode: BacktestRunMode::Replay { speed: input.speed },
            risk_gate: (*self.risk_gate).clone(),
            strategies,
            latency_ms: input.latency_ms,
        };

        let handle = Arc::new(
            if let Some(ds) = self.dataset.read().unwrap().clone() {
                velod::engine_adapters::simulated_venue_spec_from_registry(
                    &self.registry,
                    &self.venue,
                    initial_balance,
                )
                .and_then(|sim| BacktestHostHandle::spawn(sim, ds, run_cfg))
            } else {
                velod::engine_adapters::spawn_backtest_host(&self.registry, decoder, run_cfg)
            }
            .map_err(|e| CommandError::new("replay_start_failed", e.to_string()))?,
        );
        let initial_status = handle.backtest_status();
        let mut status_rx = handle.subscribe_status();
        {
            let mut st = self.state.lock().await;
            st.active = Some(Arc::clone(&handle));
            st.last_status = Some(initial_status.clone());
            st.last_snapshot = Some(handle.snapshot());
        }

        // Spawn a lightweight completion watcher to report `replay_finished`.
        let reports = self.reports.clone();
        let handle_watch = Arc::clone(&handle);
        tokio::task::spawn_local(async move {
            loop {
                let s = status_rx.borrow().clone();
                if matches!(
                    s.state,
                    ReplayState::Completed | ReplayState::Stopped | ReplayState::Failed
                ) {
                    let snap = handle_watch.snapshot();
                    let net_pnl_money =
                        Money::from_decimal(snap.summary.realized_pnl, Currency::USDC())
                            .map(|m| m.to_string())
                            .unwrap_or_else(|_| format!("{} USDC", snap.summary.realized_pnl));
                    let comm_money = Money::from_decimal(snap.summary.total_fees, Currency::USDC())
                        .map(|m| m.to_string())
                        .unwrap_or_else(|_| format!("{} USDC", snap.summary.total_fees));
                    let summary_json = serde_json::json!({
                        "account": snap.account,
                        "net_realized_pnl": net_pnl_money,
                        "unrealized_pnl": snap.summary.unrealized_pnl.to_string(),
                        "commission": comm_money,
                        "fills_count": snap.summary.fill_count,
                        "max_drawdown": snap.summary.max_drawdown.to_string(),
                        "pending_unsubmitted_commands": snap.summary.pending_unsubmitted_commands,
                    });
                    let payload = serde_json::json!({
                        "event": "replay_finished",
                        "status": to_replay_status(&s),
                        "summary": summary_json,
                    });
                    reports.send(Report::Replay(payload));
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
        let active = {
            let st = self.state.lock().await;
            st.active.clone()
        };
        let Some(handle) = active else {
            return Ok(self.current_status().await);
        };
        // The handle already retains its terminal snapshot. A new input can replace it
        // before this stop reply returns to its caller.
        handle.stop().await
    }

    async fn active_handle(&self) -> Result<Arc<BacktestHostHandle>, CommandError> {
        let st = self.state.lock().await;
        st.active
            .clone()
            .ok_or_else(|| CommandError::new("replay_not_active", "No active replay job"))
    }

    async fn current_status(&self) -> BacktestRunStatus {
        let mut st = self.state.lock().await;
        if let Some(handle) = &st.active {
            let mut s = handle.backtest_status();
            s.configured_initial_balance = Some(st.initial_balance);
            let snap = handle.snapshot();
            st.last_status = Some(s.clone());
            st.last_snapshot = Some(snap);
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
            ..BacktestRunStatus::default()
        }
    }

    async fn current_replay_status(&self) -> ReplayStatus {
        let st = self.current_status().await;
        to_replay_status(&st)
    }

    /// Returns the latest live or post-completion [`BacktestSnapshot`].
    pub async fn latest_snapshot(&self) -> BacktestSnapshot {
        let st = self.state.lock().await;
        if let Some(handle) = &st.active {
            return handle.snapshot();
        }
        st.last_snapshot
            .clone()
            .unwrap_or_else(|| BacktestSnapshot {
                instrument: Some(self.default_instrument.clone()),
                ..BacktestSnapshot::default()
            })
    }

    /// Executes a CLI/strategy `query` or `use` or manual replay trading command.
    pub async fn execute_command(
        &self,
        command: &CompiledCommand,
        instrument_query: Option<&str>,
    ) -> Result<CommandResult, CommandError> {
        let mut result = CommandResult {
            command: command.clone(),
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: None,
        };

        match &command.action {
            velo_command::dsl::Action::Use { symbol } => {
                let inst = self.resolve_instrument(symbol)?;
                result.exchange = Some(ExchangeResult::Instrument(to_instrument_info(&inst)));
                return Ok(result);
            }
            velo_command::dsl::Action::Halt => {
                if let Ok(handle) = self.active_handle().await
                    && matches!(
                        handle.backtest_status().state,
                        ReplayState::Running | ReplayState::Paused
                    )
                {
                    match handle.execute_manual_command(command.clone(), None).await {
                        Ok(res) => return Ok(res),
                        Err(err) if err.code == "replay_not_active" => {}
                        Err(err) => return Err(err),
                    }
                }
                let status = self.risk_gate.set_paused(true, None)?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            velo_command::dsl::Action::Resume => {
                if let Ok(handle) = self.active_handle().await
                    && matches!(
                        handle.backtest_status().state,
                        ReplayState::Running | ReplayState::Paused
                    )
                {
                    match handle.execute_manual_command(command.clone(), None).await {
                        Ok(res) => return Ok(res),
                        Err(err) if err.code == "replay_not_active" => {}
                        Err(err) => return Err(err),
                    }
                }
                let status = self.risk_gate.set_paused(false, None)?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            velo_command::dsl::Action::Query {
                target,
                instrument,
                order_id,
                start_ms,
                end_ms,
                ..
            } => {
                // Snapshot and alias resolution must describe the same dataset.
                let _transition = self.transition.lock().await;
                let target = target.as_str();
                let selected = match target {
                    "instruments" | "status" | "risk" | "recovery" | "pending" => None,
                    _ => self.resolve_selection(
                        instrument.as_deref().or(command.instrument.as_deref()),
                        instrument_query,
                    )?,
                };
                let mut snap = self.latest_snapshot().await;
                if let Some(inst) = &selected {
                    let id = inst.id();
                    snap.orders.retain(|o| o.instrument_id == id);
                    snap.fills.retain(|o| o.instrument_id == id);
                    snap.positions.retain(|p| p.instrument_id == id);
                    snap.quote = snap.quotes.get(&id).copied();
                } else if target == "quote" && self.has_catalog() {
                    return Err(CommandError::new(
                        "instrument_required",
                        "Select an instrument with use or for",
                    ));
                }
                match target {
                    "instrument" => {
                        let inst = selected.ok_or_else(|| {
                            CommandError::new(
                                "instrument_required",
                                "Select an instrument first with `use <symbol>` or run `query instruments`.",
                            )
                        })?;
                        result.exchange =
                            Some(ExchangeResult::Instrument(to_instrument_info(&inst)));
                    }
                    "instruments" => {
                        let instruments: Vec<_> =
                            self.dataset.read().unwrap().as_ref().map_or_else(
                                || vec![to_instrument_info(&self.default_instrument)],
                                |ds| ds.instruments.iter().map(to_instrument_info).collect(),
                            );
                        result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                            page: 1,
                            page_size: 50,
                            total: instruments.len() as u32,
                            instruments,
                        }));
                    }
                    "quote" => {
                        let q = snap.quote.ok_or_else(|| {
                            CommandError::new(
                                "market_data_unavailable",
                                "No historical quote has been processed yet",
                            )
                        })?;
                        result.quote = Some(q);
                    }
                    "balance" | "balances" => {
                        let account = snap.account.ok_or_else(|| {
                            CommandError::new(
                                "account_not_configured",
                                "Start a replay job to initialize the simulated account",
                            )
                        })?;
                        result.exchange = Some(ExchangeResult::Account(account));
                    }
                    "positions" => {
                        result.exchange = Some(ExchangeResult::Positions(snap.positions));
                    }
                    "orders" => {
                        let open = snap
                            .orders
                            .into_iter()
                            .filter(|o| {
                                !matches!(
                                    o.order_status,
                                    nautilus_model::enums::OrderStatus::Filled
                                        | nautilus_model::enums::OrderStatus::Canceled
                                        | nautilus_model::enums::OrderStatus::Rejected
                                        | nautilus_model::enums::OrderStatus::Denied
                                        | nautilus_model::enums::OrderStatus::Expired
                                )
                            })
                            .collect();
                        result.exchange = Some(ExchangeResult::Orders(open));
                    }
                    "history" => {
                        result.exchange = Some(ExchangeResult::OrderHistory(snap.orders));
                    }
                    "order" => {
                        let id = order_id.as_deref().ok_or_else(|| {
                            CommandError::new("invalid_argument", "Order ID required")
                        })?;
                        let found = snap.orders.into_iter().find(|o| {
                            o.venue_order_id.as_str() == id
                                || o.client_order_id.is_some_and(|cid| cid.as_str() == id)
                        });
                        result.exchange = Some(ExchangeResult::OrderStatus(found));
                    }
                    "fills" => {
                        let mut fills: Vec<_> = snap
                            .fills
                            .into_iter()
                            .filter(|f| {
                                let ms = f.ts_event.as_millis();
                                start_ms.is_none_or(|s| ms >= s) && end_ms.is_none_or(|e| ms <= e)
                            })
                            .collect();
                        // Newest-first order matches legacy CLI `query fills` convention
                        fills.reverse();
                        result.exchange = Some(ExchangeResult::Fills(fills));
                    }
                    "status" | "recovery" => {
                        result.exchange = Some(ExchangeResult::RecoveryStatus(RecoveryStatus {
                            state: RecoveryState::Ready,
                            pending_count: 0,
                            native_unconfirmed_count: 0,
                            orphan_open_order_count: 0,
                            account_configured: true,
                            execution_connected: true,
                            last_error: None,
                            db: None,
                            nuke_task: None,
                        }));
                    }
                    "pending" => {
                        result.exchange = Some(ExchangeResult::PendingOrders(PendingOrders {
                            total: 0,
                            orders: vec![],
                        }));
                    }
                    "risk" => {
                        result.exchange = Some(ExchangeResult::RiskStatus(self.risk_gate.status()));
                    }
                    other => {
                        return Err(CommandError::new(
                            "unsupported_query",
                            format!(
                                "Unsupported query target {other:?} in {}",
                                Environment::Replay
                            ),
                        ));
                    }
                }
                return Ok(result);
            }
            _ => {}
        }

        // Revalidate the requesting window before looking up the active handle.
        let _guard = self.transition.lock().await;
        let instrument = self
            .resolve_selection(command.instrument.as_deref(), instrument_query)?
            .ok_or_else(|| {
                CommandError::new(
                    "instrument_required",
                    "Select a replay instrument with use or for",
                )
            })?;
        let id = instrument.id();
        let handle = self.active_handle().await?;
        drop(_guard);
        let mut canonical = command.clone();
        canonical.instrument = Some(id.to_string());
        handle
            .execute_manual_command(canonical, Some(id.to_string()))
            .await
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

fn to_instrument_info(inst: &InstrumentAny) -> InstrumentInfo {
    let product = match inst {
        InstrumentAny::CryptoPerpetual(_) => MarketProduct::Perpetual,
        _ => MarketProduct::Spot,
    };
    InstrumentInfo {
        symbol: inst.raw_symbol().as_str().to_owned(),
        instrument: inst.id(),
        product,
        price_increment: inst.price_increment(),
        size_increment: inst.size_increment(),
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
    use parquet::arrow::ArrowWriter;
    use tempfile::TempDir;
    use tokio::{task::LocalSet, time::timeout};
    use velo_command::dsl::compile as parse_command;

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
        use nautilus_common::cache::Cache;
        use nautilus_model::identifiers::ClientOrderId;
        use serde_json::json;
        use sha2::{Digest, Sha256};
        use velod::risk_gate::ProposedRiskOrder;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        LocalSet::new().block_on(&rt, async {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("book.parquet");
            write_test_l2_parquet(&path, &[(1000, "49999", "50001"), (3000, "49999", "50001")]);
            let hash = format!("{:x}", Sha256::digest(std::fs::read(path).unwrap()));
            let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
            let writer = Reporter::start().unwrap();
            let cap = dec("600");
            let mgr = ReplayJobManager::new(
                Arc::new(VenueRegistry::with_defaults()),
                writer.sender(),
                None,
                Some(cap),
            )
            .unwrap();
            let check_budget = || {
                // A full-cap admission against an empty cache isolates the ledger.
                for instrument_id in [btc, eth] {
                    let probe = ProposedRiskOrder {
                        instrument_id,
                        client_order_id: ClientOrderId::from("BUDGET-PROBE"),
                        reduce_only: false,
                        notional: Some(cap),
                    };
                    mgr.risk_gate
                        .admit(&Cache::default(), std::slice::from_ref(&probe))
                        .unwrap();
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
                mgr.load_catalog(dir.path()).await.unwrap();
                mgr.handle_replay(&ReplayCommand::Start).await.unwrap();
                timeout(Duration::from_secs(5), async {
                    while mgr.current_replay_status().await.frames == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                mgr.handle_replay(&ReplayCommand::Pause).await.unwrap();
                check_budget();
                for expr in [
                    "query instrument",
                    "buy 0.01",
                    "limit sell 0.01 at 50001",
                    "cancel all",
                ] {
                    let err = mgr
                        .execute_command(&parse_command(expr).unwrap(), Some(&eth.to_string()))
                        .await
                        .unwrap_err();
                    assert_eq!(err.code, "unknown_instrument", "{expr}");
                }
                check_budget();
                let snap = mgr.latest_snapshot().await;
                assert!(
                    snap.orders.is_empty() && snap.fills.is_empty() && snap.positions.is_empty()
                );
                mgr.handle_replay(&ReplayCommand::Stop).await.unwrap();
            }
        });
    }
}
