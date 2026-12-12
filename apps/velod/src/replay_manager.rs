//! Replay job manager for `--environment replay`, backed by Nautilus `BacktestEngine`
//! ([`velod::backtest_host::BacktestHostHandle`]).
//!
//! Zero direct Hyperliquid coupling: resolves simulated venue configuration through
//! [`velo_venues::VenueRegistry`] and historical decoders through [`velo_replay::default_decoder_for_venue`].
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
    identifiers::{TraderId, Venue},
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
use velo_replay::ReplayReader;
use velo_venues::VenueRegistry;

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
        let decoder = velo_replay::default_decoder_for_venue(venue)?;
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

    /// Resolves a symbol query against the configured historical instrument.
    pub fn resolve_instrument(&self, query: &str) -> Result<InstrumentAny, CommandError> {
        validate_historical_instrument(&self.default_instrument, query)?;
        Ok(self.default_instrument.clone())
    }

    /// Mounts a TS strategy either into the pre-mount queue (before `replay start`, zero missed
    /// frames) or dynamically into an active/paused replay engine.
    #[cfg(test)]
    pub async fn mount_strategy(
        &self,
        strategy: MountedBacktestStrategy,
    ) -> Result<(), CommandError> {
        self.mount_strategy_with_gate(strategy, velod::bridge::MountActivationGate::committed())
            .await
    }

    /// Mounts a TS strategy with a 3-state [`velod::bridge::MountActivationGate`] carried directly
    /// inside [`MountedBacktestStrategy`] through both pre-mount storage and `BacktestEngine`.
    pub async fn mount_strategy_with_gate(
        &self,
        mut strategy: MountedBacktestStrategy,
        activation_gate: velod::bridge::MountActivationGate,
    ) -> Result<(), CommandError> {
        strategy.activation_gate = activation_gate;
        let active_handle = {
            let mut st = self.state.lock().await;
            if strategy.activation_gate.is_cancelled() {
                let _ = std::thread::Builder::new()
                    .name("velo-replay-cancel-drop".into())
                    .spawn(move || drop(strategy));
                return Err(CommandError::new(
                    "handover_timeout",
                    "Replay strategy mount canceled before attachment",
                ));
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

    /// Best-effort non-blocking cleanup for a timed-out replay mount: removes any pre-mounted entry
    /// for `strategy_id` and enqueues a non-blocking detach on any active replay engine.
    pub async fn enqueue_detach_strategy(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
    ) {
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
        if let Some(removed) = removed_premount {
            let _ = std::thread::Builder::new()
                .name("velo-replay-cancel-drop".into())
                .spawn(move || drop(removed));
        }
        if let Some(handle) = active_handle {
            handle.enqueue_detach_strategy(strategy_id);
        }
    }

    /// Returns `true` when `strategy_id` is currently waiting in the pre-mount queue (not yet
    /// attached to a running `BacktestEngine`, so custom commands must remain read-only).
    pub async fn is_pre_mounted(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
    ) -> bool {
        self.state
            .lock()
            .await
            .pre_mounted
            .iter()
            .any(|s| s.strategy_id == strategy_id)
    }

    /// Triggers out-of-band strategy control processing (`strat set` / `strat cmd`) for a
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
                if strat.activation_gate.is_cancelled() {
                    let _ = std::thread::Builder::new()
                        .name("velo-replay-cancel-drop".into())
                        .spawn(move || drop(strat));
                    return Err(CommandError::new(
                        "strategy_control_unavailable",
                        "Replay strategy mount was cancelled",
                    ));
                }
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
                    // Drop the faulted pre-mounted strategy on a non-Tokio thread instead of
                    // leaving a dead handler in `pre_mounted`.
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

    /// Cancels all open orders belonging to `strategy_id` in replay mode (zero if pre-mounted).
    pub async fn cancel_strategy_orders(
        &self,
        strategy_id: nautilus_model::identifiers::StrategyId,
        instrument_id: nautilus_model::identifiers::InstrumentId,
    ) -> Result<usize, CommandError> {
        let active_handle = {
            let st = self.state.lock().await;
            if st.pre_mounted.iter().any(|s| s.strategy_id == strategy_id) {
                return Ok(0);
            }
            st.active.clone()
        };
        if let Some(handle) = active_handle
            && matches!(
                handle.backtest_status().state,
                ReplayState::Running | ReplayState::Paused
            )
        {
            return handle
                .cancel_strategy_orders(strategy_id, instrument_id)
                .await;
        }
        Ok(0)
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

    /// Handles `replay ...` commands (`--environment replay`).
    pub async fn handle_replay(
        &self,
        command: &ReplayCommand,
    ) -> Result<ReplayStatus, CommandError> {
        match command {
            ReplayCommand::Status { .. } => Ok(self.current_replay_status().await),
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
        st.input = Some(ConfiguredInput {
            path: input.path.clone(),
            from_ms: input.from,
            to_ms: input.to,
            speed: input.speed,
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
                    "Configure an input Parquet file with `replay input <path> from <ms> to <ms>` first",
                )
            })?;
            let raw_strategies = std::mem::take(&mut st.pre_mounted);
            let mut strategies = Vec::with_capacity(raw_strategies.len());
            let mut cancelled = Vec::new();
            for strat in raw_strategies {
                if strat.activation_gate.is_cancelled() {
                    cancelled.push(strat);
                } else {
                    strategies.push(strat);
                }
            }
            if !cancelled.is_empty() {
                let _ = std::thread::Builder::new()
                    .name("velo-replay-cancel-drop".into())
                    .spawn(move || drop(cancelled));
            }
            (input, st.initial_balance, strategies)
        };

        let started_gates: Vec<(
            nautilus_model::identifiers::StrategyId,
            velod::bridge::MountActivationGate,
        )> = strategies
            .iter()
            .map(|s| (s.strategy_id, s.activation_gate.clone()))
            .collect();

        let job_id = self.next_job_id.fetch_add(1, Ordering::Relaxed);
        let decoder = velo_replay::default_decoder_for_venue(self.venue)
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
            latency_ms: 0,
        };

        let handle = Arc::new(
            BacktestHostHandle::spawn(&self.registry, decoder, run_cfg)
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
        // If any pre-mounted handover strategy's activation gate was cancelled concurrently while
        // `replay start` was spawning (before `st.active` was published), enqueue detach now.
        for (sid, gate) in started_gates {
            if gate.is_cancelled() {
                handle.enqueue_detach_strategy(sid);
            }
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
                let status = self.risk_gate.set_paused(true, None)?;
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            velo_command::dsl::Action::Resume => {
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
                let effective = instrument.as_deref().or(instrument_query);
                let target = target.as_str();
                if let Some(query) = effective
                    && matches!(
                        target,
                        "quote"
                            | "balance"
                            | "balances"
                            | "positions"
                            | "orders"
                            | "algos"
                            | "history"
                            | "order"
                            | "fills"
                    )
                {
                    validate_historical_instrument(&self.default_instrument, query)?;
                }
                let snap = self.latest_snapshot().await;
                match target {
                    "instrument" => {
                        let q = effective.ok_or_else(|| {
                            CommandError::new(
                                "instrument_required",
                                "Select an instrument first with `use <symbol>` or run `query instruments`.",
                            )
                        })?;
                        let inst = self.resolve_instrument(q)?;
                        result.exchange =
                            Some(ExchangeResult::Instrument(to_instrument_info(&inst)));
                    }
                    "instruments" => {
                        let info = to_instrument_info(&self.default_instrument);
                        result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                            page: 1,
                            page_size: 50,
                            total: 1,
                            instruments: vec![info],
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
                    "algos" => {
                        result.exchange = Some(ExchangeResult::SmartOrders(snap.smart_orders));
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

        // Interactive manual trading command routed to the running BacktestHostHandle
        let handle = self.active_handle().await?;
        handle
            .execute_manual_command(command.clone(), instrument_query.map(str::to_owned))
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
