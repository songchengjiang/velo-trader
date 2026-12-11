//! Unified job manager for `--environment backtest` and `--environment replay`,
//! backed by Nautilus `BacktestEngine` ([`crate::backtest_host::BacktestHostHandle`]).
//!
//! Zero direct Hyperliquid coupling: resolves simulated venue configuration through
//! [`velo_venues::VenueRegistry`] and historical decoders through [`velo_replay::default_decoder_for_venue`].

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
    dsl::{BacktestCommand, BacktestInput, CompiledCommand, ReplayCommand, ReplayInput},
    protocol::{
        BacktestStatus, CommandError, CommandResult, Environment, ExchangeResult, InstrumentInfo,
        InstrumentPage, MarketProduct, PendingOrders, RecoveryState, RecoveryStatus, ReplayState,
        ReplayStatus,
    },
};
use velo_replay::{DEFAULT_CHUNK_FRAMES, ReplayReader};
use velo_venues::VenueRegistry;

use velod::{
    backtest_host::{
        BacktestHostHandle, BacktestRunConfig, BacktestRunMode, BacktestSnapshot,
        MountedBacktestStrategy, validate_historical_instrument,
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
    last_status: Option<BacktestStatus>,
    last_snapshot: Option<BacktestSnapshot>,
    pre_mounted: Vec<MountedBacktestStrategy>,
}

/// Manages configured inputs, pre-mounted TS strategies, active `BacktestEngine` jobs,
/// and cached snapshots for `--environment backtest` and `--environment replay`.
pub struct BacktestJobManager {
    environment: Environment,
    venue: Venue,
    registry: Arc<VenueRegistry>,
    execute_enabled: bool,
    reports: Reports,
    risk_gate: Arc<RiskAdmissionGate>,
    default_instrument: InstrumentAny,
    next_job_id: AtomicU64,
    state: Mutex<InnerState>,
}

impl BacktestJobManager {
    pub fn new(
        environment: Environment,
        registry: Arc<VenueRegistry>,
        execute_enabled: bool,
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
            environment,
            venue,
            registry,
            execute_enabled,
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

    /// Mounts a TS strategy either into the pre-mount queue (before `start`, zero missed frames)
    /// or dynamically into an active/paused replay engine.
    pub async fn mount_strategy(
        &self,
        strategy: MountedBacktestStrategy,
    ) -> Result<(), CommandError> {
        let active_handle = {
            let mut st = self.state.lock().await;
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

    /// Handles `backtest ...` / `bt ...` commands (`--environment backtest`).
    pub async fn handle_backtest(
        &self,
        command: &BacktestCommand,
    ) -> Result<BacktestStatus, CommandError> {
        match command {
            BacktestCommand::Input { spec } => self.configure_backtest_input(spec).await,
            BacktestCommand::Account { balance_usdc } => {
                self.configure_balance(*balance_usdc).await?;
                Ok(self.current_backtest_status().await)
            }
            BacktestCommand::Start => self.start_job(false).await,
            BacktestCommand::Stop => self.stop_job().await,
            BacktestCommand::Status { .. } => Ok(self.current_backtest_status().await),
        }
    }

    /// Handles `replay ...` commands (`--environment replay`).
    pub async fn handle_replay(
        &self,
        command: &ReplayCommand,
    ) -> Result<ReplayStatus, CommandError> {
        match command {
            ReplayCommand::Status { .. } => Ok(self.current_replay_status().await),
            ReplayCommand::Input { spec } => {
                self.require_replay_execute()?;
                let st = self.configure_replay_input(spec).await?;
                Ok(to_replay_status(&st))
            }
            ReplayCommand::Account { balance_usdc } => {
                self.require_replay_execute()?;
                self.configure_balance(*balance_usdc).await?;
                Ok(self.current_replay_status().await)
            }
            ReplayCommand::Start => {
                self.require_replay_execute()?;
                let st = self.start_job(true).await?;
                Ok(to_replay_status(&st))
            }
            ReplayCommand::Pause => {
                self.require_replay_execute()?;
                let handle = self.active_handle().await?;
                handle.pause().await
            }
            ReplayCommand::Resume => {
                self.require_replay_execute()?;
                let handle = self.active_handle().await?;
                handle.resume().await
            }
            ReplayCommand::Stop => {
                self.require_replay_execute()?;
                let st = self.stop_job().await?;
                Ok(to_replay_status(&st))
            }
        }
    }

    fn require_replay_execute(&self) -> Result<(), CommandError> {
        if self.environment == Environment::Replay && !self.execute_enabled {
            return Err(CommandError::new(
                "replay_execution_disabled",
                "Start velod with --environment replay --execute to run replay jobs",
            ));
        }
        Ok(())
    }

    async fn configure_backtest_input(
        &self,
        input: &BacktestInput,
    ) -> Result<BacktestStatus, CommandError> {
        self.validate_input(&input.path, input.from, input.to)
            .await?;
        let mut st = self.state.lock().await;
        if let Some(active) = &st.active
            && matches!(
                active.backtest_status().state,
                ReplayState::Running | ReplayState::Paused
            )
        {
            return Err(CommandError::new(
                "backtest_already_running",
                "Stop the running backtest before changing its input",
            ));
        }
        st.input = Some(ConfiguredInput {
            path: input.path.clone(),
            from_ms: input.from,
            to_ms: input.to,
            speed: Decimal::ONE,
            latency_ms: input.latency_ms,
        });
        Ok(BacktestStatus {
            state: ReplayState::Idle,
            job_id: None,
            frames: 0,
            time_ms: None,
            error: None,
            configured_initial_balance: Some(st.initial_balance),
            job_initial_balance: None,
            summary: None,
        })
    }

    async fn configure_replay_input(
        &self,
        input: &ReplayInput,
    ) -> Result<BacktestStatus, CommandError> {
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
            latency_ms: 0,
        });
        st.active = None;
        st.last_status = None;
        st.last_snapshot = None;
        Ok(BacktestStatus {
            state: ReplayState::Ready,
            configured_initial_balance: Some(st.initial_balance),
            ..BacktestStatus::default()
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

    async fn start_job(&self, replay_mode: bool) -> Result<BacktestStatus, CommandError> {
        let (input, initial_balance, strategies) = {
            let mut st = self.state.lock().await;
            if let Some(active) = &st.active {
                let s = active.backtest_status();
                if matches!(s.state, ReplayState::Running | ReplayState::Paused) {
                    return Err(CommandError::new(
                        if replay_mode {
                            "replay_already_running"
                        } else {
                            "backtest_already_running"
                        },
                        "A job is already active; stop it before starting another",
                    ));
                }
            }
            let input = st.input.clone().ok_or_else(|| {
                CommandError::new(
                    if replay_mode {
                        "replay_input_required"
                    } else {
                        "backtest_input_required"
                    },
                    if replay_mode {
                        "Configure an input Parquet file with `replay input <path> from <ms> to <ms>` first"
                    } else {
                        "Configure an input Parquet file with `backtest input <path> from <ms> to <ms>` first"
                    },
                )
            })?;
            let strategies = std::mem::take(&mut st.pre_mounted);
            (input, st.initial_balance, strategies)
        };

        let job_id = self.next_job_id.fetch_add(1, Ordering::Relaxed);
        let decoder = velo_replay::default_decoder_for_venue(self.venue)
            .map_err(|e| CommandError::new("replay_init_failed", e.to_string()))?;
        let mode = if replay_mode {
            BacktestRunMode::Replay { speed: input.speed }
        } else {
            BacktestRunMode::Batch {
                chunk_frames: DEFAULT_CHUNK_FRAMES,
            }
        };
        let trader_id = TraderId::from(if replay_mode {
            "TRADER-REPLAY"
        } else {
            "TRADER-BT"
        });
        let run_cfg = BacktestRunConfig {
            job_id,
            trader_id,
            venue: self.venue,
            parquet_path: input.path,
            from_ms: input.from_ms,
            to_ms: input.to_ms,
            initial_balance,
            mode,
            risk_gate: (*self.risk_gate).clone(),
            strategies,
            latency_ms: input.latency_ms,
        };

        let handle = Arc::new(
            BacktestHostHandle::spawn(&self.registry, decoder, run_cfg)
                .map_err(|e| CommandError::new("backtest_start_failed", e.to_string()))?,
        );
        let initial_status = handle.backtest_status();
        let mut status_rx = handle.subscribe_status();
        {
            let mut st = self.state.lock().await;
            st.active = Some(Arc::clone(&handle));
            st.last_status = Some(initial_status.clone());
            st.last_snapshot = Some(handle.snapshot());
        }

        // Spawn a lightweight completion watcher to report `replay_finished` / `backtest_finished`.
        let reports = self.reports.clone();
        let handle_watch = Arc::clone(&handle);
        let env = self.environment;
        tokio::task::spawn_local(async move {
            loop {
                let s = status_rx.borrow().clone();
                if matches!(
                    s.state,
                    ReplayState::Completed | ReplayState::Stopped | ReplayState::Failed
                ) {
                    let snap = handle_watch.snapshot();
                    let event_name = if env == Environment::Replay {
                        "replay_finished"
                    } else {
                        "backtest_finished"
                    };
                    let net_pnl_money = Money::from_decimal(
                        snap.summary.realized_pnl,
                        Currency::USDC(),
                    )
                    .map(|m| m.to_string())
                    .unwrap_or_else(|_| format!("{} USDC", snap.summary.realized_pnl));
                    let comm_money = Money::from_decimal(
                        snap.summary.total_fees,
                        Currency::USDC(),
                    )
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
                        "event": event_name,
                        "status": to_replay_status(&s),
                        "backtest_status": s,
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

    async fn stop_job(&self) -> Result<BacktestStatus, CommandError> {
        let active = {
            let st = self.state.lock().await;
            st.active.clone()
        };
        let Some(handle) = active else {
            return Ok(self.current_backtest_status().await);
        };
        let status = handle.stop().await?;
        let snap = handle.snapshot();
        let mut st = self.state.lock().await;
        st.last_status = Some(status.clone());
        st.last_snapshot = Some(snap);
        Ok(status)
    }

    async fn active_handle(&self) -> Result<Arc<BacktestHostHandle>, CommandError> {
        let st = self.state.lock().await;
        st.active.clone().ok_or_else(|| {
            CommandError::new("replay_not_active", "No active replay or backtest job")
        })
    }

    async fn current_backtest_status(&self) -> BacktestStatus {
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
        BacktestStatus {
            state: if self.environment == Environment::Replay && st.input.is_some() {
                ReplayState::Ready
            } else {
                ReplayState::Idle
            },
            configured_initial_balance: Some(st.initial_balance),
            ..BacktestStatus::default()
        }
    }

    async fn current_replay_status(&self) -> ReplayStatus {
        let st = self.current_backtest_status().await;
        to_replay_status(&st)
    }

    /// Returns the latest live or post-completion [`BacktestSnapshot`].
    pub async fn latest_snapshot(&self) -> BacktestSnapshot {
        let st = self.state.lock().await;
        if let Some(handle) = &st.active {
            return handle.snapshot();
        }
        st.last_snapshot.clone().unwrap_or_else(|| BacktestSnapshot {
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
                                "Start a backtest or replay job to initialize the simulated account",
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
                                || o.client_order_id
                                    .is_some_and(|cid| cid.as_str() == id)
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
                            format!("Unsupported query target {other:?} in {}", self.environment),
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

fn to_replay_status(s: &BacktestStatus) -> ReplayStatus {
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
