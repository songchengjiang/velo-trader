//! Unified Nautilus [`BacktestEngine`] host powering both `--environment backtest`
//! (full-speed streaming batch) and `--environment replay` (time-sliced streaming with
//! speed throttling, pause/resume/stop, and interactive manual order insertion).
//!
//! Architecture Decisions D1, D3 & Production Invariants #4, #5:
//! - Completely replaces the legacy self-rolled `SimVenue`.
//! - Consumes a host-injected [`SimulatedVenueSpec`] (`BookType::L2_MBP`) — zero exchange coupling.
//! - Pre-mounts permanent `VeloManualDesk` (`VELO-MANUAL-001`) and all configured
//!   `VeloStrategyBridge (BridgeMode::Backtest)` strategies BEFORE feeding any frames
//!   (guaranteed zero missed frames, including Frame 0).
//! - Runs on a dedicated OS thread with its own thread-local Nautilus `ACTOR_REGISTRY` and
//!   `MessageBus`, communicating with the async daemon via channels and snapshots.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use nautilus_backtest::{
    config::{BacktestEngineConfig, SimulatedVenueConfig as NautilusSimulatedVenueConfig},
    engine::BacktestEngine,
    modules::{
        AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleHandle,
        SimulationModuleResult,
    },
};
use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    msgbus::{self, TypedHandler},
};
use nautilus_core::UnixNanos;
use nautilus_execution::models::fee::{FeeModelHandle, MakerTakerFeeModel};
use nautilus_model::{
    accounts::Account,
    data::{Data, HasTsInit, QuoteTick},
    enums::{AccountType, BookType, OmsType, OrderSide, OrderStatus, PositionSide},
    events::{AccountState, OrderEventAny},
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Currency, Money},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use tokio::sync::{mpsc, oneshot, watch};
use ustr::Ustr;
use velo_command::{
    dsl::{Action, CompiledCommand},
    protocol::{
        BacktestSummary, CancelBatchItem, CancelBatchResult, CancelBatchStatus, CancelResult,
        CommandError, CommandResult, ExchangeResult, ReplayState, ReplayStatus,
    },
};

pub mod funding;
use funding::{FundingClock, FundingPlan};

/// Venue-agnostic simulated exchange specification for `BacktestEngine` runs.
#[derive(Clone, Debug)]
pub struct SimulatedVenueSpec {
    pub venue: Venue,
    pub oms_type: OmsType,
    pub account_type: AccountType,
    pub book_type: BookType,
    pub starting_balances: Vec<Money>,
    pub base_currency: Option<Currency>,
    pub default_leverage: Decimal,
    pub maker_fee: Decimal,
    pub taker_fee: Decimal,
}

/// Chunked batch of historical Nautilus market-data items yielded by [`BacktestDataStream`].
#[derive(Clone, Debug)]
pub struct BacktestDataBatch {
    pub data: Vec<Data>,
    /// Sequence metadata in quote delivery order (QuoteTick has no sequence field).
    pub quote_frames: Vec<(InstrumentId, u64)>,
    pub first_time_ms: u64,
    pub last_time_ms: u64,
    pub frames: u64,
}

/// Single decoded historical frame yielded for wall-clock paced replay execution.
#[derive(Clone, Debug)]
pub struct BacktestDecodedFrame {
    pub time_ms: u64,
    pub data: Vec<Data>,
    /// Sequence metadata in quote delivery order (QuoteTick has no sequence field).
    pub quote_frames: Vec<(InstrumentId, u64)>,
}

/// Streaming historical market-data reader consumed on `BacktestEngine`'s dedicated OS thread.
pub trait BacktestDataStream {
    /// Drain optional indicator history before reading the active stream.
    fn next_warmup_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        Ok(None)
    }

    /// Reads the next chunked batch for full-speed batch backtesting.
    ///
    /// # Errors
    ///
    /// Returns an error if reading or decoding historical data fails.
    fn next_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>>;

    /// Reads the next single decoded frame for paced interactive replay.
    ///
    /// # Errors
    ///
    /// Returns an error if reading or decoding historical data fails.
    fn next_decoded_frame(&mut self) -> anyhow::Result<Option<BacktestDecodedFrame>>;
}

/// Factory opening a [`BacktestDataStream`] on `BacktestEngine`'s dedicated OS thread.
pub trait BacktestDataSource: Send + 'static {
    /// Returns the Nautilus instrument definition associated with this historical dataset.
    fn instrument(&self) -> &InstrumentAny;
    fn instruments(&self) -> Vec<InstrumentAny> {
        vec![self.instrument().clone()]
    }
    fn record_ledger(&self) -> bool {
        false
    }
    /// Batch runs require evidence whenever an open position crosses an
    /// hourly boundary. Only an explicit disabled experiment returns None.
    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        Ok(Some(FundingPlan::default()))
    }
    fn binding_ids(&self) -> Vec<String> {
        Vec::new()
    }
    fn validate_subscription(&self, _: &BridgeSubscriptions) -> anyhow::Result<()> {
        Ok(())
    }

    /// Opens a streaming reader over `parquet_path` in `[from_ms, to_ms)` with `chunk_frames`.
    ///
    /// # Errors
    ///
    /// Returns an error if the historical file cannot be opened or validated.
    fn open_stream(
        self: Box<Self>,
        parquet_path: &Path,
        from_ms: u64,
        to_ms: u64,
        chunk_frames: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>>;
}

use crate::{
    bridge::{
        BacktestStepHandler, BacktestStepHandlerFactory, BridgeSubscriptions, BridgeTelemetry,
        VeloStrategyBridge,
    },
    manual_desk::{MANUAL_DESK_STRATEGY_ID, ManualDeskWaiters, VeloManualDesk},
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
    risk_gate::RiskAdmissionGate,
};

/// Status snapshot of a running or completed [`BacktestHostHandle`] job.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct BacktestRunStatus {
    pub state: ReplayState,
    pub job_id: Option<u64>,
    pub frames: u64,
    pub time_ms: Option<u64>,
    pub error: Option<String>,
    pub configured_initial_balance: Option<Money>,
    pub job_initial_balance: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<BacktestSummary>,
}

/// Execution mode for [`BacktestHost`].
#[derive(Clone, Debug)]
pub enum BacktestRunMode {
    /// Full-speed streaming chunked execution (`velo-runner run`).
    Batch { chunk_frames: usize },
    /// Wall-clock paced 1-frame streaming execution with interactive pause/resume/manual orders
    /// (`velod --environment replay`).
    Replay { speed: Decimal },
}

/// Strategy handler representation attached to a [`MountedBacktestStrategy`].
pub enum MountedHandler {
    /// Pre-constructed `Send` handler (used by `velod` `replay` subprocess hosts and test doubles).
    Ready {
        subscriptions: BridgeSubscriptions,
        handler: Box<dyn BacktestStepHandler + Send>,
    },
    /// Single-init factory constructed on `BacktestEngine`'s dedicated OS thread
    /// (used by in-process V8 `velo-runner run`).
    Factory(Box<dyn BacktestStepHandlerFactory>),
}

/// Pre-mounted TS strategy specification attached before `BacktestEngine` starts.
pub struct MountedBacktestStrategy {
    pub strategy_id: StrategyId,
    pub handler: MountedHandler,
    pub telemetry: BridgeTelemetry,
}

/// Configuration for starting a [`BacktestHost`] run.
pub struct BacktestRunConfig {
    pub job_id: u64,
    pub trader_id: TraderId,
    pub venue: Venue,
    pub parquet_path: PathBuf,
    pub from_ms: u64,
    pub to_ms: u64,
    pub initial_balance: Money,
    pub latency_ms: u64,
    pub mode: BacktestRunMode,
    pub risk_gate: RiskAdmissionGate,
    pub strategies: Vec<MountedBacktestStrategy>,
}

/// O(1)-memory periodic mark-to-market equity bucket return statistics for Sharpe evaluation.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct BacktestReturnStats {
    pub bucket_ms: u64,
    pub sample_count: u64,
    pub mean_return: Option<f64>,
    pub std_dev: Option<f64>,
    pub annualization_periods_per_year: f64,
    pub sharpe: Option<f64>,
    #[serde(default)]
    pub sharpe_unavailable_reason: Option<String>,
    #[serde(default)]
    pub peak_drawdown_pct: Option<Decimal>,
}

/// Online O(1)-memory Welford accumulator over periodic mark-to-market equity buckets.
#[derive(Clone, Debug)]
pub struct ReturnBucketAccumulator {
    bucket_ms: u64,
    prev_closed_equity: f64,
    current_bucket: Option<u64>,
    current_bucket_equity: f64,
    peak_equity: Decimal,
    peak_drawdown_pct: Decimal,
    sample_count: u64,
    mean: f64,
    m2: f64,
    non_positive_equity: bool,
    non_finite_return: bool,
}

impl ReturnBucketAccumulator {
    /// Creates a new accumulator for `bucket_ms` (> 0) seeded with `initial_equity`.
    #[must_use]
    pub fn new(bucket_ms: u64, initial_equity: Decimal) -> Self {
        let bucket_ms = bucket_ms.max(1);
        let init = initial_equity.to_f64().unwrap_or(f64::NAN);
        let valid_positive_init = init.is_finite() && init > 0.0;
        Self {
            bucket_ms,
            prev_closed_equity: init,
            current_bucket: None,
            current_bucket_equity: init,
            peak_equity: if initial_equity > Decimal::ZERO {
                initial_equity
            } else {
                Decimal::ZERO
            },
            peak_drawdown_pct: Decimal::ZERO,
            sample_count: 0,
            mean: 0.0,
            m2: 0.0,
            non_positive_equity: !valid_positive_init,
            non_finite_return: false,
        }
    }

    fn update_peak_drawdown(&mut self, equity: Decimal) {
        if equity > self.peak_equity {
            self.peak_equity = equity;
        }
        if self.peak_equity > Decimal::ZERO {
            let dd = self.peak_equity - equity;
            if dd > Decimal::ZERO
                && let Some(ratio) = dd.checked_div(self.peak_equity)
                && let Some(pct) = ratio.checked_mul(Decimal::from(100))
                && pct > self.peak_drawdown_pct
            {
                self.peak_drawdown_pct = pct;
            }
        }
    }

    /// Merges `count` intervening flat `0.0`-return buckets in O(1) time and O(1) memory
    /// using Chan's parallel Welford merge formula.
    fn merge_zero_returns(&mut self, count: u64) {
        if count == 0 {
            return;
        }
        if !self.prev_closed_equity.is_finite() || self.prev_closed_equity <= 0.0 {
            self.non_positive_equity = true;
            return;
        }
        let n_old = self.sample_count;
        let Some(n_new) = n_old.checked_add(count) else {
            self.non_finite_return = true;
            return;
        };
        if n_old == 0 {
            self.sample_count = n_new;
            self.mean = 0.0;
            self.m2 = 0.0;
            return;
        }
        let n_f = n_old as f64;
        let k_f = count as f64;
        let n_new_f = n_new as f64;
        let delta = -self.mean;
        let new_mean = self.mean * (n_f / n_new_f);
        let new_m2 = self.m2 + delta * delta * n_f * (k_f / n_new_f);
        if !new_mean.is_finite() || !new_m2.is_finite() {
            self.non_finite_return = true;
            return;
        }
        self.sample_count = n_new;
        self.mean = new_mean;
        self.m2 = new_m2;
    }

    /// Records a mark-to-market equity observation at `ts_ms`.
    pub fn record_equity(&mut self, ts_ms: u64, equity: Decimal) {
        let bucket = ts_ms / self.bucket_ms;
        let eq = equity.to_f64().unwrap_or(f64::NAN);
        self.update_peak_drawdown(equity);
        match self.current_bucket {
            None => {
                self.current_bucket = Some(bucket);
                self.current_bucket_equity = eq;
            }
            Some(cur) if bucket <= cur => {
                self.current_bucket_equity = eq;
            }
            Some(cur) => {
                let closing_eq = self.current_bucket_equity;
                self.close_bucket(closing_eq);
                let gap = bucket - cur - 1;
                if gap > 0 {
                    self.merge_zero_returns(gap);
                }
                self.current_bucket = Some(bucket);
                self.current_bucket_equity = eq;
            }
        }
    }

    fn close_bucket(&mut self, ending_equity: f64) {
        if !self.prev_closed_equity.is_finite() || self.prev_closed_equity <= 0.0 {
            self.non_positive_equity = true;
            self.prev_closed_equity = ending_equity;
            return;
        }
        if !ending_equity.is_finite() {
            self.non_finite_return = true;
            self.prev_closed_equity = ending_equity;
            return;
        }
        let ret = (ending_equity - self.prev_closed_equity) / self.prev_closed_equity;
        self.prev_closed_equity = ending_equity;
        if !ret.is_finite() {
            self.non_finite_return = true;
            return;
        }
        self.sample_count += 1;
        let delta = ret - self.mean;
        self.mean += delta / (self.sample_count as f64);
        let delta2 = ret - self.mean;
        self.m2 += delta * delta2;
    }

    /// Finalizes the open bucket (using `final_equity` when available) and computes statistics.
    #[must_use]
    pub fn finalize(&mut self, final_equity: Option<Decimal>) -> BacktestReturnStats {
        if let Some(eq) = final_equity {
            self.update_peak_drawdown(eq);
        }
        if self.current_bucket.take().is_some() {
            let closing_eq = final_equity
                .and_then(|d| d.to_f64())
                .unwrap_or(self.current_bucket_equity);
            self.close_bucket(closing_eq);
        }

        let annualization_periods_per_year = (365.0 * 86_400_000.0) / (self.bucket_ms as f64);
        let mean_return = (self.sample_count >= 1 && self.mean.is_finite()).then_some(self.mean);
        let std_dev = if self.sample_count >= 2 {
            let variance = (self.m2 / (self.sample_count - 1) as f64).max(0.0);
            let sd = variance.sqrt();
            sd.is_finite().then_some(sd)
        } else {
            None
        };

        let (sharpe, sharpe_unavailable_reason) = if self.non_positive_equity {
            (None, Some("non_positive_equity".to_owned()))
        } else if self.non_finite_return {
            (None, Some("non_finite_return".to_owned()))
        } else if self.sample_count < 2 {
            (None, Some("insufficient_return_samples".to_owned()))
        } else {
            match (mean_return, std_dev) {
                (Some(mean), Some(sd)) if sd > 0.0 => {
                    let s = (mean / sd) * annualization_periods_per_year.sqrt();
                    if s.is_finite() {
                        (Some(s), None)
                    } else {
                        (None, Some("non_finite_sharpe".to_owned()))
                    }
                }
                (Some(_), Some(_)) => (None, Some("zero_return_variance".to_owned())),
                _ => (None, Some("non_finite_return".to_owned())),
            }
        };

        let peak_drawdown_pct = Some(if self.peak_drawdown_pct.is_zero() {
            Decimal::ZERO
        } else {
            self.peak_drawdown_pct.normalize()
        });

        BacktestReturnStats {
            bucket_ms: self.bucket_ms,
            sample_count: self.sample_count,
            mean_return,
            std_dev,
            annualization_periods_per_year,
            sharpe,
            sharpe_unavailable_reason,
            peak_drawdown_pct,
        }
    }
}

/// Read-only snapshot retained during and after a `backtest` / `replay` run for `query *`.
#[derive(Clone, Debug, Default)]
pub struct BacktestSnapshot {
    pub instrument: Option<InstrumentAny>,
    pub quote: Option<QuoteTick>,
    pub quotes: BTreeMap<InstrumentId, QuoteTick>,
    pub ledger: Vec<serde_json::Value>,
    pub attribution: funding::Attribution,
    pub account: Option<AccountState>,
    pub orders: Vec<OrderStatusReport>,
    pub fills: Vec<FillReport>,
    pub positions: Vec<PositionStatusReport>,
    pub summary: BacktestSummary,
    pub return_stats: Option<BacktestReturnStats>,
}

/// Control request sent to an active [`BacktestHostHandle`].
#[allow(clippy::large_enum_variant)]
pub enum BacktestControl {
    Pause {
        reply: oneshot::Sender<Result<ReplayStatus, CommandError>>,
    },
    Resume {
        reply: oneshot::Sender<Result<ReplayStatus, CommandError>>,
    },
    Stop {
        reply: oneshot::Sender<Result<BacktestRunStatus, CommandError>>,
    },
    AttachStrategy {
        strategy: MountedBacktestStrategy,
        reply: oneshot::Sender<Result<(), CommandError>>,
    },
    PollStrategyControls {
        strategy_id: StrategyId,
        reply: oneshot::Sender<Result<(), CommandError>>,
    },
    PauseStrategy {
        strategy_id: StrategyId,
        reply: oneshot::Sender<Result<(), CommandError>>,
    },
    ResumeStrategy {
        strategy_id: StrategyId,
        reply: oneshot::Sender<Result<(), CommandError>>,
    },
    DetachStrategy {
        strategy_id: StrategyId,
        reply: oneshot::Sender<Result<(), CommandError>>,
    },
    ManualCommand {
        command: CompiledCommand,
        instrument: Option<String>,
        reply: oneshot::Sender<Result<CommandResult, CommandError>>,
    },
}

/// Handle to a running or completed `BacktestEngine` job on its dedicated OS thread.
pub struct BacktestHostHandle {
    pub job_id: u64,
    status_rx: watch::Receiver<BacktestRunStatus>,
    snapshot: Arc<Mutex<BacktestSnapshot>>,
    control_tx: mpsc::UnboundedSender<BacktestControl>,
    stop_flag: Arc<AtomicBool>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl Drop for BacktestHostHandle {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::SeqCst);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl BacktestHostHandle {
    /// Spawns a new `BacktestEngine` job on a dedicated OS thread with the given venue spec and
    /// historical data source.
    pub fn spawn<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
    ) -> anyhow::Result<Self> {
        Self::spawn_with_stop_flag(venue_cfg, source, cfg, Arc::new(AtomicBool::new(false)))
    }

    /// Spawns a new `BacktestEngine` job sharing a caller-supplied external cancellation flag
    /// (observed by both the engine loop and in-process V8 strategy watchdogs).
    pub fn spawn_with_stop_flag<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
        stop_flag: Arc<AtomicBool>,
    ) -> anyhow::Result<Self> {
        Self::spawn_with_options(venue_cfg, source, cfg, stop_flag, None)
    }

    /// Spawns a new `BacktestEngine` job sharing an external cancellation flag and optional
    /// periodic return bucket size in milliseconds for O(1)-memory Sharpe statistics.
    ///
    /// # Errors
    ///
    /// Fails closed before spawning the backtest thread if `return_bucket_ms == Some(0)` or if
    /// `venue_cfg`, `source`, and `cfg` disagree on venue, starting balance, or currency.
    pub fn spawn_with_options<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
        stop_flag: Arc<AtomicBool>,
        return_bucket_ms: Option<u64>,
    ) -> anyhow::Result<Self> {
        if let Some(bucket_ms) = return_bucket_ms
            && bucket_ms == 0
        {
            anyhow::bail!("return_bucket_ms must be greater than zero");
        }
        for inst in source.instruments() {
            validate_spawn_config(&venue_cfg, &inst, &cfg)?;
        }

        let initial_status = BacktestRunStatus {
            state: ReplayState::Running,
            job_id: Some(cfg.job_id),
            frames: 0,
            time_ms: None,
            error: None,
            configured_initial_balance: Some(cfg.initial_balance),
            job_initial_balance: Some(cfg.initial_balance),
            summary: None,
        };
        let (status_tx, status_rx) = watch::channel(initial_status);
        let snapshot = Arc::new(Mutex::new(BacktestSnapshot {
            instrument: Some(source.instrument().clone()),
            summary: BacktestSummary {
                initial_balance: Some(cfg.initial_balance),
                ..BacktestSummary::default()
            },
            ..BacktestSnapshot::default()
        }));
        let (control_tx, control_rx) = mpsc::unbounded_channel();

        let snap_clone = Arc::clone(&snapshot);
        let stop_clone = Arc::clone(&stop_flag);
        let job_id = cfg.job_id;
        let boxed_source: Box<dyn BacktestDataSource> = Box::new(source);

        let join = std::thread::Builder::new()
            .name(format!("velo-backtest-{job_id}"))
            .spawn(move || {
                let run_res = run_engine_thread(
                    venue_cfg,
                    boxed_source,
                    cfg,
                    &status_tx,
                    &snap_clone,
                    control_rx,
                    &stop_clone,
                    return_bucket_ms,
                );
                if let Err(err) = run_res {
                    status_tx.send_modify(|s| {
                        s.state = ReplayState::Failed;
                        s.error = Some(err.to_string());
                    });
                }
            })?;

        Ok(Self {
            job_id,
            status_rx,
            snapshot,
            control_tx,
            stop_flag,
            join: Some(join),
        })
    }

    /// Returns a clone of the shared cancellation flag observed by this engine host and any
    /// in-process strategy watchdogs.
    #[must_use]
    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop_flag)
    }

    #[must_use]
    pub fn subscribe_status(&self) -> watch::Receiver<BacktestRunStatus> {
        self.status_rx.clone()
    }

    #[must_use]
    pub fn backtest_status(&self) -> BacktestRunStatus {
        self.status_rx.borrow().clone()
    }

    #[must_use]
    pub fn replay_status(&self) -> ReplayStatus {
        let s = self.status_rx.borrow();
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

    #[must_use]
    pub fn snapshot(&self) -> BacktestSnapshot {
        self.snapshot.lock().unwrap().clone()
    }

    pub fn request_stop_nonblocking(&self) {
        self.stop_flag.store(true, Ordering::SeqCst);
    }

    pub async fn pause(&self) -> Result<ReplayStatus, CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::Pause { reply: tx })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    pub async fn resume(&self) -> Result<ReplayStatus, CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::Resume { reply: tx })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    pub async fn stop(&self) -> Result<BacktestRunStatus, CommandError> {
        self.stop_flag.store(true, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        if self
            .control_tx
            .send(BacktestControl::Stop { reply: tx })
            .is_ok()
            && let Ok(res) = rx.await
        {
            return res;
        }
        Ok(self.backtest_status())
    }

    pub async fn attach_strategy(
        &self,
        strategy: MountedBacktestStrategy,
    ) -> Result<(), CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::AttachStrategy {
                strategy,
                reply: tx,
            })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    /// Enqueues a best-effort non-blocking detach for `strategy_id`.
    pub fn enqueue_detach_strategy(&self, strategy_id: StrategyId) {
        let (tx, _rx) = oneshot::channel();
        let _ = self.control_tx.send(BacktestControl::DetachStrategy {
            strategy_id,
            reply: tx,
        });
    }

    pub async fn poll_strategy_controls(
        &self,
        strategy_id: StrategyId,
    ) -> Result<(), CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::PollStrategyControls {
                strategy_id,
                reply: tx,
            })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    pub async fn detach_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::DetachStrategy {
                strategy_id,
                reply: tx,
            })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    pub async fn pause_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::PauseStrategy {
                strategy_id,
                reply: tx,
            })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    pub async fn resume_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::ResumeStrategy {
                strategy_id,
                reply: tx,
            })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    pub async fn execute_manual_command(
        &self,
        command: CompiledCommand,
        instrument: Option<String>,
    ) -> Result<CommandResult, CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(BacktestControl::ManualCommand {
                command,
                instrument,
                reply: tx,
            })
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    /// Blocks until the engine thread finishes and returns the final [`BacktestRunStatus`].
    pub fn wait_blocking(&mut self) -> BacktestRunStatus {
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
        self.backtest_status()
    }
}

fn validate_spawn_config(
    venue_cfg: &SimulatedVenueSpec,
    instrument: &InstrumentAny,
    cfg: &BacktestRunConfig,
) -> anyhow::Result<()> {
    if venue_cfg.venue != cfg.venue {
        anyhow::bail!(
            "SimulatedVenueSpec venue ({}) conflicts with BacktestRunConfig venue ({})",
            venue_cfg.venue,
            cfg.venue
        );
    }
    let instrument_venue = instrument.id().venue;
    if instrument_venue != cfg.venue {
        anyhow::bail!(
            "BacktestDataSource instrument ({}) belongs to venue ({instrument_venue}) which conflicts with BacktestRunConfig venue ({})",
            instrument.id(),
            cfg.venue
        );
    }
    if venue_cfg.starting_balances.is_empty() {
        anyhow::bail!(
            "SimulatedVenueSpec starting_balances must not be empty (expected {})",
            cfg.initial_balance
        );
    }
    if venue_cfg.starting_balances.len() != 1 {
        anyhow::bail!(
            "SimulatedVenueSpec starting_balances must contain a single entry matching BacktestRunConfig initial_balance ({}), got {:?}",
            cfg.initial_balance,
            venue_cfg.starting_balances
        );
    }
    let sim_balance = venue_cfg.starting_balances[0];
    if sim_balance.currency != cfg.initial_balance.currency {
        anyhow::bail!(
            "SimulatedVenueSpec starting_balance currency ({}) conflicts with BacktestRunConfig initial_balance currency ({})",
            sim_balance.currency,
            cfg.initial_balance.currency
        );
    }
    if sim_balance != cfg.initial_balance {
        anyhow::bail!(
            "SimulatedVenueSpec starting_balance ({sim_balance}) conflicts with BacktestRunConfig initial_balance ({})",
            cfg.initial_balance
        );
    }
    if let Some(base_currency) = venue_cfg.base_currency
        && base_currency != cfg.initial_balance.currency
    {
        anyhow::bail!(
            "SimulatedVenueSpec base_currency ({base_currency}) conflicts with BacktestRunConfig initial_balance currency ({})",
            cfg.initial_balance.currency
        );
    }
    let settlement_currency = instrument.settlement_currency();
    if settlement_currency != cfg.initial_balance.currency {
        anyhow::bail!(
            "BacktestDataSource instrument ({}) settlement_currency ({settlement_currency}) conflicts with BacktestRunConfig initial_balance currency ({})",
            instrument.id(),
            cfg.initial_balance.currency
        );
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn run_engine_thread(
    sim_cfg: SimulatedVenueSpec,
    source: Box<dyn BacktestDataSource>,
    cfg: BacktestRunConfig,
    status_tx: &watch::Sender<BacktestRunStatus>,
    snapshot: &Arc<Mutex<BacktestSnapshot>>,
    mut control_rx: mpsc::UnboundedReceiver<BacktestControl>,
    stop_flag: &Arc<AtomicBool>,
    return_bucket_ms: Option<u64>,
) -> anyhow::Result<()> {
    let engine_cfg = BacktestEngineConfig::builder()
        .trader_id(cfg.trader_id)
        .load_state(false)
        .save_state(false)
        .bypass_logging(true)
        .build();
    let mut engine = BacktestEngine::new(engine_cfg)?;
    let venue = sim_cfg.venue;
    let fee_model = FeeModelHandle::new(MakerTakerFeeModel::new(
        sim_cfg.maker_fee,
        sim_cfg.taker_fee,
    ));
    let funding = FundingClock::new(&engine, &cfg, source.as_ref())?;
    let ledger = Rc::clone(&funding.journal);
    let bindings: BTreeMap<_, _> = cfg
        .strategies
        .iter()
        .map(|s| s.strategy_id)
        .zip(source.binding_ids())
        .collect();
    let equity = Rc::new(PortfolioSampler::new(
        &engine,
        venue,
        cfg.initial_balance.as_decimal(),
        return_bucket_ms,
        cfg.from_ms,
        funding,
    ));
    let nautilus_venue_cfg = NautilusSimulatedVenueConfig::builder()
        .venue(sim_cfg.venue)
        .oms_type(sim_cfg.oms_type)
        .account_type(sim_cfg.account_type)
        .book_type(sim_cfg.book_type)
        .starting_balances(sim_cfg.starting_balances)
        .maybe_base_currency(sim_cfg.base_currency)
        .default_leverage(sim_cfg.default_leverage)
        .bar_execution(false)
        .trade_execution(false)
        .fee_model(fee_model)
        .modules(vec![SimulationModuleHandle::from_rc(equity.clone())])
        .build();
    engine.add_venue(nautilus_venue_cfg?)?;

    let instrument = source.instrument().clone();
    let instruments = source.instruments();
    for inst in &instruments {
        engine.add_instrument(inst)?;
    }

    // Pre-roll moves the kernel clock but cannot advance the active decision clock.
    // Admission and every deferred desk action share this engine-thread timestamp.
    let window_open = UnixNanos::from(cfg.from_ms.saturating_mul(1_000_000));
    let control_time = Rc::new(Cell::new(window_open));
    let manual_desk = VeloManualDesk::new(ManualDeskWaiters::new(), cfg.risk_gate.clone(), None);
    engine.add_strategy(manual_desk.with_replay(
        instruments.iter().map(Instrument::id),
        cfg.latency_ms,
        Rc::clone(&control_time),
    ))?;

    // Pre-mount all strategies BEFORE feeding any data -> ZERO missed frames (including Frame 0)!
    let mut telemetries = Vec::with_capacity(cfg.strategies.len());
    let mut mounted_strategy_ids = Vec::with_capacity(cfg.strategies.len());
    let mut strategies_iter = cfg.strategies.into_iter();
    while let Some(strat) = strategies_iter.next() {
        let built = match strat.handler {
            MountedHandler::Ready {
                subscriptions,
                handler,
            } => Ok((handler as Box<dyn BacktestStepHandler>, subscriptions)),
            MountedHandler::Factory(factory) => {
                let cache_rc = engine.kernel().cache.clone();
                factory.build_on_engine_thread_with_stop_flag(cache_rc, Arc::clone(stop_flag))
            }
        };
        let built = built.and_then(|(mut handler, subs)| {
            if let Err(e) = source.validate_subscription(&subs) {
                handler.on_finish_with_context(Vec::new(), Vec::new());
                return Err(std::io::Error::other(e.to_string()));
            }
            Ok((handler, subs))
        });
        let mount_res: anyhow::Result<()> = match built {
            Ok((handler, subscriptions)) => {
                let bridge = VeloStrategyBridge::new_backtest(
                    strat.strategy_id,
                    subscriptions,
                    handler,
                    cfg.latency_ms,
                    cfg.risk_gate.clone(),
                    strat.telemetry.clone(),
                );
                engine.add_strategy(bridge).map(|()| {
                    telemetries.push(strat.telemetry);
                    mounted_strategy_ids.push(strat.strategy_id);
                })
            }
            Err(err) => Err(err.into()),
        };
        if let Err(err) = mount_res {
            for strategy_id in &mounted_strategy_ids {
                if let Some(mut bridge) =
                    try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
                {
                    bridge.finish_unstarted_backtest();
                }
            }
            for remaining in strategies_iter {
                match remaining.handler {
                    MountedHandler::Factory(factory) => factory.abort_startup(),
                    MountedHandler::Ready { mut handler, .. } => {
                        handler.on_finish_with_context(Vec::new(), Vec::new());
                    }
                }
            }
            engine.dispose();
            return Err(err);
        }
    }

    let chunk_size = match &cfg.mode {
        BacktestRunMode::Batch { chunk_frames } => (*chunk_frames).max(1),
        BacktestRunMode::Replay { .. } => 1,
    };
    if source.record_ledger() {
        let events = ledger.clone();
        let mut order_ids = HashMap::new();
        let mut next = 0u64;
        let ids = RefCell::new(move |cid| {
            *order_ids.entry(cid).or_insert_with(|| {
                next += 1;
                next
            })
        });
        msgbus::subscribe_order_events(
            "events.order.*".into(),
            TypedHandler::from(move |e: &OrderEventAny| {
                let id = ids.borrow_mut()(e.client_order_id());
                let mut entry = serde_json::json!({"time_ns":e.ts_event().as_u64(),"instrument":e.instrument_id(),"strategy":e.strategy_id(),"order":id,"event":format!("{:?}",e.event_type())});
                let owner = bindings
                    .get(&e.strategy_id())
                    .cloned()
                    .unwrap_or_else(|| e.strategy_id().to_string());
                entry["binding_id"] = owner.clone().into();
                let mut journal = events.borrow_mut();
                if let OrderEventAny::Filled(f) = e {
                    let qty = f.last_qty.as_decimal();
                    journal.fill(
                        f.instrument_id,
                        owner,
                        if f.order_side == OrderSide::Sell {
                            -qty
                        } else {
                            qty
                        },
                        f.commission.map_or(Decimal::ZERO, |m| m.as_decimal()),
                    );
                    entry["fill"] =
                        serde_json::json!([f.order_side, f.last_qty, f.last_px, f.commission]);
                }
                journal.events.push(entry);
            }),
            None,
        );
    }
    let mut batcher =
        match source.open_stream(&cfg.parquet_path, cfg.from_ms, cfg.to_ms, chunk_size) {
            Ok(stream) => stream,
            Err(err) => {
                for strategy_id in &mounted_strategy_ids {
                    if let Some(mut bridge) =
                        try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
                    {
                        bridge.finish_unstarted_backtest();
                    }
                }
                engine.dispose();
                return Err(err);
            }
        };

    let mut total_frames = 0u64;
    let mut first_time_ms: Option<u64> = None;
    let mut last_time_ms: Option<u64> = None;
    let mut stopped_reply: Option<oneshot::Sender<Result<BacktestRunStatus, CommandError>>> = None;
    let mut was_stopped = false;
    let mut ran_any_chunk = false;
    let mut run_error: Option<anyhow::Error> = None;

    // Pre-roll runs at full speed before any controls, manual dispatch, strategy
    // callbacks or scorekeeping. Feed the same ordered data to indicators and
    // the exchange so the first active event sees the warmed market state.
    let warmup = (|| -> anyhow::Result<()> {
        while let Some(batch) = batcher.next_warmup_batch()? {
            if stop_flag.load(Ordering::Acquire) {
                was_stopped = true;
                break;
            }
            anyhow::ensure!(
                batch.last_time_ms < cfg.from_ms,
                "warmup crossed trading start"
            );
            for id in &mounted_strategy_ids {
                let mut bridge = try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner())
                    .ok_or_else(|| anyhow::anyhow!("missing warmup strategy {id}"))?;
                bridge.warmup(&batch.data)?;
            }
            engine.add_data(batch.data, None, false, true)?;
            engine.run(None, None, None, true)?;
            engine.clear_data();
            ran_any_chunk = true;
        }
        Ok(())
    })();
    if let Err(err) = warmup {
        run_error = Some(err);
    }

    match &cfg.mode {
        _ if run_error.is_some() || was_stopped => {}
        BacktestRunMode::Batch { .. } => loop {
            let batch = match batcher.next_batch() {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                Err(err) => {
                    run_error = Some(err);
                    break;
                }
            };
            if stop_flag.load(Ordering::Acquire) {
                was_stopped = true;
                break;
            }
            while let Ok(ctrl) = control_rx.try_recv() {
                match ctrl {
                    BacktestControl::Stop { reply } => {
                        was_stopped = true;
                        stopped_reply = Some(reply);
                    }
                    BacktestControl::Pause { reply } => {
                        let _ = reply.send(Err(CommandError::new(
                            "unsupported_in_backtest",
                            "Backtest batch mode does not support pause; use stop",
                        )));
                    }
                    BacktestControl::Resume { reply } => {
                        let _ = reply.send(Err(CommandError::new(
                            "unsupported_in_backtest",
                            "Backtest batch mode does not support resume",
                        )));
                    }
                    BacktestControl::AttachStrategy { reply, .. } => {
                        let _ = reply.send(Err(CommandError::new(
                            "backtest_already_running",
                            "Mount strategies with `strat start` before running `backtest start`",
                        )));
                    }
                    BacktestControl::ManualCommand { reply, .. } => {
                        let _ = reply.send(Err(CommandError::new(
                            "unsupported_in_backtest",
                            "Interactive manual orders are only supported in replay mode",
                        )));
                    }
                    BacktestControl::PollStrategyControls { reply, .. }
                    | BacktestControl::PauseStrategy { reply, .. }
                    | BacktestControl::ResumeStrategy { reply, .. }
                    | BacktestControl::DetachStrategy { reply, .. } => {
                        let _ = reply.send(Err(CommandError::new(
                            "unsupported_in_backtest",
                            "Interactive strategy controls are only supported in replay mode",
                        )));
                    }
                }
            }
            if was_stopped {
                break;
            }

            if total_frames == 0
                && let Err(err) = open_trading_window(&mounted_strategy_ids, window_open)
            {
                run_error = Some(err);
                break;
            }
            // Rust's sort_by_key is stable: preserves [BookDeltas, Quote] and equal-ms file order.
            stage_quote_frames(&mounted_strategy_ids, &batch.quote_frames);
            if let Err(err) = engine.add_data(batch.data, None, false, true) {
                run_error = Some(err);
                break;
            }
            if let Err(err) = engine.run(None, None, None, true) {
                run_error = Some(err);
                break;
            }
            engine.clear_data();
            ran_any_chunk = true;

            if first_time_ms.is_none() {
                first_time_ms = Some(batch.first_time_ms);
            }
            last_time_ms = Some(batch.last_time_ms);
            total_frames += batch.frames;

            status_tx.send_modify(|s| {
                s.frames = total_frames;
                s.time_ms = last_time_ms;
            });
        },
        BacktestRunMode::Replay { speed } => {
            let speed_f64 = speed.to_f64().filter(|v| *v > 0.0).unwrap_or(1.0);
            let control_poll_interval = Duration::from_millis(5);
            let wall_start = Instant::now();
            let mut paused_at: Option<Instant> = None;
            let mut paused_total = Duration::ZERO;
            let mut pending_frame = match batcher.next_decoded_frame() {
                Ok(frame) => frame,
                Err(err) => {
                    run_error = Some(err);
                    None
                }
            };
            if pending_frame.is_some()
                && let Err(err) = open_trading_window(&mounted_strategy_ids, window_open)
            {
                run_error = Some(err);
            }

            while run_error.is_none() {
                if stop_flag.load(Ordering::Acquire) {
                    was_stopped = true;
                    break;
                }

                // Drain control commands (pause / resume / stop / manual order)
                while let Ok(ctrl) = control_rx.try_recv() {
                    match ctrl {
                        BacktestControl::Pause { reply } => {
                            if paused_at.is_some() {
                                let _ = reply.send(Err(CommandError::new(
                                    "replay_already_paused",
                                    "Replay is already paused",
                                )));
                            } else {
                                paused_at = Some(Instant::now());
                                status_tx.send_modify(|s| s.state = ReplayState::Paused);
                                let _ = reply.send(Ok(to_replay_status(&status_tx.borrow())));
                            }
                        }
                        BacktestControl::Resume { reply } => {
                            if let Some(since) = paused_at.take() {
                                paused_total += since.elapsed();
                                status_tx.send_modify(|s| s.state = ReplayState::Running);
                                let _ = reply.send(Ok(to_replay_status(&status_tx.borrow())));
                            } else {
                                let _ = reply.send(Err(CommandError::new(
                                    "replay_not_paused",
                                    "Pause the replay before resuming it",
                                )));
                            }
                        }
                        BacktestControl::Stop { reply } => {
                            was_stopped = true;
                            stopped_reply = Some(reply);
                        }
                        BacktestControl::AttachStrategy { strategy, reply } => {
                            let id = strategy.strategy_id;
                            let telemetry = strategy.telemetry.clone();
                            let built = match strategy.handler {
                                MountedHandler::Ready {
                                    subscriptions,
                                    handler,
                                } => Ok((handler as Box<dyn BacktestStepHandler>, subscriptions)),
                                MountedHandler::Factory(factory) => {
                                    let cache_rc = engine.kernel().cache.clone();
                                    factory
                                        .build_on_engine_thread_with_stop_flag(
                                            cache_rc,
                                            Arc::clone(stop_flag),
                                        )
                                        .map_err(|e| {
                                            CommandError::new(
                                                "strategy_attach_failed",
                                                e.to_string(),
                                            )
                                        })
                                }
                            };
                            let res = match built {
                                Ok((handler, subscriptions)) => {
                                    let mut bridge = VeloStrategyBridge::new_backtest(
                                        id,
                                        subscriptions,
                                        handler,
                                        cfg.latency_ms,
                                        cfg.risk_gate.clone(),
                                        telemetry.clone(),
                                    );
                                    // A new mount decides at the current Replay control time.
                                    if let Err(err) = bridge.start_handler_at(control_time.get()) {
                                        bridge.finish_unstarted_backtest();
                                        let _ = reply.send(Err(CommandError::new(
                                            "strategy_attach_failed",
                                            err.to_string(),
                                        )));
                                        continue;
                                    }
                                    engine.add_strategy(bridge).map_err(|e| {
                                        CommandError::new("strategy_attach_failed", e.to_string())
                                    })
                                }
                                Err(err) => Err(err),
                            };
                            if res.is_ok() {
                                telemetries.push(telemetry);
                                mounted_strategy_ids.push(id);
                                if ran_any_chunk
                                    && let Some(mut actor) =
                                        try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner())
                                {
                                    use nautilus_common::component::Component;
                                    let _ = actor.start();
                                }
                            }
                            let _ = reply.send(res);
                        }
                        BacktestControl::PollStrategyControls { strategy_id, reply } => {
                            if let Some(mut bridge) =
                                try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
                            {
                                bridge.poll_backtest_controls(control_time.get().as_u64());
                                let _ = reply.send(Ok(()));
                            } else {
                                let _ = reply.send(Err(CommandError::new(
                                    "strategy_not_found",
                                    "Replay strategy bridge is not active",
                                )));
                            }
                        }
                        BacktestControl::PauseStrategy { reply, .. }
                        | BacktestControl::ResumeStrategy { reply, .. } => {
                            let _ = reply.send(Ok(()));
                        }
                        BacktestControl::DetachStrategy { strategy_id, reply } => {
                            let mut detached = false;
                            if let Some(mut bridge) =
                                try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
                            {
                                bridge.detach_backtest();
                                detached = true;
                            }
                            if detached {
                                if ran_any_chunk {
                                    settle_replay_at_current_ts(&mut engine);
                                }
                                let live_snap = capture_snapshot(
                                    &engine,
                                    venue,
                                    &instrument,
                                    cfg.initial_balance,
                                    first_time_ms,
                                    last_time_ms,
                                    total_frames,
                                    equity.max_drawdown.get(),
                                    &telemetries,
                                );
                                *snapshot.lock().unwrap() = live_snap;
                            }
                            mounted_strategy_ids.retain(|id| *id != strategy_id);
                            let _ = reply.send(Ok(()));
                        }
                        BacktestControl::ManualCommand {
                            command,
                            instrument: inst_q,
                            reply,
                        } => {
                            let selected = command
                                .instrument
                                .as_deref()
                                .or(inst_q.as_deref())
                                .and_then(|q| {
                                    instruments.iter().find(|inst| {
                                        validate_historical_instrument(inst, q).is_ok()
                                    })
                                });
                            if selected.is_none()
                                && !matches!(command.action, Action::Halt | Action::Resume)
                            {
                                let _ = reply.send(Err(CommandError::new(
                                    "instrument_required",
                                    "Select a valid replay instrument",
                                )));
                                continue;
                            }
                            let res = execute_backtest_manual_command(
                                &mut engine,
                                venue,
                                selected.unwrap_or(&instrument),
                                &cfg.risk_gate,
                                control_time.get(),
                                &command,
                                inst_q.as_deref(),
                            );
                            let live_snap = capture_snapshot(
                                &engine,
                                venue,
                                &instrument,
                                cfg.initial_balance,
                                first_time_ms,
                                last_time_ms,
                                total_frames,
                                equity.max_drawdown.get(),
                                &telemetries,
                            );
                            *snapshot.lock().unwrap() = live_snap;
                            let _ = reply.send(res);
                        }
                    }
                }
                if was_stopped {
                    break;
                }

                if paused_at.is_some() {
                    std::thread::sleep(control_poll_interval);
                    continue;
                }

                let Some(frame) = pending_frame.take() else {
                    break;
                };

                let sim_offset_ms = frame.time_ms.saturating_sub(cfg.from_ms);
                let target_secs = sim_offset_ms as f64 / 1_000.0 / speed_f64;
                let elapsed_secs = wall_start
                    .elapsed()
                    .saturating_sub(paused_total)
                    .as_secs_f64();
                let remaining_secs = target_secs - elapsed_secs;
                if remaining_secs > 0.0 {
                    // The full delay may exceed the wall clock range. Convert only one poll slice.
                    let step = Duration::from_secs_f64(
                        remaining_secs.min(control_poll_interval.as_secs_f64()),
                    );
                    pending_frame = Some(frame);
                    std::thread::sleep(step);
                    continue;
                }

                let frame_time_ms = frame.time_ms;
                stage_quote_frames(&mounted_strategy_ids, &frame.quote_frames);
                let data = frame.data;
                if let Err(err) = engine.add_data(data, None, false, true) {
                    run_error = Some(err);
                    break;
                }
                if let Err(err) = engine.run(None, None, None, true) {
                    run_error = Some(err);
                    break;
                }
                engine.clear_data();
                ran_any_chunk = true;

                if first_time_ms.is_none() {
                    first_time_ms = Some(frame_time_ms);
                }
                last_time_ms = Some(frame_time_ms);
                total_frames += 1;
                control_time.set(engine.kernel().clock.borrow().timestamp_ns());

                let live_snap = capture_snapshot(
                    &engine,
                    venue,
                    &instrument,
                    cfg.initial_balance,
                    first_time_ms,
                    last_time_ms,
                    total_frames,
                    equity.max_drawdown.get(),
                    &telemetries,
                );
                *snapshot.lock().unwrap() = live_snap;
                status_tx.send_modify(|s| {
                    s.frames = total_frames;
                    s.time_ms = last_time_ms;
                });

                pending_frame = match batcher.next_decoded_frame() {
                    Ok(next) => next,
                    Err(err) => {
                        run_error = Some(err);
                        break;
                    }
                };
            }
        }
    }

    // EOF may be hours after the last quote. Do not synthesize any market
    // event or drain the remainder of an interrupted or failed window.
    if ran_any_chunk
        && !was_stopped
        && run_error.is_none()
        && let Err(err) = equity.funding.advance(&equity, cfg.to_ms.saturating_sub(1))
    {
        run_error = Some(err);
    }
    if ran_any_chunk {
        if let Err(err) = engine.end()
            && run_error.is_none()
        {
            run_error = Some(err);
        }
    } else {
        // 0-frame historical run (or error before the first completed chunk): `BacktestEngine`
        // never started/stopped mounted strategies, so explicitly fail & settle any `on_start`
        // trades, release reservations, invoke `on_stop`, and stop TS hosts.
        for strategy_id in &mounted_strategy_ids {
            if let Some(mut bridge) =
                try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
            {
                bridge.finish_unstarted_backtest();
            }
        }
    }

    let mut final_snap = capture_snapshot(
        &engine,
        venue,
        &instrument,
        cfg.initial_balance,
        first_time_ms,
        last_time_ms,
        total_frames,
        equity.max_drawdown.get(),
        &telemetries,
    );
    // end() settles trailing fills and fees. Use that same closing equity for
    // the final observation, including when the entire run had just one timestamp.
    if let (Some(ts), Some(closing)) = (equity.pending_ts.take(), final_snap.summary.final_equity) {
        equity.record(ts, closing.as_decimal());
        final_snap.summary.max_drawdown = equity.max_drawdown.get().normalize();
    }
    final_snap.return_stats = equity
        .returns
        .take()
        .map(|mut tracker| tracker.finalize(None));
    final_snap.summary.funding_cashflow = equity.funding.total.get().normalize();
    final_snap.summary.funding_disabled = equity.funding.disabled;
    final_snap.ledger = std::mem::take(&mut ledger.borrow_mut().events);
    final_snap.attribution = std::mem::take(&mut ledger.borrow_mut().attribution);
    let summary = final_snap.summary.clone();
    *snapshot.lock().unwrap() = final_snap;

    let final_state = if run_error.is_some() {
        ReplayState::Failed
    } else if was_stopped {
        ReplayState::Stopped
    } else {
        ReplayState::Completed
    };
    let error_text = run_error.as_ref().map(ToString::to_string);
    status_tx.send_modify(|s| {
        s.state = final_state;
        s.frames = total_frames;
        s.time_ms = last_time_ms;
        s.summary = Some(summary);
        if let Some(err) = error_text {
            s.error = Some(err);
        }
    });

    if let Some(reply) = stopped_reply {
        let _ = reply.send(Ok(status_tx.borrow().clone()));
    }

    engine.dispose();
    match run_error {
        Some(err) => Err(err),
        None => Ok(()),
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

fn open_trading_window(ids: &[StrategyId], start: UnixNanos) -> anyhow::Result<()> {
    for id in ids {
        let mut bridge = try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner())
            .ok_or_else(|| anyhow::anyhow!("missing strategy {id} at window open"))?;
        bridge.open_trading_window(start)?;
    }
    Ok(())
}

fn stage_quote_frames(ids: &[StrategyId], frames: &[(InstrumentId, u64)]) {
    for id in ids {
        if let Some(mut bridge) = try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner()) {
            bridge.stage_quote_frames(frames);
        }
    }
}

/// Streaming runs can end a chunk in the middle of a portfolio timestamp.
/// Retain only its time, never a partially marked equity or an intra-timestamp peak.
struct PortfolioSampler {
    funding: FundingClock,
    from_ms: u64,
    pending_ts: Cell<Option<UnixNanos>>,
    current_equity: Box<dyn Fn() -> Option<Decimal>>,
    peak_equity: Cell<Decimal>,
    max_drawdown: Cell<Decimal>,
    returns: RefCell<Option<ReturnBucketAccumulator>>,
}

impl PortfolioSampler {
    fn new(
        engine: &BacktestEngine,
        venue: Venue,
        initial_equity: Decimal,
        return_bucket_ms: Option<u64>,
        from_ms: u64,
        funding: FundingClock,
    ) -> Self {
        let cache = engine.kernel().cache.clone();
        let portfolio = engine.kernel().portfolio.clone();
        let currency = Currency::USDC();
        let current_equity = move || {
            let cache = cache.borrow();
            let account = cache.account_for_venue(&venue)?;
            let balance = account.balance_total(Some(currency))?.as_decimal();
            if cache.positions_open_count(None, None, None, None, None) == 0 {
                return Some(balance);
            }
            let unreal = portfolio
                .borrow_mut()
                .unrealized_pnls(&venue, Some(&account.id()), None)
                .and_then(|p| p.get(&currency).copied())
                .map_or(Decimal::ZERO, |pnl| pnl.as_decimal());
            Some(balance + unreal)
        };
        Self {
            funding,
            from_ms,
            pending_ts: Cell::new(None),
            current_equity: Box::new(current_equity),
            peak_equity: Cell::new(initial_equity),
            max_drawdown: Cell::new(Decimal::ZERO),
            returns: RefCell::new(
                return_bucket_ms.map(|ms| ReturnBucketAccumulator::new(ms, initial_equity)),
            ),
        }
    }

    fn record(&self, ts: UnixNanos, equity: Decimal) {
        let peak = self.peak_equity.get().max(equity);
        self.peak_equity.set(peak);
        self.max_drawdown
            .set(self.max_drawdown.get().max(peak - equity));
        if let Some(tracker) = self.returns.borrow_mut().as_mut() {
            tracker.record_equity(ts.as_u64() / 1_000_000, equity);
        }
    }

    fn begin_timestamp(&self, next: UnixNanos) {
        if let Some(previous) = self.pending_ts.get() {
            if next <= previous {
                return;
            }
            if let Some(equity) = (self.current_equity)() {
                self.record(previous, equity);
            }
        }
        self.pending_ts.set(Some(next));
    }
}

impl SimulationModule for PortfolioSampler {
    fn pre_process(&self, data: &Data) -> anyhow::Result<()> {
        // Before matching or publishing this frame. Delayed bars advance
        // visibility only. Funding uses its own exchange event timestamp.
        let next = data.ts_init();
        if next.as_millis() < self.from_ms {
            return Ok(());
        }
        self.funding.advance(self, next.as_millis())?;
        self.begin_timestamp(next);
        Ok(())
    }

    fn process(&self, _: UnixNanos, _: &ExchangeContext) -> anyhow::Result<SimulationModuleResult> {
        // Nautilus also calls process on chunk exhaustion. A chunk boundary
        // cannot finalize a timestamp or trigger a cash posting.
        Ok(SimulationModuleResult::NotReady)
    }

    fn acknowledge(&self, _: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        self.pending_ts.set(None);
        Ok(())
    }
}

#[expect(clippy::too_many_arguments)]
fn capture_snapshot(
    engine: &BacktestEngine,
    venue: Venue,
    instrument: &InstrumentAny,
    initial_balance: Money,
    start_time_ms: Option<u64>,
    end_time_ms: Option<u64>,
    frames: u64,
    max_drawdown: Decimal,
    telemetries: &[BridgeTelemetry],
) -> BacktestSnapshot {
    let kernel = engine.kernel();
    let cache = kernel.cache.borrow();
    let mut portfolio = kernel.portfolio.borrow_mut();
    let ts_now = kernel.clock.borrow().timestamp_ns();

    let quotes = cache
        .instruments(&venue, None)
        .into_iter()
        .filter_map(|inst| cache.quote(&inst.id()).map(|q| (inst.id(), *q)))
        .collect();
    let quote = cache.quote(&instrument.id()).copied();
    let account_obj = cache.account_for_venue(&venue);
    let default_account_id = account_obj
        .as_deref()
        .map(Account::id)
        .unwrap_or_else(|| AccountId::from(format!("{venue}-001").as_str()));

    let account = account_obj.as_ref().map(|acc| {
        acc.last_event().unwrap_or_else(|| {
            AccountState::new(
                acc.id(),
                acc.account_type(),
                acc.balances().values().copied().collect(),
                vec![],
                true,
                nautilus_core::UUID4::new(),
                ts_now,
                ts_now,
                acc.base_currency(),
            )
        })
    });

    let mut orders = Vec::new();
    let mut fills = Vec::new();
    let mut total_fees = Decimal::ZERO;

    for order in cache.orders(None, None, None, None, None) {
        let venue_oid = order
            .venue_order_id()
            .unwrap_or_else(|| VenueOrderId::from(order.client_order_id().as_str()));
        let mut report = OrderStatusReport::new(
            order.account_id().unwrap_or(default_account_id),
            order.instrument_id(),
            Some(order.client_order_id()),
            venue_oid,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            order.status(),
            order.quantity(),
            order.filled_qty(),
            order.init_event().ts_event,
            order.ts_last(),
            ts_now,
            None,
        );
        if let Some(px) = order.price() {
            report = report.with_price(px);
        }
        if let Some(tp) = order.trigger_price() {
            report = report.with_trigger_price(tp);
        }
        if order.is_reduce_only() {
            report = report.with_reduce_only(true);
        }
        if order.is_post_only() {
            report = report.with_post_only(true);
        }
        orders.push(report);

        for ev in order.events() {
            if let nautilus_model::events::OrderEventAny::Filled(f) = ev {
                if let Some(comm) = f.commission {
                    total_fees += comm.as_decimal();
                }
                fills.push(FillReport::new(
                    f.account_id,
                    f.instrument_id,
                    f.venue_order_id,
                    f.trade_id,
                    f.order_side,
                    f.last_qty,
                    f.last_px,
                    f.commission
                        .unwrap_or_else(|| Money::new(0.0, Currency::USDC())),
                    f.liquidity_side,
                    Some(f.client_order_id),
                    f.position_id,
                    f.ts_event,
                    f.ts_init,
                    None,
                ));
            }
        }
    }

    orders.sort_by_key(|o| (o.ts_accepted, o.client_order_id));
    fills.sort_by_key(|f| (f.ts_event, f.trade_id));

    let positions: Vec<PositionStatusReport> = cache
        .positions_open(None, None, None, None, None)
        .into_iter()
        .map(|p| {
            PositionStatusReport::new(
                p.account_id,
                p.instrument_id,
                p.side,
                p.quantity,
                ts_now,
                ts_now,
                None,
                Some(p.id),
                Some(p.avg_px_open),
            )
        })
        .collect();

    let final_balance = account_obj.and_then(|acc| acc.balance_total(Some(Currency::USDC())));
    let realized_pnl = portfolio
        .realized_pnls(&venue, None, None)
        .and_then(|map| map.get(&Currency::USDC()).copied())
        .map_or(Decimal::ZERO, |m| m.as_decimal());
    let unrealized_pnl = portfolio
        .unrealized_pnls(&venue, None, None)
        .and_then(|map| map.get(&Currency::USDC()).copied())
        .map_or(Decimal::ZERO, |m| m.as_decimal());
    let final_equity = final_balance.and_then(|bal| {
        Money::from_decimal(bal.as_decimal() + unrealized_pnl, Currency::USDC()).ok()
    });
    let pending_unsubmitted_commands: u64 = telemetries
        .iter()
        .map(|t| t.pending_unsubmitted_commands.load(Ordering::Relaxed))
        .sum();

    let summary = BacktestSummary {
        start_time_ms,
        end_time_ms,
        frames,
        initial_balance: Some(initial_balance),
        final_balance,
        final_available_balance: cache
            .account_for_venue(&venue)
            .and_then(|a| a.balance_free(Some(Currency::USDC()))),
        funding_cashflow: Decimal::ZERO,
        funding_disabled: false,
        final_equity,
        realized_pnl: realized_pnl.normalize(),
        unrealized_pnl: unrealized_pnl.normalize(),
        total_fees: total_fees.normalize(),
        fill_count: fills.len() as u64,
        max_drawdown: max_drawdown.normalize(),
        pending_unsubmitted_commands,
    };

    BacktestSnapshot {
        instrument: Some(instrument.clone()),
        quote,
        quotes,
        ledger: Vec::new(),
        attribution: Default::default(),
        account,
        orders,
        fills,
        positions,
        summary,
        return_stats: None,
    }
}

/// Checks a user-supplied symbol against the instrument carried by the historical input.
pub fn validate_historical_instrument(
    instrument: &InstrumentAny,
    query: &str,
) -> Result<(), CommandError> {
    let trimmed = query.trim();
    let id = instrument.id();
    // A canonical selection must not match a different market by case or raw symbol.
    let matches = if trimmed.contains('.') {
        id.to_string() == query
    } else {
        instrument
            .raw_symbol()
            .as_str()
            .eq_ignore_ascii_case(trimmed)
            || id.symbol.as_str().eq_ignore_ascii_case(trimmed)
            || id
                .symbol
                .as_str()
                .eq_ignore_ascii_case(&format!("{trimmed}-USD-PERP"))
    };
    if matches {
        return Ok(());
    }
    Err(CommandError::new(
        "unknown_instrument",
        format!("Instrument {query:?} is not available in this historical dataset"),
    ))
}

fn settle_replay_at_current_ts(engine: &mut BacktestEngine) {
    let ts_now = engine.kernel().clock.borrow().timestamp_ns();
    let alert_res = engine.kernel().clock.borrow_mut().set_time_alert_ns(
        "velo-algo-replay-settle",
        ts_now,
        Some(nautilus_common::timer::TimeEventCallback::from(|_| {})),
        Some(true),
    );
    if alert_res.is_ok() {
        let _ = engine.run(Some(ts_now), Some(ts_now), None, true);
    }
}


// A resting order can fill before the desk dispatches the cancel on an
// eligible book. Use the same unconfirmed receipt for one or many orders.
fn queued_replay_cancels(order_ids: impl IntoIterator<Item = String>) -> CancelBatchResult {
    let items: Vec<_> = order_ids
        .into_iter()
        .map(|order_id| CancelBatchItem {
            order_id,
            status: CancelBatchStatus::Unknown,
            message: Some("Replay cancel queued for the next eligible book".into()),
        })
        .collect();
    CancelBatchResult {
        canceled: 0,
        rejected: 0,
        unknown: items.len(),
        not_sent: 0,
        omitted: 0,
        items,
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_backtest_manual_command(
    engine: &mut BacktestEngine,
    venue: Venue,
    instrument: &InstrumentAny,
    risk_gate: &RiskAdmissionGate,
    decision: UnixNanos,
    command: &CompiledCommand,
    instrument_query: Option<&str>,
) -> Result<CommandResult, CommandError> {
    if let Some(query) = command.instrument.as_deref().or(instrument_query) {
        validate_historical_instrument(instrument, query)?;
    }
    let mut result = CommandResult {
        command: command.clone(),
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };

    match &command.action {
        Action::Halt => {
            let status = risk_gate.set_paused(true, Some(&engine.kernel().risk_engine))?;
            result.exchange = Some(ExchangeResult::RiskStatus(status));
            return Ok(result);
        }
        Action::Resume => {
            let status = risk_gate.set_paused(false, Some(&engine.kernel().risk_engine))?;
            result.exchange = Some(ExchangeResult::RiskStatus(status));
            return Ok(result);
        }
        Action::Cancel { order_id } => {
            let kernel = engine.kernel();
            let cid = ClientOrderId::from(order_id.as_str());
            let order = {
                let cache = kernel.cache.borrow();
                cache
                    .order(&cid)
                    .or_else(|| {
                        let venue_id = VenueOrderId::new_checked(order_id.as_str()).ok()?;
                        cache.order(cache.client_order_id(&venue_id)?)
                    })
                    .map(|o| (*o).clone())
            };
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new(
                    "internal",
                    "VeloManualDesk is not registered in BacktestEngine",
                )
            })?;
            if let Some(order) = order {
                if order.instrument_id() != instrument.id() {
                    return Err(CommandError::new(
                        "instrument_mismatch",
                        "Different order instrument",
                    ));
                }
                if !order.is_closed() {
                    drop(
                        desk.cancel_manual_order(&order, None)
                            .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?,
                    );
                    result.exchange = Some(ExchangeResult::CancelBatch(queued_replay_cancels([
                        order_id.to_string(),
                    ])));
                    return Ok(result);
                }
                if order.status() != OrderStatus::Canceled {
                    return Err(CommandError::new(
                        "cancel_failed",
                        format!("Order {order_id} is already {}", order.status()),
                    ));
                }
            } else if desk
                .withdraw_replay_manual_orders(instrument.id(), |id| id == cid)
                .is_empty()
            {
                return Err(CommandError::new(
                    "order_not_found",
                    format!("Order {order_id} not found"),
                ));
            }
            result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                order_id: order_id.to_string(),
            }));
            return Ok(result);
        }
        Action::CancelAll => {
            let kernel = engine.kernel();
            let mut batch = {
                let cache = kernel.cache.borrow();
                queued_replay_cancels(
                    cache
                        .orders_open(None, Some(&instrument.id()), None, None, None)
                        .into_iter()
                        .map(|order| order.client_order_id().to_string()),
                )
            };
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new(
                    "internal",
                    "VeloManualDesk is not registered in BacktestEngine",
                )
            })?;
            let withdrawn = desk.withdraw_replay_manual_orders(instrument.id(), |_| true);
            if batch.unknown > 0 {
                desk.cancel_all_manual_orders(instrument.id(), None)
                    .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?;
            }
            batch.canceled = withdrawn.len();
            batch
                .items
                .extend(withdrawn.into_iter().map(|cid| CancelBatchItem {
                    order_id: cid.to_string(),
                    status: CancelBatchStatus::Canceled,
                    message: None,
                }));
            result.exchange = Some(ExchangeResult::CancelBatch(batch));
            return Ok(result);
        }
        _ => {}
    }

    let kernel = engine.kernel();
    let (quote, avail_balance, open_pos) = {
        let cache = kernel.cache.borrow();
        let quote = cache.quote(&instrument.id()).copied();
        let avail = cache
            .account_for_venue(&venue)
            .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
            .map(|m| m.as_decimal());
        let pos = cache
            .positions_open(None, Some(&instrument.id()), None, None, None)
            .into_iter()
            .find(|p| !p.quantity.is_zero())
            .map(|p| {
                let side = match p.side {
                    PositionSide::Short => OrderSide::Sell,
                    _ => OrderSide::Buy,
                };
                (side, p.quantity.as_decimal().abs())
            });
        (quote, avail, pos)
    };

    let plan_ctx = PlanContext {
        trader_id: engine.trader_id(),
        strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
        instrument,
        quote,
        mark_price: None,
        available_quote_balance: avail_balance,
        open_position_qty: open_pos,
        ts_init: decision,
    };

    let planned = OrderPlanner::plan(command, &plan_ctx)?;
    let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
    match planned {
        PlannedSubmission::Single {
            order,
            params,
            risk,
        } => {
            {
                let cache = kernel.cache.borrow();
                risk_gate.admit(&cache, &risk)?;
            }
            // A replay receipt confirms admission only. The desk owns the
            // initialized order until its target market becomes eligible.
            let report = crate::backtest_strategy_core::order_to_status_report(
                &order,
                AccountId::from(format!("{venue}-001").as_str()),
            );
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new(
                    "internal",
                    "VeloManualDesk is not registered in BacktestEngine",
                )
            })?;
            drop(
                desk.submit_manual_order(order, None, None, params)
                    .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?,
            );
            result.exchange = report.map(ExchangeResult::Order);
        }
        PlannedSubmission::List {
            orders,
            params,
            risk,
        } => {
            {
                let cache = kernel.cache.borrow();
                risk_gate.admit(&cache, &risk)?;
            }
            let account = AccountId::from(format!("{venue}-001").as_str());
            let reports = orders
                .iter()
                .filter_map(|o| crate::backtest_strategy_core::order_to_status_report(o, account))
                .collect();
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new(
                    "internal",
                    "VeloManualDesk is not registered in BacktestEngine",
                )
            })?;
            let _ = desk
                .submit_manual_order_list(orders, None, None, params)
                .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?;
            result.exchange = Some(ExchangeResult::Orders(reports));
        }
    }

    Ok(result)
}

/// Default streaming chunk size exported for `backtest` jobs (matches `velo_replay::DEFAULT_CHUNK_FRAMES`).
pub const BACKTEST_CHUNK_FRAMES: usize = 2_048;

#[cfg(test)]
mod return_stats_tests {
    use super::*;

    mod replay;

    #[test]
    fn welford_return_stats_matches_exact_sample_sharpe() {
        let bucket_ms = 3_600_000u64;
        let mut acc = ReturnBucketAccumulator::new(bucket_ms, Decimal::from(100));
        // Bucket 0: 100 -> 110 (+10%) with an intra-bucket tick overwritten by bucket end
        acc.record_equity(100, Decimal::from(105));
        acc.record_equity(200, Decimal::from(110));
        // Bucket 1: 110 -> 104.5 (-5%)
        acc.record_equity(bucket_ms + 10, Decimal::from_str_exact("104.5").unwrap());
        // Bucket 2: 104.5 -> 125.4 (+20%)
        acc.record_equity(
            2 * bucket_ms + 10,
            Decimal::from_str_exact("125.4").unwrap(),
        );

        let stats = acc.finalize(Some(Decimal::from_str_exact("125.4").unwrap()));
        assert_eq!(stats.bucket_ms, bucket_ms);
        assert_eq!(stats.sample_count, 3);
        assert_eq!(stats.sharpe_unavailable_reason, None);
        assert!((stats.annualization_periods_per_year - 8760.0).abs() < 1e-9);

        let returns = [0.10_f64, -0.05_f64, 0.20_f64];
        let expected_mean = returns.iter().sum::<f64>() / 3.0;
        let expected_var = returns
            .iter()
            .map(|r| (r - expected_mean).powi(2))
            .sum::<f64>()
            / 2.0;
        let expected_sd = expected_var.sqrt();
        let expected_sharpe = (expected_mean / expected_sd) * 8760.0_f64.sqrt();

        assert!((stats.mean_return.unwrap() - expected_mean).abs() < 1e-12);
        assert!((stats.std_dev.unwrap() - expected_sd).abs() < 1e-12);
        assert!((stats.sharpe.unwrap() - expected_sharpe).abs() < 1e-9);
    }

    #[test]
    fn return_stats_reports_insufficient_samples_for_zero_and_one_bucket() {
        let mut empty = ReturnBucketAccumulator::new(1000, Decimal::from(1000));
        let stats0 = empty.finalize(Some(Decimal::from(1000)));
        assert_eq!(stats0.sample_count, 0);
        assert_eq!(stats0.mean_return, None);
        assert_eq!(stats0.std_dev, None);
        assert_eq!(stats0.sharpe, None);
        assert_eq!(
            stats0.sharpe_unavailable_reason.as_deref(),
            Some("insufficient_return_samples")
        );

        let mut single = ReturnBucketAccumulator::new(1000, Decimal::from(1000));
        single.record_equity(100, Decimal::from(1010));
        single.record_equity(900, Decimal::from(1020));
        let stats1 = single.finalize(Some(Decimal::from(1020)));
        assert_eq!(stats1.sample_count, 1);
        assert!((stats1.mean_return.unwrap() - 0.02).abs() < 1e-12);
        assert_eq!(stats1.std_dev, None);
        assert_eq!(stats1.sharpe, None);
        assert_eq!(
            stats1.sharpe_unavailable_reason.as_deref(),
            Some("insufficient_return_samples")
        );
    }

    #[test]
    fn return_stats_reports_zero_variance_without_nan_or_inf() {
        let mut flat = ReturnBucketAccumulator::new(1000, Decimal::from(1000));
        flat.record_equity(0, Decimal::from(1000));
        flat.record_equity(1000, Decimal::from(1000));
        flat.record_equity(2000, Decimal::from(1000));
        let stats = flat.finalize(Some(Decimal::from(1000)));
        assert_eq!(stats.sample_count, 3);
        assert_eq!(stats.mean_return, Some(0.0));
        assert_eq!(stats.std_dev, Some(0.0));
        assert_eq!(stats.sharpe, None);
        assert_eq!(
            stats.sharpe_unavailable_reason.as_deref(),
            Some("zero_return_variance")
        );
    }

    #[test]
    fn return_stats_reports_non_positive_equity_safely() {
        let mut blown = ReturnBucketAccumulator::new(1000, Decimal::from(100));
        blown.record_equity(0, Decimal::from(50));
        blown.record_equity(1000, Decimal::ZERO);
        blown.record_equity(2000, Decimal::from(10));
        let stats = blown.finalize(Some(Decimal::from(10)));
        assert_eq!(stats.sharpe, None);
        assert_eq!(
            stats.sharpe_unavailable_reason.as_deref(),
            Some("non_positive_equity")
        );
        if let Some(m) = stats.mean_return {
            assert!(m.is_finite());
        }
        if let Some(sd) = stats.std_dev {
            assert!(sd.is_finite());
        }
    }

    #[test]
    fn gapped_buckets_zero_fill_and_match_naive_welford() {
        let mut dense = ReturnBucketAccumulator::new(1000, Decimal::from(100));
        dense.record_equity(0, Decimal::from(110));
        dense.record_equity(1000, Decimal::from(105));
        dense.record_equity(2000, Decimal::from(120));
        let dense_stats = dense.finalize(Some(Decimal::from(120)));

        let mut gapped = ReturnBucketAccumulator::new(1000, Decimal::from(100));
        gapped.record_equity(0, Decimal::from(110));
        gapped.record_equity(1000, Decimal::from(105));
        gapped.record_equity(10_000, Decimal::from(120));
        let gapped_stats = gapped.finalize(Some(Decimal::from(120)));

        assert_eq!(dense_stats.sample_count, 3);
        assert_eq!(gapped_stats.sample_count, 11);
        assert!(
            gapped_stats.sharpe.unwrap() < dense_stats.sharpe.unwrap(),
            "gapped Sharpe ({:?}) must be strictly lower than dense Sharpe ({:?})",
            gapped_stats.sharpe,
            dense_stats.sharpe
        );

        // Verify Chan's O(1) merge matches naive loop-by-loop Welford even across k = 100_000.
        let mut o1 = ReturnBucketAccumulator::new(1000, Decimal::from(100));
        o1.record_equity(0, Decimal::from(110));
        o1.record_equity(1000, Decimal::from(105));
        o1.record_equity(100_002_000, Decimal::from(120));
        let o1_stats = o1.finalize(Some(Decimal::from(120)));

        let mut naive = ReturnBucketAccumulator::new(1000, Decimal::from(100));
        naive.record_equity(0, Decimal::from(110));
        naive.record_equity(1000, Decimal::from(105));
        for b in 2..=100_001u64 {
            naive.record_equity(b * 1000, Decimal::from(105));
        }
        naive.record_equity(100_002_000, Decimal::from(120));
        let naive_stats = naive.finalize(Some(Decimal::from(120)));

        assert_eq!(o1_stats.sample_count, naive_stats.sample_count);
        assert_eq!(o1_stats.sample_count, 100_003);
        assert!((o1_stats.mean_return.unwrap() - naive_stats.mean_return.unwrap()).abs() < 1e-12);
        assert!((o1_stats.std_dev.unwrap() - naive_stats.std_dev.unwrap()).abs() < 1e-12);
        assert!((o1_stats.sharpe.unwrap() - naive_stats.sharpe.unwrap()).abs() < 1e-9);
    }

    #[test]
    fn peak_relative_drawdown_pct_distinguishes_reviewer_paths() {
        // Path A: 100 -> 200 -> 160 -> 200 => 20% peak-relative DD ($40 / $200)
        let mut path_a = ReturnBucketAccumulator::new(1000, Decimal::from(100));
        path_a.record_equity(0, Decimal::from(200));
        path_a.record_equity(1000, Decimal::from(160));
        path_a.record_equity(2000, Decimal::from(200));
        let stats_a = path_a.finalize(Some(Decimal::from(200)));
        assert_eq!(stats_a.peak_drawdown_pct, Some(Decimal::from(20)));

        // Path B: 100 -> 120 -> 90 -> 200 => 25% peak-relative DD ($30 / $120)
        let mut path_b = ReturnBucketAccumulator::new(1000, Decimal::from(100));
        path_b.record_equity(0, Decimal::from(120));
        path_b.record_equity(1000, Decimal::from(90));
        path_b.record_equity(2000, Decimal::from(200));
        let stats_b = path_b.finalize(Some(Decimal::from(200)));
        assert_eq!(stats_b.peak_drawdown_pct, Some(Decimal::from(25)));
    }

    struct SpyEmptyStream;

    impl BacktestDataStream for SpyEmptyStream {
        fn next_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
            Ok(None)
        }

        fn next_decoded_frame(&mut self) -> anyhow::Result<Option<BacktestDecodedFrame>> {
            Ok(None)
        }
    }

    struct SpyDataSource {
        instrument: InstrumentAny,
        opened: Arc<AtomicBool>,
    }

    impl BacktestDataSource for SpyDataSource {
        fn instrument(&self) -> &InstrumentAny {
            &self.instrument
        }

        fn open_stream(
            self: Box<Self>,
            _parquet_path: &Path,
            _from_ms: u64,
            _to_ms: u64,
            _chunk_frames: usize,
        ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
            self.opened.store(true, Ordering::SeqCst);
            Ok(Box::new(SpyEmptyStream))
        }
    }

    fn test_perp_instrument(instrument_id: &str, settlement_currency: Currency) -> InstrumentAny {
        use nautilus_core::UnixNanos;
        use nautilus_model::{
            identifiers::Symbol,
            instruments::CryptoPerpetual,
            types::{Price, Quantity},
        };

        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from(instrument_id))
                .raw_symbol(Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(settlement_currency)
                .settlement_currency(settlement_currency)
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.10"))
                .size_increment(Quantity::from("0.0001"))
                .ts_event(UnixNanos::from(1u64))
                .ts_init(UnixNanos::from(1u64))
                .build()
                .unwrap(),
        )
    }

    fn test_run_config(venue: Venue, initial_balance: Money) -> BacktestRunConfig {
        BacktestRunConfig {
            job_id: 42,
            trader_id: TraderId::from("TRADER-TEST"),
            venue,
            parquet_path: PathBuf::from("unused.parquet"),
            from_ms: 0,
            to_ms: 1_000,
            initial_balance,
            latency_ms: 0,
            mode: BacktestRunMode::Batch {
                chunk_frames: BACKTEST_CHUNK_FRAMES,
            },
            risk_gate: RiskAdmissionGate::in_memory(None, None),
            strategies: Vec::new(),
        }
    }

    fn test_simulated_venue_spec(venue: Venue, initial_balance: Money) -> SimulatedVenueSpec {
        SimulatedVenueSpec {
            venue,
            oms_type: OmsType::Netting,
            account_type: AccountType::Margin,
            book_type: BookType::L2_MBP,
            starting_balances: vec![initial_balance],
            base_currency: Some(Currency::USDC()),
            default_leverage: Decimal::ONE,
            maker_fee: Decimal::from_parts(15, 0, 0, false, 5),
            taker_fee: Decimal::from_parts(5, 0, 0, false, 4),
        }
    }

    #[test]
    fn spawn_rejects_conflicting_starting_balance_before_starting_thread() {
        let venue = Venue::new("HYPERLIQUID");
        let inst = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());

        // 1. Conflicting balance amount: 10_000 USDC in spec vs 100_000 USDC in cfg.
        let opened = Arc::new(AtomicBool::new(false));
        let res = BacktestHostHandle::spawn(
            test_simulated_venue_spec(venue, Money::new(10_000.0, Currency::USDC())),
            SpyDataSource {
                instrument: inst.clone(),
                opened: Arc::clone(&opened),
            },
            test_run_config(venue, Money::new(100_000.0, Currency::USDC())),
        );
        let err = match res {
            Ok(_) => panic!("mismatched starting_balance must fail closed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("starting_balance"),
            "unexpected error: {err}"
        );
        assert!(
            !opened.load(Ordering::SeqCst),
            "engine thread / open_stream must NOT run when starting_balance conflicts"
        );

        // 2. Empty starting_balances.
        let opened = Arc::new(AtomicBool::new(false));
        let mut empty_spec =
            test_simulated_venue_spec(venue, Money::new(10_000.0, Currency::USDC()));
        empty_spec.starting_balances.clear();
        let err = match BacktestHostHandle::spawn(
            empty_spec,
            SpyDataSource {
                instrument: inst.clone(),
                opened: Arc::clone(&opened),
            },
            test_run_config(venue, Money::new(10_000.0, Currency::USDC())),
        ) {
            Ok(_) => panic!("empty starting_balances must fail closed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("must not be empty"),
            "unexpected error: {err}"
        );
        assert!(!opened.load(Ordering::SeqCst));

        // 3. Multiple starting_balances entries.
        let opened = Arc::new(AtomicBool::new(false));
        let mut multi_spec =
            test_simulated_venue_spec(venue, Money::new(10_000.0, Currency::USDC()));
        multi_spec
            .starting_balances
            .push(Money::new(1.0, Currency::BTC()));
        let err = match BacktestHostHandle::spawn(
            multi_spec,
            SpyDataSource {
                instrument: inst.clone(),
                opened: Arc::clone(&opened),
            },
            test_run_config(venue, Money::new(10_000.0, Currency::USDC())),
        ) {
            Ok(_) => panic!("multi-entry starting_balances must fail closed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("single entry"),
            "unexpected error: {err}"
        );
        assert!(!opened.load(Ordering::SeqCst));

        // 4. Conflicting starting_balance currency (USDT vs USDC).
        let opened = Arc::new(AtomicBool::new(false));
        let mut wrong_ccy_spec =
            test_simulated_venue_spec(venue, Money::new(10_000.0, Currency::USDT()));
        wrong_ccy_spec.base_currency = Some(Currency::USDT());
        let err = match BacktestHostHandle::spawn(
            wrong_ccy_spec,
            SpyDataSource {
                instrument: inst.clone(),
                opened: Arc::clone(&opened),
            },
            test_run_config(venue, Money::new(10_000.0, Currency::USDC())),
        ) {
            Ok(_) => panic!("mismatched starting_balance currency must fail closed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("currency"),
            "unexpected error: {err}"
        );
        assert!(!opened.load(Ordering::SeqCst));

        // 5. Conflicting base_currency (USDT vs USDC).
        let opened = Arc::new(AtomicBool::new(false));
        let mut wrong_base_spec =
            test_simulated_venue_spec(venue, Money::new(10_000.0, Currency::USDC()));
        wrong_base_spec.base_currency = Some(Currency::USDT());
        let err = match BacktestHostHandle::spawn(
            wrong_base_spec,
            SpyDataSource {
                instrument: inst,
                opened: Arc::clone(&opened),
            },
            test_run_config(venue, Money::new(10_000.0, Currency::USDC())),
        ) {
            Ok(_) => panic!("mismatched base_currency must fail closed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("base_currency"),
            "unexpected error: {err}"
        );
        assert!(!opened.load(Ordering::SeqCst));
    }

    #[test]
    fn spawn_rejects_conflicting_venue_and_data_source_before_starting_thread() {
        let hl_venue = Venue::new("HYPERLIQUID");
        let binance_venue = Venue::new("BINANCE");
        let balance = Money::new(10_000.0, Currency::USDC());
        let hl_inst = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());
        let binance_inst = test_perp_instrument("BTC-USD-PERP.BINANCE", Currency::USDC());
        let usdt_hl_inst = test_perp_instrument("BTC-USDT-PERP.HYPERLIQUID", Currency::USDT());

        // 1. SimulatedVenueSpec venue conflicts with BacktestRunConfig venue.
        let opened = Arc::new(AtomicBool::new(false));
        let binance_spec = test_simulated_venue_spec(binance_venue, balance);
        let err = match BacktestHostHandle::spawn(
            binance_spec,
            SpyDataSource {
                instrument: hl_inst,
                opened: Arc::clone(&opened),
            },
            test_run_config(hl_venue, balance),
        ) {
            Ok(_) => panic!("mismatched spec/cfg venue must fail closed"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("venue"), "unexpected error: {err}");
        assert!(!opened.load(Ordering::SeqCst));

        // 2. Data source instrument venue conflicts with configured venue.
        let opened = Arc::new(AtomicBool::new(false));
        let err = match BacktestHostHandle::spawn(
            test_simulated_venue_spec(hl_venue, balance),
            SpyDataSource {
                instrument: binance_inst,
                opened: Arc::clone(&opened),
            },
            test_run_config(hl_venue, balance),
        ) {
            Ok(_) => panic!("mismatched data-source instrument venue must fail closed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("BacktestDataSource instrument"),
            "unexpected error: {err}"
        );
        assert!(!opened.load(Ordering::SeqCst));

        // 3. Data source instrument settlement currency conflicts with initial balance currency.
        let opened = Arc::new(AtomicBool::new(false));
        let err = match BacktestHostHandle::spawn(
            test_simulated_venue_spec(hl_venue, balance),
            SpyDataSource {
                instrument: usdt_hl_inst,
                opened: Arc::clone(&opened),
            },
            test_run_config(hl_venue, balance),
        ) {
            Ok(_) => panic!("mismatched instrument settlement currency must fail closed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("settlement_currency"),
            "unexpected error: {err}"
        );
        assert!(!opened.load(Ordering::SeqCst));
    }

    #[test]
    fn spawn_accepts_consistent_venue_spec_config_and_data_source() {
        let venue = Venue::new("HYPERLIQUID");
        let balance = Money::new(25_000.0, Currency::USDC());
        let inst = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());
        let opened = Arc::new(AtomicBool::new(false));

        let handle = BacktestHostHandle::spawn(
            test_simulated_venue_spec(venue, balance),
            SpyDataSource {
                instrument: inst,
                opened: Arc::clone(&opened),
            },
            test_run_config(venue, balance),
        )
        .expect("consistent venue spec, config, and data source must spawn");

        let deadline = Instant::now() + Duration::from_secs(5);
        let status = loop {
            let s = handle.backtest_status();
            if matches!(
                s.state,
                ReplayState::Completed | ReplayState::Failed | ReplayState::Stopped
            ) {
                break s;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for empty backtest to complete: {s:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        };

        assert_eq!(status.state, ReplayState::Completed, "{status:?}");
        assert!(
            opened.load(Ordering::SeqCst),
            "consistent config must open backtest stream on engine thread"
        );
        assert_eq!(status.configured_initial_balance, Some(balance));
        assert_eq!(status.job_initial_balance, Some(balance));
        assert_eq!(
            status.summary.as_ref().and_then(|s| s.initial_balance),
            Some(balance)
        );
    }
}
