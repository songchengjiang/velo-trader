//! Unified Nautilus [`BacktestEngine`] host powering both `--environment backtest`
//! (full-speed streaming batch) and `--environment replay` (paced streaming with interactive controls).

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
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
use nautilus_core::{DurationNanos, UUID4, UnixNanos};
use nautilus_execution::models::{
    fee::{FeeModelHandle, MakerTakerFeeModel},
    fill::{DefaultFillModel, FillModelHandle},
    latency::{LatencyModelHandle, StaticLatencyModel},
};
use nautilus_model::{
    accounts::Account,
    data::{Data, HasTsInit, QuoteTick},
    enums::{AccountType, BookType, LiquiditySide, OmsType, OrderSide, OrderStatus, PositionSide},
    events::{AccountState, OrderEventAny, OrderFilled},
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use tokio::sync::{mpsc, oneshot, watch};
use ustr::Ustr;
use velo_command::{
    command::{Command, QueryTarget},
    protocol::{
        AmendResult, BacktestSummary, BookLevel, BookSnapshotResult, CancelBatchItem,
        CancelBatchResult, CancelBatchStatus, CancelResult, CloseBatchItem, CloseBatchOutcome,
        CloseBatchResult, CommandError, CommandResult, ExchangeResult, ReplayState, ReplayStatus,
    },
};

pub mod funding;
use funding::{FundingClock, FundingPlan};

use crate::{
    backtest_strategy_core::{order_to_status_report, order_to_status_report_at},
    bridge::{
        BacktestStepHandler, BacktestStepHandlerFactory, BridgeSubscriptions, BridgeTelemetry,
        VeloStrategyBridge,
    },
    manual_desk::{MANUAL_DESK_STRATEGY_ID, ManualDeskWaiters, VeloManualDesk},
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
    risk_gate::{OrderBookFreshness, RiskAdmissionGate, extract_opening_price_checks},
};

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
    pub prob_fill_on_limit: f64,
    pub prob_slippage: f64,
    pub random_seed: Option<u64>,
    pub latency_insert_ms: u64,
    pub latency_update_ms: u64,
    pub latency_cancel_ms: u64,
    pub trade_execution: bool,
}

pub type SubscriptionValidator =
    Arc<dyn Fn(&BridgeSubscriptions) -> anyhow::Result<()> + Send + Sync>;

/// Shared read-only in-memory dataset for zero-I/O parallel parameter optimization.
#[derive(Clone)]
pub struct InMemoryDataSource {
    pub instruments: Vec<InstrumentAny>,
    pub warmup_batches: Arc<Vec<BacktestDataBatch>>,
    pub batches: Arc<Vec<BacktestDataBatch>>,
    pub funding: Option<FundingPlan>,
    pub binding_ids: Vec<String>,
    pub record_ledger: bool,
    pub validator: Option<SubscriptionValidator>,
}

struct InMemoryDataStream {
    warmup: Arc<Vec<BacktestDataBatch>>,
    warmup_idx: usize,
    batches: Arc<Vec<BacktestDataBatch>>,
    batch_idx: usize,
}

impl BacktestDataStream for InMemoryDataStream {
    fn next_warmup_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        let out = self.warmup.get(self.warmup_idx).cloned();
        if out.is_some() {
            self.warmup_idx += 1;
        }
        Ok(out)
    }
    fn next_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        let out = self.batches.get(self.batch_idx).cloned();
        if out.is_some() {
            self.batch_idx += 1;
        }
        Ok(out)
    }
    fn next_decoded_frame(&mut self) -> anyhow::Result<Option<BacktestDecodedFrame>> {
        Ok(None)
    }
}

impl BacktestDataSource for InMemoryDataSource {
    fn instrument(&self) -> &InstrumentAny {
        &self.instruments[0]
    }
    fn instruments(&self) -> Vec<InstrumentAny> {
        self.instruments.clone()
    }
    fn record_ledger(&self) -> bool {
        self.record_ledger
    }
    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        Ok(self.funding.clone())
    }
    fn binding_ids(&self) -> Vec<String> {
        self.binding_ids.clone()
    }
    fn validate_subscription(&self, sub: &BridgeSubscriptions) -> anyhow::Result<()> {
        if let Some(v) = &self.validator {
            v(sub)
        } else {
            Ok(())
        }
    }
    fn open_stream(
        self: Box<Self>,
        _: &Path,
        _: u64,
        _: u64,
        _: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
        Ok(Box::new(InMemoryDataStream {
            warmup: self.warmup_batches,
            warmup_idx: 0,
            batches: self.batches,
            batch_idx: 0,
        }))
    }
}

#[derive(Clone, Debug)]
pub struct BacktestDataBatch {
    pub data: Vec<Data>,
    pub quote_frames: Vec<(InstrumentId, u64)>,
    pub first_time_ms: u64,
    pub last_time_ms: u64,
    pub frames: u64,
}

#[derive(Clone, Debug)]
pub struct BacktestDecodedFrame {
    pub time_ms: u64,
    pub data: Vec<Data>,
    pub quote_frames: Vec<(InstrumentId, u64)>,
}

pub trait BacktestDataStream {
    fn next_warmup_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        Ok(None)
    }
    fn next_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>>;
    fn next_decoded_frame(&mut self) -> anyhow::Result<Option<BacktestDecodedFrame>>;
}

pub trait BacktestDataSource: Send + 'static {
    fn instrument(&self) -> &InstrumentAny;
    fn instruments(&self) -> Vec<InstrumentAny> {
        vec![self.instrument().clone()]
    }
    fn record_ledger(&self) -> bool {
        false
    }
    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        Ok(Some(FundingPlan::default()))
    }
    fn binding_ids(&self) -> Vec<String> {
        Vec::new()
    }
    fn validate_subscription(&self, _: &BridgeSubscriptions) -> anyhow::Result<()> {
        Ok(())
    }
    fn open_stream(
        self: Box<Self>,
        parquet_path: &Path,
        from_ms: u64,
        to_ms: u64,
        chunk_frames: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>>;
}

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

#[derive(Clone, Debug)]
pub enum BacktestRunMode {
    Batch { chunk_frames: usize },
    Replay { speed: Decimal },
}

pub enum MountedHandler {
    Ready {
        subscriptions: BridgeSubscriptions,
        handler: Box<dyn BacktestStepHandler + Send>,
    },
    Factory(Box<dyn BacktestStepHandlerFactory>),
}

pub struct MountedBacktestStrategy {
    pub strategy_id: StrategyId,
    pub handler: MountedHandler,
    pub telemetry: BridgeTelemetry,
}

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
    #[must_use]
    pub fn new(bucket_ms: u64, initial_equity: Decimal) -> Self {
        let init = initial_equity.to_f64().unwrap_or(f64::NAN);
        Self {
            bucket_ms: bucket_ms.max(1),
            prev_closed_equity: init,
            current_bucket: None,
            current_bucket_equity: init,
            peak_equity: initial_equity.max(Decimal::ZERO),
            peak_drawdown_pct: Decimal::ZERO,
            sample_count: 0,
            mean: 0.0,
            m2: 0.0,
            non_positive_equity: !(init.is_finite() && init > 0.0),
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
                && let Some(pct) = dd
                    .checked_div(self.peak_equity)
                    .and_then(|r| r.checked_mul(Decimal::from(100)))
                && pct > self.peak_drawdown_pct
            {
                self.peak_drawdown_pct = pct;
            }
        }
    }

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
        let (n_f, k_f, n_new_f) = (n_old as f64, count as f64, n_new as f64);
        let new_mean = self.mean * (n_f / n_new_f);
        let new_m2 = self.m2 + self.mean * self.mean * n_f * (k_f / n_new_f);
        if !new_mean.is_finite() || !new_m2.is_finite() {
            self.non_finite_return = true;
            return;
        }
        self.sample_count = n_new;
        self.mean = new_mean;
        self.m2 = new_m2;
    }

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
                self.merge_zero_returns(bucket - cur - 1);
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
        self.m2 += delta * (ret - self.mean);
    }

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
        let annual = (365.0 * 86_400_000.0) / (self.bucket_ms as f64);
        let mean_return = (self.sample_count >= 1 && self.mean.is_finite()).then_some(self.mean);
        let std_dev = (self.sample_count >= 2)
            .then(|| (self.m2 / (self.sample_count - 1) as f64).max(0.0).sqrt())
            .filter(|sd| sd.is_finite());
        let (sharpe, reason) = if self.non_positive_equity {
            (None, Some("non_positive_equity".to_owned()))
        } else if self.non_finite_return {
            (None, Some("non_finite_return".to_owned()))
        } else if self.sample_count < 2 {
            (None, Some("insufficient_return_samples".to_owned()))
        } else {
            match (mean_return, std_dev) {
                (Some(m), Some(sd)) if sd > 0.0 => {
                    let s = (m / sd) * annual.sqrt();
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
        let peak_dd = if self.peak_drawdown_pct.is_zero() {
            Decimal::ZERO
        } else {
            self.peak_drawdown_pct.normalize()
        };
        BacktestReturnStats {
            bucket_ms: self.bucket_ms,
            sample_count: self.sample_count,
            mean_return,
            std_dev,
            annualization_periods_per_year: annual,
            sharpe,
            sharpe_unavailable_reason: reason,
            peak_drawdown_pct: Some(peak_dd),
        }
    }
}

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

#[allow(clippy::large_enum_variant)]
pub enum BacktestControl {
    Pause {
        reply: oneshot::Sender<Result<ReplayStatus, CommandError>>,
    },
    Resume {
        reply: oneshot::Sender<Result<ReplayStatus, CommandError>>,
    },
    SetSpeed {
        speed: Decimal,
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
        command: Command,
        instrument: Option<String>,
        reply: oneshot::Sender<Result<CommandResult, CommandError>>,
    },
    Query {
        target: QueryTarget,
        instrument: Option<InstrumentId>,
        reply: oneshot::Sender<Result<CommandResult, CommandError>>,
    },
}

const NO_TIME_MS: u64 = u64::MAX;

struct BacktestAtomicProgress {
    frames: AtomicU64,
    time_ms: AtomicU64,
}

impl BacktestAtomicProgress {
    fn new() -> Self {
        Self {
            frames: AtomicU64::new(0),
            time_ms: AtomicU64::new(NO_TIME_MS),
        }
    }
    fn set(&self, frames: u64, time_ms: Option<u64>) {
        self.frames.store(frames, Ordering::Relaxed);
        self.time_ms
            .store(time_ms.unwrap_or(NO_TIME_MS), Ordering::Relaxed);
    }
    fn load(&self) -> (u64, Option<u64>) {
        let raw = self.time_ms.load(Ordering::Relaxed);
        (
            self.frames.load(Ordering::Relaxed),
            (raw != NO_TIME_MS).then_some(raw),
        )
    }
}

/// Handle to a running or completed `BacktestEngine` job on its dedicated OS thread.
pub struct BacktestHostHandle {
    pub job_id: u64,
    status_rx: watch::Receiver<BacktestRunStatus>,
    progress: Arc<BacktestAtomicProgress>,
    snapshot: Arc<Mutex<BacktestSnapshot>>,
    control_tx: mpsc::UnboundedSender<BacktestControl>,
    stop_flag: Arc<AtomicBool>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl Drop for BacktestHostHandle {
    fn drop(&mut self) {
        if let Some(join) = self.join.take() {
            self.stop_flag.store(true, Ordering::SeqCst);
            let _ = join.join();
        }
    }
}

impl BacktestHostHandle {
    pub fn spawn<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
    ) -> anyhow::Result<Self> {
        Self::spawn_with_stop_flag(venue_cfg, source, cfg, Arc::new(AtomicBool::new(false)))
    }

    pub fn spawn_with_stop_flag<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
        stop_flag: Arc<AtomicBool>,
    ) -> anyhow::Result<Self> {
        Self::spawn_with_options(venue_cfg, source, cfg, stop_flag, None)
    }

    pub fn spawn_with_options<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
        stop_flag: Arc<AtomicBool>,
        return_bucket_ms: Option<u64>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            return_bucket_ms != Some(0),
            "return_bucket_ms must be greater than zero"
        );
        for inst in source.instruments() {
            validate_spawn_config(&venue_cfg, &inst, &cfg)?;
        }
        cfg.risk_gate
            .begin_simulation(cfg.initial_balance.as_decimal(), cfg.from_ms);
        let (status_tx, status_rx) = watch::channel(BacktestRunStatus {
            state: ReplayState::Running,
            job_id: Some(cfg.job_id),
            configured_initial_balance: Some(cfg.initial_balance),
            job_initial_balance: Some(cfg.initial_balance),
            ..BacktestRunStatus::default()
        });
        let progress = Arc::new(BacktestAtomicProgress::new());
        let snapshot = Arc::new(Mutex::new(BacktestSnapshot {
            instrument: Some(source.instrument().clone()),
            summary: BacktestSummary {
                initial_balance: Some(cfg.initial_balance),
                ..BacktestSummary::default()
            },
            ..BacktestSnapshot::default()
        }));
        let (control_tx, control_rx) = mpsc::unbounded_channel();
        let (snap_c, prog_c, stop_c, job_id) = (
            Arc::clone(&snapshot),
            Arc::clone(&progress),
            Arc::clone(&stop_flag),
            cfg.job_id,
        );
        let boxed_source: Box<dyn BacktestDataSource> = Box::new(source);
        let join = std::thread::Builder::new()
            .name(format!("velo-backtest-{job_id}"))
            .spawn(move || {
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run_engine_thread(
                        venue_cfg,
                        boxed_source,
                        cfg,
                        &status_tx,
                        &prog_c,
                        &snap_c,
                        control_rx,
                        &stop_c,
                        return_bucket_ms,
                    )
                }));
                if let Err(err) = outcome.unwrap_or_else(|panic| {
                    let detail = panic
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| panic.downcast_ref::<&str>().copied())
                        .unwrap_or("unknown panic");
                    Err(anyhow::anyhow!("Backtest worker panicked: {detail}"))
                }) {
                    status_tx.send_modify(|s| {
                        s.state = ReplayState::Failed;
                        s.error = Some(err.to_string());
                    });
                }
            })?;
        Ok(Self {
            job_id,
            status_rx,
            progress,
            snapshot,
            control_tx,
            stop_flag,
            join: Some(join),
        })
    }

    #[must_use]
    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop_flag)
    }
    #[must_use]
    pub fn subscribe_status(&self) -> watch::Receiver<BacktestRunStatus> {
        self.status_rx.clone()
    }
    #[must_use]
    pub fn snapshot(&self) -> BacktestSnapshot {
        self.snapshot.lock().unwrap().clone()
    }
    #[must_use]
    pub fn replay_status(&self) -> ReplayStatus {
        to_replay_status(&self.backtest_status())
    }
    pub fn request_stop_nonblocking(&self) {
        self.stop_flag.store(true, Ordering::SeqCst);
    }

    #[must_use]
    pub fn backtest_status(&self) -> BacktestRunStatus {
        let mut s = self.status_rx.borrow().clone();
        if s.state.is_active() {
            let (f, t) = self.progress.load();
            s.frames = f;
            s.time_ms = t;
        }
        s
    }

    async fn call_control<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<Result<T, CommandError>>) -> BacktestControl,
    ) -> Result<T, CommandError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(build(tx))
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine is not active"))?;
        rx.await
            .map_err(|_| CommandError::new("replay_not_active", "Replay engine closed"))?
    }

    pub async fn pause(&self) -> Result<ReplayStatus, CommandError> {
        self.call_control(|reply| BacktestControl::Pause { reply })
            .await
    }
    pub async fn resume(&self) -> Result<ReplayStatus, CommandError> {
        self.call_control(|reply| BacktestControl::Resume { reply })
            .await
    }
    pub async fn set_speed(&self, speed: Decimal) -> Result<ReplayStatus, CommandError> {
        self.call_control(|reply| BacktestControl::SetSpeed { speed, reply })
            .await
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
        self.call_control(|reply| BacktestControl::AttachStrategy { strategy, reply })
            .await
    }
    pub fn enqueue_detach_strategy(&self, strategy_id: StrategyId) {
        let (reply, _) = oneshot::channel();
        let _ = self
            .control_tx
            .send(BacktestControl::DetachStrategy { strategy_id, reply });
    }
    pub async fn poll_strategy_controls(
        &self,
        strategy_id: StrategyId,
    ) -> Result<(), CommandError> {
        self.call_control(|reply| BacktestControl::PollStrategyControls { strategy_id, reply })
            .await
    }
    pub async fn detach_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        self.call_control(|reply| BacktestControl::DetachStrategy { strategy_id, reply })
            .await
    }
    pub async fn pause_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        self.call_control(|reply| BacktestControl::PauseStrategy { strategy_id, reply })
            .await
    }
    pub async fn resume_strategy(&self, strategy_id: StrategyId) -> Result<(), CommandError> {
        self.call_control(|reply| BacktestControl::ResumeStrategy { strategy_id, reply })
            .await
    }
    pub async fn execute_manual_command(
        &self,
        command: Command,
        instrument: Option<String>,
    ) -> Result<CommandResult, CommandError> {
        self.call_control(|reply| BacktestControl::ManualCommand {
            command,
            instrument,
            reply,
        })
        .await
    }
    /// Reads Nautilus `Cache` directly on the engine thread at a frame boundary (zero per-frame snapshots).
    pub async fn query_live_cache(
        &self,
        target: QueryTarget,
        instrument: Option<InstrumentId>,
    ) -> Result<CommandResult, CommandError> {
        self.call_control(|reply| BacktestControl::Query {
            target,
            instrument,
            reply,
        })
        .await
    }
    pub fn wait_blocking(&mut self) -> BacktestRunStatus {
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
        self.backtest_status()
    }
}

fn validate_spawn_config(
    v: &SimulatedVenueSpec,
    inst: &InstrumentAny,
    cfg: &BacktestRunConfig,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        v.venue == cfg.venue,
        "SimulatedVenueSpec venue ({}) conflicts with BacktestRunConfig venue ({})",
        v.venue,
        cfg.venue
    );
    anyhow::ensure!(
        inst.id().venue == cfg.venue,
        "BacktestDataSource instrument ({}) belongs to venue ({}) which conflicts with BacktestRunConfig venue ({})",
        inst.id(),
        inst.id().venue,
        cfg.venue
    );
    anyhow::ensure!(
        !v.starting_balances.is_empty(),
        "SimulatedVenueSpec starting_balances must not be empty (expected {})",
        cfg.initial_balance
    );
    anyhow::ensure!(
        v.starting_balances.len() == 1,
        "SimulatedVenueSpec starting_balances must contain a single entry matching BacktestRunConfig initial_balance ({}), got {:?}",
        cfg.initial_balance,
        v.starting_balances
    );
    let sim_bal = v.starting_balances[0];
    anyhow::ensure!(
        sim_bal.currency == cfg.initial_balance.currency,
        "SimulatedVenueSpec starting_balance currency ({}) conflicts with BacktestRunConfig initial_balance currency ({})",
        sim_bal.currency,
        cfg.initial_balance.currency
    );
    anyhow::ensure!(
        sim_bal == cfg.initial_balance,
        "SimulatedVenueSpec starting_balance ({sim_bal}) conflicts with BacktestRunConfig initial_balance ({})",
        cfg.initial_balance
    );
    anyhow::ensure!(
        v.base_currency
            .is_none_or(|c| c == cfg.initial_balance.currency),
        "SimulatedVenueSpec base_currency ({:?}) conflicts with BacktestRunConfig initial_balance currency ({})",
        v.base_currency,
        cfg.initial_balance.currency
    );
    anyhow::ensure!(
        inst.settlement_currency() == cfg.initial_balance.currency,
        "BacktestDataSource instrument ({}) settlement_currency ({}) conflicts with BacktestRunConfig initial_balance currency ({})",
        inst.id(),
        inst.settlement_currency(),
        cfg.initial_balance.currency
    );
    Ok(())
}

fn finish_unstarted(ids: &[StrategyId]) {
    for id in ids {
        if let Some(mut b) = try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner()) {
            b.finish_unstarted_backtest();
        }
    }
}

fn build_mounted_handler(
    handler: MountedHandler,
    engine: &BacktestEngine,
    stop_flag: &Arc<AtomicBool>,
) -> std::io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
    match handler {
        MountedHandler::Ready {
            subscriptions,
            handler,
        } => Ok((handler as Box<dyn BacktestStepHandler>, subscriptions)),
        MountedHandler::Factory(f) => f.build_on_engine_thread_with_stop_flag(
            engine.kernel().cache.clone(),
            Arc::clone(stop_flag),
        ),
    }
}

fn run_chunk(engine: &mut BacktestEngine, data: Vec<Data>) -> anyhow::Result<()> {
    engine.add_data(data, None, false, true)?;
    engine.run(None, None, None, true)?;
    engine.clear_data();
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn run_engine_thread(
    sim_cfg: SimulatedVenueSpec,
    source: Box<dyn BacktestDataSource>,
    cfg: BacktestRunConfig,
    status_tx: &watch::Sender<BacktestRunStatus>,
    progress: &Arc<BacktestAtomicProgress>,
    snapshot: &Arc<Mutex<BacktestSnapshot>>,
    mut control_rx: mpsc::UnboundedReceiver<BacktestControl>,
    stop_flag: &Arc<AtomicBool>,
    return_bucket_ms: Option<u64>,
) -> anyhow::Result<()> {
    let mut engine = BacktestEngine::new(
        BacktestEngineConfig::builder()
            .trader_id(cfg.trader_id)
            .load_state(false)
            .save_state(false)
            .bypass_logging(true)
            .build(),
    )?;
    let venue = sim_cfg.venue;
    let fill_model = FillModelHandle::new(DefaultFillModel::new(
        sim_cfg.prob_fill_on_limit,
        sim_cfg.prob_slippage,
        sim_cfg.random_seed,
    )?);
    // Retain new orders up to their simulated send time: a fault or manual withdrawal
    // must still release the reservation. Nautilus cannot recall a delayed submit.
    // Amendments/cancels of resting orders use only the exchange latency model.
    let explicit = sim_cfg.latency_insert_ms != 0
        || sim_cfg.latency_update_ms != 0
        || sim_cfg.latency_cancel_ms != 0;
    let delays = if explicit {
        crate::bridge::DispatchDelays::new(sim_cfg.latency_insert_ms, 0)
    } else {
        crate::bridge::DispatchDelays::new(cfg.latency_ms, cfg.latency_ms)
    };
    let latency_model =
        (sim_cfg.latency_update_ms > 0 || sim_cfg.latency_cancel_ms > 0).then(|| {
            LatencyModelHandle::new(StaticLatencyModel::new(
                DurationNanos::ZERO,
                DurationNanos::ZERO,
                DurationNanos::new(sim_cfg.latency_update_ms.saturating_mul(1_000_000)),
                DurationNanos::new(sim_cfg.latency_cancel_ms.saturating_mul(1_000_000)),
            ))
        });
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
        &cfg,
    ));
    engine.add_venue(
        NautilusSimulatedVenueConfig::builder()
            .venue(sim_cfg.venue)
            .oms_type(sim_cfg.oms_type)
            .account_type(sim_cfg.account_type)
            .book_type(sim_cfg.book_type)
            .starting_balances(sim_cfg.starting_balances)
            .maybe_base_currency(sim_cfg.base_currency)
            .default_leverage(sim_cfg.default_leverage)
            .bar_execution(false)
            .trade_execution(sim_cfg.trade_execution)
            .fill_model(fill_model)
            .maybe_latency_model(latency_model)
            .fee_model(fee_model)
            .modules(vec![SimulationModuleHandle::from_rc(equity.clone())])
            .build()?,
    )?;

    let instrument = source.instrument().clone();
    let instruments = source.instruments();
    for inst in &instruments {
        engine.add_instrument(inst)?;
    }

    let window_open = UnixNanos::from(cfg.from_ms.saturating_mul(1_000_000));
    let control_time = Rc::new(Cell::new(window_open));
    engine.add_strategy(
        VeloManualDesk::new(ManualDeskWaiters::new(), cfg.risk_gate.clone()).with_replay(
            instruments.iter().map(Instrument::id),
            delays,
            Rc::clone(&control_time),
        ),
    )?;

    // Pre-mount all strategies BEFORE feeding any data -> ZERO missed frames (including Frame 0).
    let mut telemetries = Vec::with_capacity(cfg.strategies.len());
    let mut mounted_strategy_ids = Vec::with_capacity(cfg.strategies.len());
    let mut strategies_iter = cfg.strategies.into_iter();
    while let Some(strat) = strategies_iter.next() {
        let built =
            build_mounted_handler(strat.handler, &engine, stop_flag).and_then(|(mut h, subs)| {
                if let Err(e) = source.validate_subscription(&subs) {
                    h.on_finish_with_context(Vec::new(), Vec::new());
                    return Err(std::io::Error::other(e.to_string()));
                }
                Ok((h, subs))
            });
        let mount_res: anyhow::Result<()> = match built {
            Ok((handler, subs)) => {
                let bridge = VeloStrategyBridge::new_backtest_with_delays(
                    strat.strategy_id,
                    subs,
                    handler,
                    delays,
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
            finish_unstarted(&mounted_strategy_ids);
            for remaining in strategies_iter {
                match remaining.handler {
                    MountedHandler::Factory(f) => f.abort_startup(),
                    MountedHandler::Ready { mut handler, .. } => {
                        handler.on_finish_with_context(Vec::new(), Vec::new())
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
        let (mut order_ids, mut next) = (HashMap::new(), 0u64);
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
                let owner = bindings
                    .get(&e.strategy_id())
                    .cloned()
                    .unwrap_or_else(|| e.strategy_id().to_string());
                let mut entry = serde_json::json!({"time_ns": e.ts_event().as_u64(), "instrument": e.instrument_id(), "strategy": e.strategy_id(), "order": id, "event": format!("{:?}", e.event_type()), "binding_id": &owner});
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
                finish_unstarted(&mounted_strategy_ids);
                engine.dispose();
                return Err(err);
            }
        };

    let (mut total_frames, mut first_time_ms, mut last_time_ms) = (0u64, None, None);
    let (mut stopped_reply, mut was_stopped, mut ran_any_chunk) = (None, false, false);
    let mut run_error: Option<anyhow::Error> = None;

    // Indicator-only pre-roll before active trading window.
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
                try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner())
                    .ok_or_else(|| anyhow::anyhow!("missing warmup strategy {id}"))?
                    .warmup(&batch.data)?;
            }
            run_chunk(&mut engine, batch.data)?;
            ran_any_chunk = true;
        }
        Ok(())
    })();
    if let Err(err) = warmup {
        run_error = Some(err);
    }

    match &cfg.mode {
        _ if run_error.is_some() || was_stopped => {}
        BacktestRunMode::Batch { .. } => {
            loop {
                let batch = match batcher.next_batch() {
                    Ok(Some(b)) => b,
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
                        BacktestControl::SetSpeed { reply, .. } => {
                            let _ = reply.send(Err(CommandError::new(
                                "unsupported_in_backtest",
                                "Backtest batch mode does not support speed control",
                            )));
                        }
                        BacktestControl::AttachStrategy { reply, .. } => {
                            let _ = reply.send(Err(CommandError::new("backtest_already_running", "Mount strategies with `strat start` before running `backtest start`")));
                        }
                        BacktestControl::ManualCommand { reply, .. }
                        | BacktestControl::Query { reply, .. } => {
                            let _ = reply.send(Err(CommandError::new(
                                "unsupported_in_backtest",
                                "Interactive commands are only supported in replay mode",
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
                stage_quote_frames(&mounted_strategy_ids, &batch.quote_frames);
                if let Err(err) = run_chunk(&mut engine, batch.data) {
                    run_error = Some(err);
                    break;
                }
                ran_any_chunk = true;
                first_time_ms.get_or_insert(batch.first_time_ms);
                last_time_ms = Some(batch.last_time_ms);
                total_frames += batch.frames;
                progress.set(total_frames, last_time_ms);
            }
        }
        BacktestRunMode::Replay { speed } => {
            let mut speed_f64 = speed.to_f64().filter(|v| *v > 0.0).unwrap_or(1.0);
            let poll = Duration::from_millis(5);
            let mut pace_wall_start = Instant::now();
            let mut pace_sim_start_ms = cfg.from_ms;
            let (mut paused_at, mut paused_total) = (None::<Instant>, Duration::ZERO);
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
                                status_tx.send_modify(|s| {
                                    s.state = ReplayState::Paused;
                                    s.frames = total_frames;
                                    s.time_ms = last_time_ms;
                                });
                                let _ = reply.send(Ok(to_replay_status(&status_tx.borrow())));
                            }
                        }
                        BacktestControl::Resume { reply } => {
                            if let Some(since) = paused_at.take() {
                                paused_total += since.elapsed();
                                status_tx.send_modify(|s| {
                                    s.state = ReplayState::Running;
                                    s.frames = total_frames;
                                    s.time_ms = last_time_ms;
                                });
                                let _ = reply.send(Ok(to_replay_status(&status_tx.borrow())));
                            } else {
                                let _ = reply.send(Err(CommandError::new(
                                    "replay_not_paused",
                                    "Pause the replay before resuming it",
                                )));
                            }
                        }
                        BacktestControl::SetSpeed { speed: next, reply } => {
                            let Some(next_f64) =
                                next.to_f64().filter(|v| v.is_finite() && *v > 0.0)
                            else {
                                let _ = reply.send(Err(CommandError::new(
                                    "invalid_argument",
                                    "Replay speed must be strictly positive",
                                )));
                                continue;
                            };
                            let now = Instant::now();
                            pace_sim_start_ms = last_time_ms.unwrap_or(cfg.from_ms);
                            pace_wall_start = now;
                            paused_total = Duration::ZERO;
                            if paused_at.is_some() {
                                paused_at = Some(now);
                            }
                            speed_f64 = next_f64;
                            let _ = reply.send(Ok(to_replay_status(&status_tx.borrow())));
                        }
                        BacktestControl::Stop { reply } => {
                            was_stopped = true;
                            stopped_reply = Some(reply);
                        }
                        BacktestControl::AttachStrategy { strategy, reply } => {
                            let (id, telemetry) =
                                (strategy.strategy_id, strategy.telemetry.clone());
                            let res = build_mounted_handler(strategy.handler, &engine, stop_flag)
                                .map_err(|e| {
                                    CommandError::new("strategy_attach_failed", e.to_string())
                                })
                                .and_then(|(h, subs)| {
                                    let mut bridge = VeloStrategyBridge::new_backtest_with_delays(
                                        id,
                                        subs,
                                        h,
                                        delays,
                                        cfg.risk_gate.clone(),
                                        telemetry.clone(),
                                    );
                                    if let Err(err) = bridge.start_handler_at(control_time.get()) {
                                        bridge.finish_unstarted_backtest();
                                        return Err(CommandError::new(
                                            "strategy_attach_failed",
                                            err.to_string(),
                                        ));
                                    }
                                    engine.add_strategy(bridge).map_err(|e| {
                                        CommandError::new("strategy_attach_failed", e.to_string())
                                    })
                                });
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
                            let res = if let Some(mut b) =
                                try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
                            {
                                b.poll_backtest_controls(control_time.get().as_u64());
                                Ok(())
                            } else {
                                Err(CommandError::new(
                                    "strategy_not_found",
                                    "Replay strategy bridge is not active",
                                ))
                            };
                            let _ = reply.send(res);
                        }
                        BacktestControl::PauseStrategy { reply, .. }
                        | BacktestControl::ResumeStrategy { reply, .. } => {
                            let _ = reply.send(Ok(()));
                        }
                        BacktestControl::DetachStrategy { strategy_id, reply } => {
                            let detached = if let Some(mut b) =
                                try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
                            {
                                b.detach_backtest();
                                true
                            } else {
                                false
                            };
                            if detached && ran_any_chunk {
                                settle_replay_at_current_ts(&mut engine);
                            }
                            mounted_strategy_ids.retain(|id| *id != strategy_id);
                            let _ = reply.send(Ok(()));
                        }
                        BacktestControl::Query {
                            target,
                            instrument: filter_id,
                            reply,
                        } => {
                            let _ = reply.send(query_engine_cache(
                                &engine,
                                venue,
                                &instrument,
                                &target,
                                filter_id,
                            ));
                        }
                        BacktestControl::ManualCommand {
                            command,
                            instrument: inst_q,
                            reply,
                        } => {
                            let is_global = matches!(
                                command,
                                Command::Halt
                                    | Command::Resume
                                    | Command::CancelAll { symbol: None }
                                    | Command::Close {
                                        all: true,
                                        symbol: None,
                                        ..
                                    }
                                    | Command::Nuke { symbol: None, .. }
                            );
                            let selected = if is_global {
                                None
                            } else {
                                command
                                    .explicit_symbol()
                                    .or(inst_q.as_deref())
                                    .and_then(|q| {
                                        instruments
                                            .iter()
                                            .find(|i| validate_historical_instrument(i, q).is_ok())
                                    })
                            };
                            if selected.is_none() && !is_global {
                                let _ = reply.send(Err(CommandError::new(
                                    "instrument_required",
                                    "Select a valid replay instrument",
                                )));
                                continue;
                            }
                            let _ = reply.send(execute_backtest_manual_command(
                                &mut engine,
                                venue,
                                &instruments,
                                selected,
                                &instrument,
                                &cfg.risk_gate,
                                control_time.get(),
                                &command,
                                if is_global { None } else { inst_q.as_deref() },
                            ));
                        }
                    }
                }
                if was_stopped {
                    break;
                }
                if paused_at.is_some() {
                    std::thread::sleep(poll);
                    continue;
                }
                let Some(frame) = pending_frame.take() else {
                    break;
                };
                let target_secs =
                    frame.time_ms.saturating_sub(pace_sim_start_ms) as f64 / 1_000.0 / speed_f64;
                let remaining = target_secs
                    - pace_wall_start
                        .elapsed()
                        .saturating_sub(paused_total)
                        .as_secs_f64();
                if remaining > 0.0 {
                    pending_frame = Some(frame);
                    std::thread::sleep(Duration::from_secs_f64(remaining.min(poll.as_secs_f64())));
                    continue;
                }
                stage_quote_frames(&mounted_strategy_ids, &frame.quote_frames);
                if let Err(err) = run_chunk(&mut engine, frame.data) {
                    run_error = Some(err);
                    break;
                }
                ran_any_chunk = true;
                first_time_ms.get_or_insert(frame.time_ms);
                last_time_ms = Some(frame.time_ms);
                total_frames += 1;
                control_time.set(engine.kernel().clock.borrow().timestamp_ns());
                progress.set(total_frames, last_time_ms);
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
        finish_unstarted(&mounted_strategy_ids);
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
    if let (Some(ts), Some(closing)) = (equity.pending_ts.take(), final_snap.summary.final_equity) {
        equity.record(ts, closing.as_decimal());
        final_snap.summary.max_drawdown = equity.max_drawdown.get().normalize();
    }
    final_snap.return_stats = equity.returns.take().map(|mut t| t.finalize(None));
    let funding_total = equity.funding.total.get().normalize();
    final_snap.summary.funding_cashflow = funding_total;
    final_snap.summary.total_funding = funding_total;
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
        try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner())
            .ok_or_else(|| anyhow::anyhow!("missing strategy {id} at window open"))?
            .open_trading_window(start)?;
    }
    Ok(())
}

fn stage_quote_frames(ids: &[StrategyId], frames: &[(InstrumentId, u64)]) {
    for id in ids {
        if let Some(mut b) = try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner()) {
            b.stage_quote_frames(frames);
        }
    }
}

struct PortfolioSampler {
    funding: FundingClock,
    from_ms: u64,
    pending_ts: Cell<Option<UnixNanos>>,
    current_equity: Box<dyn Fn() -> Option<Decimal>>,
    peak_equity: Cell<Decimal>,
    max_drawdown: Cell<Decimal>,
    returns: RefCell<Option<ReturnBucketAccumulator>>,
    risk_gate: RiskAdmissionGate,
    mark_exposure: bool,
}

impl PortfolioSampler {
    fn new(
        engine: &BacktestEngine,
        venue: Venue,
        initial_equity: Decimal,
        return_bucket_ms: Option<u64>,
        from_ms: u64,
        funding: FundingClock,
        cfg: &BacktestRunConfig,
    ) -> Self {
        // Batch configurations are fixed. Interactive Replay can enable limits mid-run.
        let mark_exposure = matches!(cfg.mode, BacktestRunMode::Replay { .. })
            || cfg.risk_gate.has_exposure_limits();
        let (cache, portfolio, currency) = (
            engine.kernel().cache.clone(),
            engine.kernel().portfolio.clone(),
            Currency::USDC(),
        );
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
            risk_gate: cfg.risk_gate.clone(),
            mark_exposure,
        }
    }

    fn record(&self, ts: UnixNanos, equity: Decimal) {
        let peak = self.peak_equity.get().max(equity);
        self.peak_equity.set(peak);
        self.max_drawdown
            .set(self.max_drawdown.get().max(peak - equity));
        self.risk_gate.on_equity_at(equity, ts.as_u64() / 1_000_000);
        if let Some(t) = self.returns.borrow_mut().as_mut() {
            t.record_equity(ts.as_u64() / 1_000_000, equity);
        }
    }

    fn begin_timestamp(&self, next: UnixNanos) {
        if let Some(prev) = self.pending_ts.get() {
            if next <= prev {
                return;
            }
            if let Some(eq) = (self.current_equity)() {
                self.record(prev, eq);
            }
        }
        self.risk_gate.advance_simulation(next.as_u64());
        self.pending_ts.set(Some(next));
    }
}

impl SimulationModule for PortfolioSampler {
    fn pre_process(&self, data: &Data) -> anyhow::Result<()> {
        let next = data.ts_init();
        if next.as_millis() < self.from_ms {
            return Ok(());
        }
        self.funding.advance(self, next.as_millis())?;
        self.begin_timestamp(next);
        if !self.mark_exposure {
            return Ok(());
        }
        match data {
            Data::Quote(q) => self.risk_gate.on_quote(q),
            Data::MarkPrice(m) => {
                self.risk_gate
                    .on_mark(m.instrument_id, m.value.as_decimal(), m.ts_event.as_u64())
            }
            _ => {}
        }
        Ok(())
    }
    fn process(&self, _: UnixNanos, _: &ExchangeContext) -> anyhow::Result<SimulationModuleResult> {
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

fn account_state_at(acc: &nautilus_model::accounts::AccountAny, ts_now: UnixNanos) -> AccountState {
    acc.last_event().unwrap_or_else(|| {
        AccountState::new(
            acc.id(),
            acc.account_type(),
            acc.balances().values().copied().collect(),
            vec![],
            true,
            UUID4::new(),
            ts_now,
            ts_now,
            acc.base_currency(),
        )
    })
}

fn fill_to_report(f: &OrderFilled) -> FillReport {
    FillReport::new(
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
    )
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
    let account = account_obj
        .as_deref()
        .map(|acc| account_state_at(acc, ts_now));

    let (mut orders, mut fills) = (Vec::new(), Vec::new());
    let (mut total_fees, mut maker_notional, mut turnover_notional) =
        (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO);
    let (mut maker_fills, mut taker_fills, mut cancel_count) = (0u64, 0u64, 0u64);

    for order in cache.orders(None, None, None, None, None) {
        if order.status() == OrderStatus::Canceled {
            cancel_count += 1;
        }
        orders.push(order_to_status_report_at(
            &order,
            default_account_id,
            ts_now,
        ));
        for ev in order.events() {
            if let OrderEventAny::Filled(f) = ev {
                if let Some(comm) = f.commission {
                    total_fees += comm.as_decimal();
                }
                let notional = (f.last_qty.as_decimal() * f.last_px.as_decimal()).abs();
                turnover_notional += notional;
                match f.liquidity_side {
                    LiquiditySide::Maker => {
                        maker_fills += 1;
                        maker_notional += notional;
                    }
                    LiquiditySide::Taker => {
                        taker_fills += 1;
                    }
                    LiquiditySide::NoLiquiditySide => {}
                }
                fills.push(fill_to_report(f));
            }
        }
    }
    orders.sort_by_key(|o| (o.ts_accepted, o.client_order_id));
    fills.sort_by_key(|f| (f.ts_event, f.trade_id));

    let closed = cache.positions_closed(None, None, None, None, None);
    let avg_hold_ms = if closed.is_empty() {
        0
    } else {
        (closed
            .iter()
            .map(|p| u128::from(p.duration_ns.as_u64() / 1_000_000))
            .sum::<u128>()
            / closed.len() as u128) as u64
    };
    let (order_count, fill_count) = (orders.len() as u64, fills.len() as u64);
    let maker_volume_ratio = if turnover_notional > Decimal::ZERO {
        (maker_notional / turnover_notional).round_dp(6).normalize()
    } else {
        Decimal::ZERO
    };
    let order_to_trade_ratio = if fill_count > 0 {
        (Decimal::from(order_count) / Decimal::from(fill_count))
            .round_dp(4)
            .normalize()
    } else {
        Decimal::ZERO
    };

    let positions = cache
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
        .and_then(|m| m.get(&Currency::USDC()).copied())
        .map_or(Decimal::ZERO, |m| m.as_decimal());
    let unrealized_pnl = portfolio
        .unrealized_pnls(&venue, None, None)
        .and_then(|m| m.get(&Currency::USDC()).copied())
        .map_or(Decimal::ZERO, |m| m.as_decimal());
    let final_equity = final_balance
        .and_then(|b| Money::from_decimal(b.as_decimal() + unrealized_pnl, Currency::USDC()).ok());
    let pending_unsubmitted_commands = telemetries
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
        fill_count,
        max_drawdown: max_drawdown.normalize(),
        pending_unsubmitted_commands,
        maker_fills,
        taker_fills,
        maker_volume_ratio,
        gross_pnl: (realized_pnl + total_fees).normalize(),
        total_funding: Decimal::ZERO,
        turnover_notional: turnover_notional.normalize(),
        avg_hold_ms,
        order_count,
        cancel_count,
        order_to_trade_ratio,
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

/// Answers a live Replay CLI query directly from Nautilus `Cache` on the engine thread.
fn query_engine_cache(
    engine: &BacktestEngine,
    venue: Venue,
    default_instrument: &InstrumentAny,
    target: &QueryTarget,
    filter_id: Option<InstrumentId>,
) -> Result<CommandResult, CommandError> {
    let kernel = engine.kernel();
    let cache = kernel.cache.borrow();
    let ts_now = kernel.clock.borrow().timestamp_ns();
    let target_id = filter_id.unwrap_or_else(|| default_instrument.id());
    let default_account_id = cache
        .account_for_venue(&venue)
        .map(|a| a.id())
        .unwrap_or_else(|| AccountId::from(format!("{venue}-001").as_str()));
    let mut result = CommandResult {
        command: Command::Query {
            target: target.clone(),
        },
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };
    let no_quote = || {
        CommandError::new(
            "market_data_unavailable",
            "No historical quote has been processed yet",
        )
    };

    match target {
        QueryTarget::Quote { .. } => {
            result.quote = Some(cache.quote(&target_id).copied().ok_or_else(no_quote)?);
        }
        QueryTarget::Book { depth, .. } => {
            let max_depth = (*depth).clamp(1, 50);
            if let Some(book) = cache.order_book(&target_id) {
                let prec = cache.instrument(&target_id).map_or(
                    default_instrument.size_precision(),
                    Instrument::size_precision,
                );
                let to_lvl = |price, sz| BookLevel {
                    price,
                    size: Quantity::from_decimal_dp(sz, prec)
                        .unwrap_or_else(|_| Quantity::zero(prec)),
                };
                let bids: Vec<_> = book
                    .bids(Some(max_depth))
                    .map(|l| to_lvl(l.price.value, l.size_decimal()))
                    .collect();
                let asks: Vec<_> = book
                    .asks(Some(max_depth))
                    .map(|l| to_lvl(l.price.value, l.size_decimal()))
                    .collect();
                if !bids.is_empty() || !asks.is_empty() {
                    result.exchange = Some(ExchangeResult::Book(BookSnapshotResult {
                        instrument: target_id,
                        bids,
                        asks,
                        ts_event: book.ts_last.as_u64(),
                    }));
                    return Ok(result);
                }
            }
            let q = cache.quote(&target_id).copied().ok_or_else(no_quote)?;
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
            let acc = cache.account_for_venue(&venue);
            let acc = acc.as_deref().ok_or_else(|| {
                CommandError::new(
                    "account_not_configured",
                    "Start a replay job to initialize the simulated account",
                )
            })?;
            result.exchange = Some(ExchangeResult::Account(account_state_at(acc, ts_now)));
        }
        QueryTarget::Positions { .. } => {
            let positions = cache
                .positions_open(None, filter_id.as_ref(), None, None, None)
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
            result.exchange = Some(ExchangeResult::Positions(positions));
        }
        QueryTarget::Orders { .. } => {
            let mut open: Vec<_> = cache
                .orders_open(None, filter_id.as_ref(), None, None, None)
                .into_iter()
                .filter_map(|o| order_to_status_report(&o, default_account_id))
                .collect();
            open.sort_by_key(|o| (o.ts_accepted, o.client_order_id));
            result.exchange = Some(ExchangeResult::Orders(open));
        }
        QueryTarget::Order { order_id } => {
            let found = cache
                .order(&ClientOrderId::from(order_id.as_str()))
                .or_else(|| {
                    let vid = VenueOrderId::new_checked(order_id.as_str()).ok()?;
                    cache.order(cache.client_order_id(&vid)?)
                })
                .filter(|o| filter_id.is_none_or(|id| o.instrument_id() == id))
                .and_then(|o| order_to_status_report(&o, default_account_id));
            result.exchange = Some(ExchangeResult::OrderStatus(found));
        }
        QueryTarget::Fills { .. } => {
            let mut fills = Vec::new();
            for order in cache.orders(None, filter_id.as_ref(), None, None, None) {
                for ev in order.events() {
                    if let OrderEventAny::Filled(f) = ev {
                        fills.push(fill_to_report(f));
                    }
                }
            }
            fills.sort_by_key(|f| (f.ts_event, f.trade_id));
            fills.reverse();
            result.exchange = Some(ExchangeResult::Fills(fills));
        }
        _ => {
            return Err(CommandError::new(
                "unsupported_query",
                "Unsupported live replay cache query",
            ));
        }
    }
    Ok(result)
}

pub fn validate_historical_instrument(
    instrument: &InstrumentAny,
    query: &str,
) -> Result<(), CommandError> {
    let trimmed = query.trim();
    let id = instrument.id();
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
    let ok = engine
        .kernel()
        .clock
        .borrow_mut()
        .set_time_alert_ns(
            "velo-algo-replay-settle",
            ts_now,
            Some(nautilus_common::timer::TimeEventCallback::from(|_| {})),
            Some(true),
        )
        .is_ok();
    if ok {
        let _ = engine.run(Some(ts_now), Some(ts_now), None, true);
    }
}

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

#[expect(clippy::too_many_arguments)]
fn execute_backtest_manual_command(
    engine: &mut BacktestEngine,
    venue: Venue,
    instruments: &[InstrumentAny],
    selected: Option<&InstrumentAny>,
    default_instrument: &InstrumentAny,
    risk_gate: &RiskAdmissionGate,
    decision: UnixNanos,
    command: &Command,
    instrument_query: Option<&str>,
) -> Result<CommandResult, CommandError> {
    let instrument = selected.unwrap_or(default_instrument);
    if let Some(query) = command.explicit_symbol().or(instrument_query) {
        validate_historical_instrument(instrument, query)?;
    }
    let mut result = CommandResult {
        command: command.clone(),
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };
    let get_desk = || {
        try_get_actor_unchecked::<VeloManualDesk>(&Ustr::from(MANUAL_DESK_STRATEGY_ID)).ok_or_else(
            || {
                CommandError::new(
                    "internal",
                    "VeloManualDesk is not registered in BacktestEngine",
                )
            },
        )
    };
    let find_order = |engine: &BacktestEngine, order_id: &str| {
        let cache = engine.kernel().cache.borrow();
        cache
            .order(&ClientOrderId::from(order_id))
            .or_else(|| {
                let vid = VenueOrderId::new_checked(order_id).ok()?;
                cache.order(cache.client_order_id(&vid)?)
            })
            .map(|o| (*o).clone())
    };
    let account = AccountId::from(format!("{venue}-001").as_str());

    match command {
        Command::Halt => {
            result.exchange = Some(ExchangeResult::RiskStatus(
                risk_gate.set_paused(true, Some(&engine.kernel().risk_engine))?,
            ));
            return Ok(result);
        }
        Command::Resume => {
            result.exchange = Some(ExchangeResult::RiskStatus(
                risk_gate.set_paused(false, Some(&engine.kernel().risk_engine))?,
            ));
            return Ok(result);
        }
        Command::Amend {
            order_id,
            price,
            amount,
            ..
        } => {
            if price.is_none() && amount.is_none() {
                return Err(CommandError::new(
                    "invalid_input",
                    "Amend requires --price and/or --amount",
                ));
            }
            let order = find_order(engine, order_id).ok_or_else(|| {
                CommandError::new("order_not_found", format!("Order {order_id} not found"))
            })?;
            if selected.is_some() && order.instrument_id() != instrument.id() {
                return Err(CommandError::new(
                    "instrument_mismatch",
                    "Different order instrument",
                ));
            }
            if order.is_closed() {
                return Err(CommandError::new(
                    "amend_failed",
                    format!("Order {order_id} is already {}", order.status()),
                ));
            }
            let ord_inst = instruments
                .iter()
                .find(|i| i.id() == order.instrument_id())
                .unwrap_or(instrument);
            let new_price = price
                .map(|p| {
                    Price::from_decimal_dp(p, ord_inst.price_precision())
                        .map_err(|e| CommandError::new("invalid_price", e.to_string()))
                })
                .transpose()?;
            let ref_px = new_price
                .or_else(|| order.price())
                .or_else(|| order.trigger_price())
                .map(|p| p.as_decimal());
            let new_rem = amount
                .map(|a| match a {
                    velo_command::command::Amount::Base(v) => Ok(v),
                    velo_command::command::Amount::QuoteUsd(usd) => ref_px
                        .filter(|p| *p > Decimal::ZERO)
                        .map(|px| usd / px)
                        .ok_or_else(|| {
                            CommandError::new(
                                "invalid_amount",
                                "Cannot convert USD amount without a positive order price",
                            )
                        }),
                    velo_command::command::Amount::Percent(_) => Err(CommandError::new(
                        "invalid_amount",
                        "Percentage amounts are not supported for amend; specify base or USD",
                    )),
                })
                .transpose()?;
            let remaining = new_rem
                .map(|v| {
                    Quantity::from_decimal_dp(v, ord_inst.size_precision())
                        .map_err(|e| CommandError::new("invalid_amount", e.to_string()))
                })
                .transpose()?;
            let plan = OrderPlanner::resolve_amendment(&order, new_price, remaining)?;
            let quote = engine
                .kernel()
                .cache
                .borrow()
                .quote(&ord_inst.id())
                .copied();
            let book = Some(OrderBookFreshness::healthy(quote, decision.as_u64()));
            risk_gate.admit_amend(
                &order.client_order_id(),
                plan.price,
                Some(plan.remaining.as_decimal()),
                book.as_ref(),
            )?;
            drop(
                get_desk()
                    .and_then(|mut desk| {
                        desk.modify_manual_order(&order, Some(plan.total), plan.price, None, None)
                            .map_err(|e| CommandError::new("amend_failed", e.to_string()))
                    })
                    .inspect_err(|_| risk_gate.withdraw_amend(&order.client_order_id()))?,
            );
            result.exchange = Some(ExchangeResult::Amend(AmendResult {
                order_id: order_id.clone(),
                cloid: order.client_order_id().to_string(),
                limit_price: new_price
                    .or_else(|| order.price())
                    .unwrap_or_else(|| Price::zero(ord_inst.price_precision())),
                quantity: remaining.map(|_| plan.total),
            }));
            return Ok(result);
        }
        Command::Cancel { order_id, .. } => {
            risk_gate.admit_cancel(1)?;
            let order = find_order(engine, order_id);
            let mut desk = get_desk()?;
            if let Some(order) = order {
                if selected.is_some() && order.instrument_id() != instrument.id() {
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
                .withdraw_replay_manual_orders(instrument.id(), |id| {
                    id == ClientOrderId::from(order_id.as_str())
                })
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
        Command::CancelAll { .. } | Command::Nuke { .. } => {
            let emergency = matches!(command, Command::Nuke { .. });
            if emergency && !risk_gate.is_paused() {
                return Err(CommandError::new(
                    "nuke_not_latched",
                    "Halt before emergency cancellation",
                ));
            }
            if emergency {
                risk_gate.sync_to_risk_engine(&engine.kernel().risk_engine);
            }
            let scope_ids: Vec<InstrumentId> = match selected {
                Some(inst) => vec![inst.id()],
                None => instruments.iter().map(Instrument::id).collect(),
            };
            let mut open_by_inst: Vec<(InstrumentId, Vec<String>)> = Vec::new();
            let mut total_open = 0usize;
            {
                let cache = engine.kernel().cache.borrow();
                for &id in &scope_ids {
                    let ids: Vec<String> = cache
                        .orders_open(None, Some(&id), None, None, None)
                        .into_iter()
                        .map(|o| o.client_order_id().to_string())
                        .collect();
                    total_open += ids.len();
                    if !ids.is_empty() {
                        open_by_inst.push((id, ids));
                    }
                }
            }
            if total_open > 0 && !emergency {
                risk_gate.admit_cancel(total_open)?;
            }
            let mut batch =
                queued_replay_cancels(open_by_inst.iter().flat_map(|(_, ids)| ids.iter().cloned()));
            let mut desk = get_desk()?;
            let mut withdrawn_all = Vec::new();
            for &id in &scope_ids {
                withdrawn_all.extend(desk.withdraw_replay_manual_orders(id, |_| true));
            }
            for (id, _) in &open_by_inst {
                desk.cancel_all_manual_orders(*id, None)
                    .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?;
            }
            batch.canceled = withdrawn_all.len();
            batch
                .items
                .extend(withdrawn_all.into_iter().map(|cid| CancelBatchItem {
                    order_id: cid.to_string(),
                    status: CancelBatchStatus::Canceled,
                    message: None,
                }));
            result.exchange = Some(ExchangeResult::CancelBatch(batch));
            return Ok(result);
        }
        Command::Close {
            all: true, ttl_ms, ..
        } => {
            let targets: Vec<(InstrumentAny, OrderSide, Decimal)> = {
                let cache = engine.kernel().cache.borrow();
                let filter_id = selected.map(Instrument::id);
                cache
                    .positions_open(None, filter_id.as_ref(), None, None, None)
                    .into_iter()
                    .filter(|p| !p.quantity.is_zero())
                    .filter_map(|p| {
                        let inst = instruments
                            .iter()
                            .find(|i| i.id() == p.instrument_id)?
                            .clone();
                        let side = match p.side {
                            PositionSide::Short => OrderSide::Sell,
                            _ => OrderSide::Buy,
                        };
                        Some((inst, side, p.quantity.as_decimal().abs()))
                    })
                    .collect()
            };
            let mut items = Vec::with_capacity(targets.len());
            for (inst, pos_side, qty) in targets {
                let inst_id = inst.id();
                let quote = engine.kernel().cache.borrow().quote(&inst_id).copied();
                let close_cmd = Command::Close {
                    amount: None,
                    symbol: Some(inst_id.to_string()),
                    all: false,
                    ttl_ms: *ttl_ms,
                };
                let outcome = match OrderPlanner::plan_command(
                    &close_cmd,
                    &PlanContext {
                        trader_id: engine.trader_id(),
                        strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                        instrument: &inst,
                        quote,
                        mark_price: None,
                        available_quote_balance: None,
                        open_position_qty: Some((pos_side, qty)),
                        ts_init: decision,
                    },
                ) {
                    Ok(PlannedSubmission::Single {
                        order,
                        params,
                        risk,
                    }) => match risk_gate.admit(&risk) {
                        Ok(()) => {
                            let report = order_to_status_report(&order, account);
                            match get_desk().and_then(|mut d| {
                                d.submit_manual_order(order, None, None, params)
                                    .map_err(|e| {
                                        CommandError::new("order_submit_failed", e.to_string())
                                    })
                            }) {
                                Ok(_rx) => report.map_or_else(
                                    || {
                                        CloseBatchOutcome::Unknown(CommandError::new(
                                            "order_outcome_unknown",
                                            "Missing close report",
                                        ))
                                    },
                                    CloseBatchOutcome::Submitted,
                                ),
                                Err(err) => {
                                    for r in &risk {
                                        risk_gate.release(&r.client_order_id);
                                    }
                                    CloseBatchOutcome::Failed(err)
                                }
                            }
                        }
                        Err(err) => CloseBatchOutcome::Failed(err),
                    },
                    Ok(PlannedSubmission::List { .. }) => CloseBatchOutcome::Failed(
                        CommandError::new("close_failed", "Unexpected list plan for close"),
                    ),
                    Err(err) => CloseBatchOutcome::Failed(err),
                };
                items.push(CloseBatchItem {
                    instrument: inst_id,
                    outcome,
                });
            }
            result.exchange = Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                items,
            )));
            return Ok(result);
        }
        _ => {}
    }

    let (quote, avail_balance, open_pos) = {
        let cache = engine.kernel().cache.borrow();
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
                (
                    match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    },
                    p.quantity.as_decimal().abs(),
                )
            });
        (quote, avail, pos)
    };
    let planned = OrderPlanner::plan_command(
        command,
        &PlanContext {
            trader_id: engine.trader_id(),
            strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
            instrument,
            quote,
            mark_price: None,
            available_quote_balance: avail_balance,
            open_position_qty: open_pos,
            ts_init: decision,
        },
    )?;
    let book = Some(OrderBookFreshness::healthy(quote, decision.as_u64()));
    match planned {
        PlannedSubmission::Single {
            order,
            params,
            risk,
        } => {
            let checks = extract_opening_price_checks(
                std::slice::from_ref(&order),
                params.as_ref(),
                instrument,
                quote,
            );
            risk_gate.admit_with_price_guard(&risk, &checks, book.as_ref(), 1)?;
            let report = order_to_status_report(&order, account);
            drop(
                get_desk()?
                    .submit_manual_order(order, None, None, params)
                    .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?,
            );
            result.exchange = report.map(ExchangeResult::Order);
        }
        PlannedSubmission::List {
            orders,
            params,
            risk,
        } => {
            let checks = extract_opening_price_checks(&orders, params.as_ref(), instrument, quote);
            risk_gate.admit_with_price_guard(&risk, &checks, book.as_ref(), orders.len())?;
            let reports = orders
                .iter()
                .filter_map(|o| order_to_status_report(o, account))
                .collect();
            let _ = get_desk()?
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
            risk_gate: RiskAdmissionGate::in_memory(),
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
            prob_fill_on_limit: 1.0,
            prob_slippage: 0.0,
            random_seed: None,
            latency_insert_ms: 0,
            latency_update_ms: 0,
            latency_cancel_ms: 0,
            trade_execution: false,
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
