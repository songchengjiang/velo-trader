// SPDX-License-Identifier: LGPL-3.0-or-later
//! Batch-only Nautilus backtest host with cooperative cancellation at batch boundaries.

use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use nautilus_backtest::{
    config::BacktestEngineConfig,
    engine::BacktestEngine,
    modules::{
        AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleHandle,
        SimulationModuleResult,
    },
};
use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    cache::Cache,
    msgbus::{self, TypedHandler},
};
use nautilus_core::{UUID4, UnixNanos};
#[cfg(test)]
use nautilus_model::enums::{AccountType, BookType, OmsType};
use nautilus_model::{
    accounts::Account,
    data::{Bar, Data, HasTsInit, QuoteTick},
    enums::{LiquiditySide, OrderSide, OrderStatus},
    events::{AccountState, OrderEventAny, OrderFilled},
    identifiers::{AccountId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Currency, Money},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use tokio::sync::watch;
use velo_command::protocol::{BacktestState, BacktestSummary, CommandError};

use crate::analytics::{self, ArrivalRef, Arrivals, Curve, Cycle, Drawdown, Point};
mod arrival;
pub use arrival::build_backtest_venue_config;
use velo_venues_core::funding::{self, FundingClock};

use super::driver::{
    BacktestStepHandler, BacktestStepHandlerFactory, DispatchDelays, ReplayDriver,
};
use velo_engine_core::{
    bridge::{BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge},
    projections::order_to_status_report_at,
    risk_guard::VeloRiskGuard,
};

pub use velo_venues_core::SimulatedVenueConfig as SimulatedVenueSpec;

pub(crate) mod frames;
mod market;
use crate::replay::{BacktestDataSource, ExecutionFeed, HistoricalInputs, MarketStreams};
use market::configure_execution;

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct BacktestRunStatus {
    pub state: BacktestState,
    pub job_id: Option<u64>,
    pub frames: u64,
    pub time_ms: Option<u64>,
    pub error: Option<String>,
    pub configured_initial_balance: Option<Money>,
    pub job_initial_balance: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<BacktestSummary>,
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
    pub chunk_frames: usize,
    pub risk_gate: VeloRiskGuard,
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
    downside_sum_sq: f64,
    non_positive_sample: bool,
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
            downside_sum_sq: 0.0,
            non_positive_sample: init <= 0.0,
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
        self.non_positive_sample |= equity <= Decimal::ZERO;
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
        self.downside_sum_sq += ret.min(0.0).powi(2);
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
    /// Native bar subscriptions, including periods inferred from indicators and roles.
    pub bar_subscriptions: BTreeMap<InstrumentId, Vec<String>>,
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
    pub analytics: serde_json::Value,
    pub equity_curve: Vec<Point>,
    pub closed_positions: Vec<Cycle>,
}

const NO_TIME_MS: u64 = u64::MAX;

struct BacktestAtomicProgress {
    replay: std::sync::OnceLock<std::time::Duration>,
    frames: AtomicU64,
    time_ms: AtomicU64,
}

impl BacktestAtomicProgress {
    fn new() -> Self {
        Self {
            replay: Default::default(),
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

/// Called at complete batch boundaries with the number of new order events
/// and the cumulative number of ledger entries. May reject additional work.
pub type HistoryMeter = Box<dyn FnMut(usize, usize) -> anyhow::Result<()> + Send>;

/// Handle to a running or completed `BacktestEngine` job on its dedicated OS thread.
pub struct BacktestHostHandle {
    pub job_id: u64,
    status_rx: watch::Receiver<BacktestRunStatus>,
    progress: Arc<BacktestAtomicProgress>,
    snapshot: Arc<Mutex<BacktestSnapshot>>,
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
        Self::spawn_metered(venue_cfg, source, cfg, stop_flag, return_bucket_ms, None)
    }

    pub fn spawn_metered<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
        stop_flag: Arc<AtomicBool>,
        return_bucket_ms: Option<u64>,
        meter: Option<HistoryMeter>,
    ) -> anyhow::Result<Self> {
        Self::spawn_configured(
            venue_cfg,
            source,
            cfg,
            stop_flag,
            return_bucket_ms,
            meter,
            None,
        )
    }

    pub(crate) fn spawn_configured<S: BacktestDataSource>(
        venue_cfg: SimulatedVenueSpec,
        source: S,
        cfg: BacktestRunConfig,
        stop_flag: Arc<AtomicBool>,
        return_bucket_ms: Option<u64>,
        meter: Option<HistoryMeter>,
        analysis: Option<Analysis>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            return_bucket_ms != Some(0),
            "return_bucket_ms must be greater than zero"
        );
        for inst in source.instruments() {
            validate_spawn_config(&venue_cfg, inst, &cfg)?;
        }
        cfg.risk_gate
            .begin_simulation(cfg.initial_balance.as_decimal(), cfg.from_ms);
        let (status_tx, status_rx) = watch::channel(BacktestRunStatus {
            state: BacktestState::Running,
            job_id: Some(cfg.job_id),
            configured_initial_balance: Some(cfg.initial_balance),
            job_initial_balance: Some(cfg.initial_balance),
            ..BacktestRunStatus::default()
        });
        let progress = Arc::new(BacktestAtomicProgress::new());
        let snapshot = Arc::new(Mutex::new(BacktestSnapshot {
            instrument: Some(source.instrument().clone()),
            summary: BacktestSummary {
                initial_balance: Some(cfg.initial_balance.as_decimal()),
                currency: cfg.initial_balance.currency.to_string(),
                ..BacktestSummary::default()
            },
            ..BacktestSnapshot::default()
        }));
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
                // Private to this run. A later stream error, teardown failure
                // or observer taking public telemetry cannot replace the cause.
                let first_error = Rc::new(OnceCell::new());
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run_engine_thread(
                        venue_cfg,
                        boxed_source,
                        cfg,
                        &status_tx,
                        &first_error,
                        &prog_c,
                        &snap_c,
                        &stop_c,
                        return_bucket_ms,
                        meter,
                        analysis,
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
                        s.state = BacktestState::Failed;
                        s.error = Some(first_error.get_or_init(|| err.to_string()).clone());
                    });
                }
            })?;
        Ok(Self {
            job_id,
            status_rx,
            progress,
            snapshot,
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
    /// Move the finished ledger and fills to the exporter without duplicating them.
    #[must_use]
    pub fn finish(self) -> (BacktestRunStatus, BacktestSnapshot) {
        let (status, snapshot, _) = self.finish_timed();
        (status, snapshot)
    }

    pub(crate) fn finish_timed(
        mut self,
    ) -> (BacktestRunStatus, BacktestSnapshot, std::time::Duration) {
        let status = self.wait_blocking();
        let snapshot = std::mem::take(&mut *self.snapshot.lock().unwrap());
        (
            status,
            snapshot,
            self.progress.replay.get().copied().unwrap_or_default(),
        )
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

/// A registration belongs to exactly one strategy. Control never becomes a
/// strategy step and cannot outlive the engine's ownership of the session.
struct MountedReplay {
    id: StrategyId,
    session: std::rc::Weak<RefCell<ReplayDriver>>,
}
impl MountedReplay {
    fn session(&self) -> anyhow::Result<Rc<RefCell<ReplayDriver>>> {
        self.session
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("detached strategy {}", self.id))
    }
}

fn finish_unstarted(mounted: &[MountedReplay], risk: &VeloRiskGuard) {
    for binding in mounted {
        if let Some(session) = binding.session.upgrade() {
            session.borrow_mut().finish_unstarted(risk);
        }
    }
}

fn build_mounted_handler(
    handler: MountedHandler,
    engine: &BacktestEngine,
    stop_flag: &Arc<AtomicBool>,
    streams: Option<&Arc<MarketStreams>>,
) -> std::io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
    match handler {
        MountedHandler::Ready {
            subscriptions,
            handler,
        } => Ok((handler as Box<dyn BacktestStepHandler>, subscriptions)),
        MountedHandler::Factory(mut f) => {
            if let Some(streams) = streams {
                f.configure_market_streams(Arc::clone(streams));
            }
            f.build_on_engine_thread_with_stop_flag(
                engine.kernel().cache.clone(),
                Arc::clone(stop_flag),
            )
        }
    }
}

/// Streaming chunks only advance timers to the last observed tick. Finish the
/// exclusive window on the same virtual clock without inventing a closing tick.
fn advance_bar_clock(engine: &mut BacktestEngine, end_ms: u64) -> anyhow::Result<()> {
    let edge = UnixNanos::from(end_ms.saturating_mul(1_000_000).saturating_sub(1));
    engine.run(Some(edge), Some(edge), None, true)
}

/// Let native timers strictly preceding a funding boundary run first.
/// No market row is invented. The entire equal-time group stays together,
/// after the cash posting and all notifications visible at that instant.
fn replay_through(
    engine: &mut BacktestEngine,
    sampler: &PortfolioSampler,
    boundaries: &mut BTreeSet<u64>,
    initial_interval: &mut u64,
    data: Vec<Data>,
    through_ms: u64,
) -> anyhow::Result<()> {
    let mut data = data.into_iter();
    while let Some(&ms) = boundaries.first().filter(|&&ms| ms <= through_ms) {
        boundaries.pop_first();
        let split = data
            .as_slice()
            .partition_point(|d| d.ts_init().as_millis() < ms);
        let interval = std::mem::take(initial_interval);
        if split != 0 {
            run_chunk(engine, data.by_ref().take(split).collect(), interval)?;
        } else if ms != 0 && ms.saturating_mul(1_000_000) <= interval {
            // The first empty run also starts the trader and installs bar timers.
            // Anchor a zero UTC origin before advancing to the funding edge,
            // just as run_chunk does when the first input is a market tick.
            advance_bar_clock(engine, 0)?;
        }
        if engine.run_finished().is_some() {
            return Ok(());
        }
        advance_bar_clock(engine, ms)?;
        if engine.run_finished().is_some() {
            return Ok(());
        }
        sampler
            .funding
            .advance_backtest(ms, |ts| sampler.begin_timestamp(ts))?;
    }
    if data.len() != 0 {
        run_chunk(engine, data.collect(), std::mem::take(initial_interval))?;
    }
    Ok(())
}

fn run_chunk(
    engine: &mut BacktestEngine,
    data: Vec<Data>,
    initial_interval: u64,
) -> anyhow::Result<()> {
    // The native venue can debit FundingRate before simulation modules run.
    // Only FundingPlan carries the independent settlement oracle and receipt.
    anyhow::ensure!(
        !data.iter().any(|row| matches!(row, Data::FundingRate(_))),
        "Raw FundingRate would bypass the single funding settlement path"
    );
    // Nautilus treats a fixed timer origin of zero as "now". When a replay
    // starts inside the first UTC bucket, initialize at epoch zero explicitly,
    // otherwise every close is shifted by the first tick's offset.
    let start = data
        .first()
        .filter(|d| d.ts_init().as_u64() < initial_interval)
        .map(|_| UnixNanos::default());
    engine.add_data(data, None, false, true)?;
    engine.run(start, None, None, true)?;
    engine.clear_data();
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "move the run inputs and borrowed status channels into one engine thread"
)]
fn run_engine_thread(
    mut sim_cfg: SimulatedVenueSpec,
    source: Box<dyn BacktestDataSource>,
    cfg: BacktestRunConfig,
    status_tx: &watch::Sender<BacktestRunStatus>,
    first_error: &Rc<OnceCell<String>>,
    progress: &Arc<BacktestAtomicProgress>,
    snapshot: &Arc<Mutex<BacktestSnapshot>>,
    stop_flag: &Arc<AtomicBool>,
    return_bucket_ms: Option<u64>,
    mut meter: Option<HistoryMeter>,
    analysis: Option<Analysis>,
) -> anyhow::Result<()> {
    let streams = source.market_streams()?.map(Arc::new);
    if let Some(feeds) = streams.as_deref() {
        configure_execution(feeds, &mut sim_cfg)?;
    }
    let mut config = BacktestEngineConfig::builder()
        .data_engine(
            nautilus_data::engine::config::DataEngineConfig::builder()
                .time_bars_build_with_no_updates(false)
                .time_bars_timestamp_on_close(true)
                .build(),
        )
        .trader_id(cfg.trader_id)
        .load_state(false)
        .save_state(false)
        .bypass_logging(true)
        .build();
    // The native portfolio keeps one close per instrument in arrival order.
    // Subscribe it only to each execution interval, keeping signal bars on
    // the original data bus for indicators and strategy callbacks.
    if streams.is_some() {
        config.portfolio.get_or_insert_default().bar_updates = false;
    }
    let mut engine = BacktestEngine::new(config)?;
    if let Some(feeds) = streams.as_deref() {
        for bt in feeds.values().filter_map(HistoricalInputs::execution_bar) {
            let portfolio = Rc::downgrade(&engine.kernel().portfolio);
            let last_close = Cell::new(UnixNanos::default());
            msgbus::subscribe_bars(
                msgbus::switchboard::get_bars_topic(bt).into(),
                TypedHandler::from(move |bar: &Bar| {
                    if bar.ts_event >= last_close.get()
                        && bar.ts_event <= bar.ts_init
                        && let Some(portfolio) = portfolio.upgrade()
                    {
                        last_close.set(bar.ts_event);
                        portfolio.borrow_mut().update_bar(bar);
                    }
                }),
                Some(10), // Same priority as the native portfolio.
            );
        }
    }
    let venue = sim_cfg.venue;
    // Retain new orders up to their simulated send time: a fault or manual withdrawal
    // must still release the reservation. Nautilus cannot recall a delayed submit.
    // Amendments/cancels of resting orders use only the exchange latency model.
    let explicit = sim_cfg.latency_insert_ms != 0
        || sim_cfg.latency_update_ms != 0
        || sim_cfg.latency_cancel_ms != 0;
    let delays = if explicit {
        DispatchDelays::new(sim_cfg.latency_insert_ms, 0)
    } else {
        DispatchDelays::new(cfg.latency_ms, cfg.latency_ms)
    };
    let funding = FundingClock::backtest(
        engine.kernel().cache.clone(),
        cfg.venue,
        source.instruments().iter().map(Instrument::id).collect(),
        cfg.from_ms,
        cfg.to_ms,
        source.funding()?,
    );
    let ledger = funding.journal();
    let mut boundaries = funding.replay_boundaries();
    let bindings: BTreeMap<_, _> = cfg
        .strategies
        .iter()
        .map(|s| s.strategy_id)
        .zip(source.binding_ids())
        .collect();
    let mut sampler = PortfolioSampler::new(
        &engine,
        venue,
        cfg.initial_balance.as_decimal(),
        return_bucket_ms.or(analysis.map(|_| 3_600_000)),
        cfg.from_ms,
        funding,
        &cfg,
    );
    sampler.streams = streams.clone();
    let arrivals = Rc::new(RefCell::new(Arrivals::new()));
    if let Some(options) = analysis {
        let initial = cfg.initial_balance.as_decimal();
        let curve = options.sample_ms.map(|ms| {
            Curve::new(
                ms,
                Point {
                    ts_ms: cfg.from_ms,
                    equity: initial,
                    balance: initial,
                    ..Point::default()
                },
            )
        });
        let cache = engine.kernel().cache.clone();
        let portfolio = engine.kernel().portfolio.clone();
        sampler.analysis = Some(RefCell::new(Sampling {
            dd: Drawdown::new(initial),
            curve,
            fees: Decimal::ZERO,
            details: Box::new(move |mut p| {
                let cache = cache.borrow();
                if let Some(balance) = cache
                    .account_for_venue(&venue)
                    .and_then(|a| a.balance_total(Some(Currency::USDC())))
                {
                    p.balance = balance.as_decimal();
                    p.unrealized_pnl = p.equity - p.balance;
                    p.realized_pnl = p.balance - initial - p.cum_funding;
                }
                for pos in cache.positions_open_refs(None, None, None, None, None) {
                    p.open_positions += 1;
                    if let Some(value) = portfolio.borrow().net_exposure(
                        &pos.instrument_id,
                        None,
                        Some(&pos.account_id),
                        None,
                    ) {
                        p.gross_exposure += value.as_decimal().abs();
                    }
                }
                p
            }),
        }));
    }
    let equity = Rc::new(sampler);
    engine.add_venue(build_backtest_venue_config(
        &sim_cfg,
        engine.kernel().clock.clone(),
        vec![SimulationModuleHandle::from_rc(equity.clone())],
    )?)?;

    let instrument = source.instrument().clone();
    for inst in source.instruments() {
        engine.add_instrument(inst)?;
    }

    let window_open = UnixNanos::from(cfg.from_ms.saturating_mul(1_000_000));
    // Pre-mount all strategies BEFORE feeding any data -> ZERO missed frames (including Frame 0).
    let mut telemetries = Vec::with_capacity(cfg.strategies.len());
    let mut initial_interval = 0u64;
    let mut bar_subscriptions = BTreeMap::<InstrumentId, Vec<String>>::new();
    let mut mounted = Vec::with_capacity(cfg.strategies.len());
    let mut strategies_iter = cfg.strategies.into_iter();
    while let Some(strat) = strategies_iter.next() {
        let built = build_mounted_handler(strat.handler, &engine, stop_flag, streams.as_ref())
            .and_then(|(mut h, subs)| {
                let validated = source.validate_subscription(&subs).and_then(|()| {
                    if let Some(feeds) = &streams {
                        for id in subs.all_instruments() {
                            anyhow::ensure!(feeds.contains_key(&id), "no selected data for {id}");
                        }
                    }
                    Ok(())
                });
                if let Err(e) = validated {
                    h.on_finish_with_context(Vec::new(), Vec::new());
                    return Err(std::io::Error::other(e.to_string()));
                }
                Ok((h, subs))
            });
        let mount_res: anyhow::Result<()> = match built {
            Ok((handler, subs)) => {
                for bt in &subs.bar_types {
                    let list = bar_subscriptions.entry(bt.instrument_id()).or_default();
                    let name = bt.to_string();
                    if !list.contains(&name) {
                        list.push(name);
                    }
                    if bt.is_internally_aggregated() {
                        initial_interval = initial_interval
                            .max(nautilus_model::data::bar::get_bar_interval_ns(bt).as_u64());
                    }
                }
                let (binding, session) = ReplayDriver::new(handler, delays)
                    .with_streams(streams.clone())
                    .bind();
                let bridge = VeloStrategyBridge::new(
                    strat.strategy_id,
                    match &streams {
                        Some(feeds) => market::historical_subscriptions(subs, feeds),
                        None => subs.with_l2_frames(),
                    },
                    binding,
                    cfg.risk_gate.clone(),
                    strat.telemetry.clone(),
                );
                // Native registration consumes the actor even on rejection.
                // Keep this session alive until we know whether it was mounted.
                let attaching = session.upgrade().expect("new replay binding");
                attaching.borrow_mut().paired_mark = equity.funding.paired_mark();
                attaching.borrow_mut().first_error = first_error.clone();
                if analysis.is_some() {
                    attaching.borrow_mut().arrivals = Some(arrivals.clone());
                }
                match engine.add_strategy(bridge) {
                    Ok(()) => {
                        telemetries.push(strat.telemetry);
                        mounted.push(MountedReplay {
                            id: strat.strategy_id,
                            session,
                        });
                        Ok(())
                    }
                    Err(err) => {
                        attaching.borrow_mut().finish_unstarted(&cfg.risk_gate);
                        Err(err)
                    }
                }
            }
            Err(err) => Err(err.into()),
        };
        if let Err(err) = mount_res {
            finish_unstarted(&mounted, &cfg.risk_gate);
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

    let chunk_size = cfg.chunk_frames.max(1);
    let new_orders = Rc::new(Cell::new(0usize));
    let record = source.record_ledger();
    if record || meter.is_some() || analysis.is_some() {
        let cache = engine.kernel().cache.clone();
        let refs = arrivals.clone();
        let sampling = equity.clone();
        let count = new_orders.clone();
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
                count.set(count.get().saturating_add(1));
                if let Some(state) = &sampling.analysis {
                    match e {
                        OrderEventAny::Submitted(_)
                            if !refs.borrow().contains_key(&e.client_order_id()) =>
                        {
                            let cache = cache.borrow();
                            let id = e.instrument_id();
                            let feed = sampling
                                .streams
                                .as_ref()
                                .and_then(|s| s.get(&id))
                                .and_then(HistoricalInputs::execution);
                            if let Some(order) = cache.order(&e.client_order_id())
                                && let Some(reference) = ArrivalRef::capture(
                                    &cache,
                                    id,
                                    order.order_side(),
                                    e.ts_event().as_millis(),
                                    feed,
                                )
                            {
                                refs.borrow_mut().insert(e.client_order_id(), reference);
                            }
                        }
                        OrderEventAny::Filled(f) => {
                            state.borrow_mut().fees +=
                                f.commission.map_or(Decimal::ZERO, |m| m.as_decimal())
                        }
                        _ => {}
                    }
                }
                if !record {
                    return;
                }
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
    let aggregate_bars = initial_interval > 0;
    let mut batcher =
        match source.open_stream(&cfg.parquet_path, cfg.from_ms, cfg.to_ms, chunk_size) {
            Ok(stream) => stream,
            Err(err) => {
                finish_unstarted(&mounted, &cfg.risk_gate);
                engine.dispose();
                return Err(err);
            }
        };

    let (mut total_frames, mut first_time_ms, mut last_time_ms) = (0u64, None, None);
    let (mut was_stopped, mut ran_any_chunk) = (false, false);
    let mut run_error: Option<anyhow::Error> = None;
    let mut check_history = || match &mut meter {
        Some(check) => check(new_orders.take(), ledger.borrow().events.len()),
        None => Ok(()),
    };

    let replay_start = std::time::Instant::now();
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
            for binding in &mounted {
                binding.session()?.borrow_mut().begin_warmup();
            }
            run_chunk(
                &mut engine,
                batch.data,
                std::mem::take(&mut initial_interval),
            )?;
            ran_any_chunk = true;
            check_history()?;
            was_stopped = stop_flag.load(Ordering::Acquire);
            if was_stopped || engine.run_finished().is_some() {
                break;
            }
        }
        if aggregate_bars && ran_any_chunk && !was_stopped && engine.run_finished().is_none() {
            advance_bar_clock(&mut engine, cfg.from_ms)?;
        }
        Ok(())
    })();
    if let Err(err) = warmup {
        run_error = Some(err);
    }

    if run_error.is_none() && !was_stopped && engine.run_finished().is_none() {
        loop {
            if stop_flag.load(Ordering::Acquire) {
                was_stopped = true;
                break;
            }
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
            if total_frames == 0
                && let Err(err) = open_trading_window(&mounted, window_open)
            {
                run_error = Some(err);
                break;
            }
            if let Err(err) = stage_quote_frames(&mounted, &batch.quote_frames, &batch.data) {
                run_error = Some(err);
                break;
            }
            if let Err(err) = replay_through(
                &mut engine,
                &equity,
                &mut boundaries,
                &mut initial_interval,
                batch.data,
                batch.last_time_ms,
            ) {
                run_error = Some(err);
                break;
            }
            if let Err(err) = mounted
                .iter()
                .try_for_each(|binding| binding.session()?.borrow().check_receipts())
            {
                run_error = Some(err);
                break;
            }
            ran_any_chunk = true;
            if let Err(err) = check_history() {
                run_error = Some(err);
                break;
            }
            first_time_ms.get_or_insert(batch.first_time_ms);
            last_time_ms = Some(batch.last_time_ms);
            total_frames += batch.frames;
            progress.set(total_frames, last_time_ms);
            if engine.run_finished().is_some() {
                break;
            }
        }
    }

    was_stopped |= stop_flag.load(Ordering::Acquire);
    if (ran_any_chunk || !boundaries.is_empty())
        && !was_stopped
        && engine.run_finished().is_none()
        && run_error.is_none()
    {
        // Even an entirely tick-free slice may own a delayed notification.
        // A bucket seeded during pre-roll can also close in an idle window.
        let finish = (|| -> anyhow::Result<()> {
            if total_frames == 0 {
                open_trading_window(&mounted, window_open)?;
            }
            ran_any_chunk = true;
            replay_through(
                &mut engine,
                &equity,
                &mut boundaries,
                &mut initial_interval,
                Vec::new(),
                cfg.to_ms.saturating_sub(1),
            )?;
            if aggregate_bars
                && !stop_flag.load(Ordering::Acquire)
                && engine.run_finished().is_none()
            {
                advance_bar_clock(&mut engine, cfg.to_ms)?;
            }
            check_history()
        })();
        if let Err(err) = finish {
            run_error = Some(err);
        }
    }
    was_stopped |= stop_flag.load(Ordering::Acquire);
    if ran_any_chunk
        && !was_stopped
        && engine.run_finished().is_none()
        && run_error.is_none()
        && let Err(err) = equity
            .funding
            .advance_backtest(cfg.to_ms.saturating_sub(1), |ts| equity.begin_timestamp(ts))
    {
        run_error = Some(err);
    }
    was_stopped |= stop_flag.load(Ordering::Acquire);
    let _ = progress.replay.set(replay_start.elapsed());
    // Record an earlier replay error before shutdown can re-enter a driver.
    if let Some(err) = &run_error {
        first_error.get_or_init(|| err.to_string());
    }
    // Streaming run() can already have called end() on native shutdown.
    let ended_in_run = engine.run_finished().is_some();
    if ended_in_run {
        if !was_stopped && run_error.is_none() {
            run_error = Some(anyhow::anyhow!("Engine ended before replay completed"));
        }
    } else if !ran_any_chunk && engine.run_started().is_none() {
        finish_unstarted(&mounted, &cfg.risk_gate);
    } else if was_stopped || run_error.is_some() {
        // 0.69 end() settles venues and advances to the last inflight
        // amendment/cancel. Stop just the trader: on_stop withdraws unsent
        // reservations before the partial snapshot, without advancing time.
        engine.kernel_mut().stop_trader();
    } else if let Err(err) = engine.end() {
        run_error = Some(err);
    }

    // end() may itself generate terminal events. If the job exhausted its
    // quota, dispose without allocating a second set of order/fill reports.
    if let Err(err) = check_history() {
        engine.dispose();
        return Err(err);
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
        analysis.is_some(),
    );
    if let (Some(ts), Some(closing)) = (equity.pending_ts.take(), final_snap.summary.final_equity) {
        equity.record(ts, closing);
        final_snap.summary.max_drawdown = equity.max_drawdown.get().normalize();
    }
    final_snap.bar_subscriptions = bar_subscriptions;
    let mut returns = equity.returns.take();
    final_snap.return_stats = returns.as_mut().map(|t| t.finalize(None));
    let funding_total = equity.funding.total.get().normalize();
    final_snap.summary.funding_cashflow = funding_total;
    final_snap.summary.total_funding = funding_total;
    final_snap.summary.funding_disabled = equity.funding.disabled;
    final_snap.ledger = std::mem::take(&mut ledger.borrow_mut().events);
    final_snap.attribution = std::mem::take(&mut ledger.borrow_mut().attribution);
    if let (Some(state), Some(t), Some(stats)) =
        (&equity.analysis, returns, &final_snap.return_stats)
    {
        let mut sampling = state.borrow_mut();
        let s = &final_snap.summary;
        let end = s.end_time_ms.unwrap_or_default();
        sampling.dd.finish(s.start_time_ms.unwrap_or(end), end);
        let cycles = &final_snap.closed_positions;
        final_snap.analytics = serde_json::json!({
            "schema_version": 1,
            "trading": analytics::trading(cycles,final_snap.positions.len(),s.unrealized_pnl),
            "performance": analytics::performance(s,stats,t.downside_sum_sq,t.non_positive_sample,sampling.dd.max_drawdown_pct),
            "drawdown": sampling.dd,
            "costs": analytics::costs(s,&final_snap.fills,&arrivals.borrow(),&final_snap.ledger,cycles)
        });
        if let Some(curve) = sampling.curve.take() {
            final_snap.equity_curve = curve.finish()
        }
    }
    engine.dispose();
    // If cancellation raced a normal end(), its settlement cannot be
    // represented as a pre-cancel partial. Discard that snapshot entirely.
    let summary = if (ended_in_run || !was_stopped) && stop_flag.load(Ordering::Acquire) {
        was_stopped = true;
        None
    } else {
        let summary = final_snap.summary.clone();
        *snapshot.lock().unwrap() = final_snap;
        Some(summary)
    };

    // Overflow stops its own driver immediately. Let healthy bindings finish
    // and preserve the partial snapshot, but never score a truncated replay.
    if let Some(error) = first_error.get() {
        run_error = Some(anyhow::Error::msg(error.clone()));
    }
    let final_state = if run_error.is_some() {
        BacktestState::Failed
    } else if was_stopped {
        BacktestState::Stopped
    } else {
        BacktestState::Completed
    };
    let error_text = run_error.as_ref().map(ToString::to_string);
    status_tx.send_modify(|s| {
        s.state = final_state;
        s.frames = total_frames;
        s.time_ms = last_time_ms;
        s.summary = summary;
        if let Some(err) = error_text {
            s.error = Some(err);
        }
    });
    match run_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn open_trading_window(mounted: &[MountedReplay], start: UnixNanos) -> anyhow::Result<()> {
    for binding in mounted {
        let mut actor = try_get_actor_unchecked::<VeloStrategyBridge>(&binding.id.inner())
            .ok_or_else(|| anyhow::anyhow!("missing strategy {} at window open", binding.id))?;
        let ctx = actor.driver_context();
        binding
            .session()?
            .borrow_mut()
            .open_trading_window(&ctx, start)?;
    }
    Ok(())
}

fn stage_quote_frames(
    mounted: &[MountedReplay],
    frames: &[(InstrumentId, u64)],
    data: &[Data],
) -> anyhow::Result<()> {
    let mut pairs = Vec::with_capacity(frames.len());
    if !frames.is_empty() {
        for (index, event) in data.iter().enumerate() {
            let Data::BookDeltas(book) = event else {
                continue;
            };
            let id = book.instrument_id;
            anyhow::ensure!(
                frames.get(pairs.len()) == Some(&(id, book.sequence))
                    && matches!(data.get(index + 1), Some(Data::Quote(q)) if q.instrument_id == id && q.ts_init == book.ts_init && q.ts_event == book.ts_event),
                "Missing or mismatched BBO for {id} sequence {}",
                book.sequence
            );
            pairs.push((id, book.sequence, book.ts_init.as_u64()));
        }
        anyhow::ensure!(pairs.len() == frames.len(), "Incomplete replay frame keys");
    }
    let pairs = Rc::new(pairs);
    for binding in mounted {
        let mut actor = try_get_actor_unchecked::<VeloStrategyBridge>(&binding.id.inner())
            .ok_or_else(|| anyhow::anyhow!("missing strategy {} at chunk boundary", binding.id))?;
        let ctx = actor.driver_context();
        let session = binding.session()?;
        let mut driver = session.borrow_mut();
        driver.frames.stage(ctx.plan, frames);
        driver.stage_receipts(&ctx, pairs.clone())?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct Analysis {
    pub sample_ms: Option<u64>,
}
struct Sampling {
    dd: Drawdown,
    curve: Option<Curve>,
    fees: Decimal,
    details: Box<dyn Fn(Point) -> Point>,
}
struct PortfolioSampler {
    analysis: Option<RefCell<Sampling>>,
    streams: Option<Arc<MarketStreams>>,
    funding: FundingClock,
    from_ms: u64,
    pending_ts: Cell<Option<UnixNanos>>,
    current_equity: Box<dyn Fn() -> Option<Decimal>>,
    peak_equity: Cell<Decimal>,
    max_drawdown: Cell<Decimal>,
    returns: RefCell<Option<ReturnBucketAccumulator>>,
    risk_gate: VeloRiskGuard,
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
        let mark_exposure = cfg.risk_gate.has_exposure_limits();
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
            analysis: None,
            streams: None,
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
        if let Some(state) = &self.analysis {
            let Sampling {
                dd,
                curve,
                fees,
                details,
            } = &mut *state.borrow_mut();
            let ts_ms = ts.as_millis();
            let (drawdown_abs, drawdown_pct) = dd.record(ts_ms, equity);
            if let Some(curve) = curve {
                curve.record(details(Point {
                    ts_ms,
                    equity,
                    cum_fees: *fees,
                    cum_funding: self.funding.total.get(),
                    drawdown_abs,
                    drawdown_pct,
                    ..Point::default()
                }));
            }
        }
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
        self.funding
            .advance_backtest(next.as_millis(), |ts| self.begin_timestamp(ts))?;
        self.begin_timestamp(next);
        if !self.mark_exposure {
            return Ok(());
        }
        match data {
            Data::Trade(t)
                if self
                    .streams
                    .as_ref()
                    .and_then(|s| s.get(&t.instrument_id))
                    .is_some_and(|f| f.execution() == Some(ExecutionFeed::Trades)) =>
            {
                self.risk_gate.on_historical_price(
                    t.instrument_id,
                    t.price.as_decimal(),
                    next.as_u64(),
                );
            }
            Data::Bar(b)
                if self
                    .streams
                    .as_ref()
                    .and_then(|s| s.get(&b.bar_type.instrument_id()))
                    .and_then(HistoricalInputs::execution_bar)
                    == Some(b.bar_type) =>
            {
                self.risk_gate.on_historical_price(
                    b.bar_type.instrument_id(),
                    b.close.as_decimal(),
                    next.as_u64(),
                );
            }
            Data::Quote(q) => {
                self.risk_gate.on_quote(q);
            }
            Data::MarkPrice(m) => {
                self.risk_gate.on_historical_price(
                    m.instrument_id,
                    m.value.as_decimal(),
                    m.ts_event.as_u64(),
                );
            }
            _ => {}
        }
        Ok(())
    }
    fn process(
        &self,
        ts: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        self.funding.process(ts, ctx)
    }
    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        self.funding.acknowledge(outcomes)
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

fn closed_cycles(cache: &Cache, collect: bool) -> (u64, Vec<Cycle>) {
    let mut cycles = Vec::new();
    let mut seen = HashSet::new();
    let mut total_ms = 0_u128;
    // NETTING reuses the current ID even when the latest cycle is still open.
    for current in cache.positions_refs(None, None, None, None, None) {
        let history = cache.position_trade_snapshots(&current.id);
        for position in std::iter::once(&*current).chain(&history) {
            if !position.is_closed() {
                continue;
            }
            // Snapshot IDs have a fresh UUID. Follow Nautilus' ClosedPositionCycle
            // identity so distinct fills at the same timestamp still count.
            let last_fill = position
                .events
                .last()
                .map(|fill| fill.event_id)
                .or_else(|| position.fee_only_fill_id());
            if seen.insert((
                current.id,
                position.ts_opened,
                last_fill,
                last_fill.is_none().then_some(position.opening_order_id),
            )) {
                total_ms += u128::from(position.duration_ns.as_u64() / 1_000_000);
                if collect {
                    cycles.push((
                        position.ts_closed,
                        position.opening_order_id,
                        Cycle::new(position),
                    ))
                }
            }
        }
    }
    cycles.sort_unstable_by_key(|(ts, order, _)| (*ts, *order));
    (
        total_ms.checked_div(seen.len() as u128).unwrap_or_default() as u64,
        cycles
            .into_iter()
            .enumerate()
            .map(|(i, (_, _, mut cycle))| {
                cycle.cycle_id = i + 1;
                cycle
            })
            .collect(),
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
    collect: bool,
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

    let (avg_hold_ms, closed_positions) = closed_cycles(&cache, collect);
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
        currency: initial_balance.currency.to_string(),
        initial_balance: Some(initial_balance.as_decimal()),
        final_balance: final_balance.map(|b| b.as_decimal()),
        final_available_balance: cache
            .account_for_venue(&venue)
            .and_then(|a| a.balance_free(Some(Currency::USDC())))
            .map(|b| b.as_decimal()),
        funding_cashflow: Decimal::ZERO,
        funding_disabled: false,
        final_equity: final_equity.map(|b| b.as_decimal()),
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
        bar_subscriptions: Default::default(),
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
        closed_positions,
        analytics: Default::default(),
        equity_curve: Vec::new(),
    }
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

#[cfg(test)]
mod return_stats_tests {
    use super::*;
    use crate::replay::{BacktestDataStream, DEFAULT_CHUNK_FRAMES, DataBatch};
    use std::path::Path;
    use velo_engine_core::test_support::test_perp_instrument;
    use velo_venues_core::funding::FundingPlan;

    mod batch;
    #[test]
    fn annualized_ratios_use_all_periods_and_carry_forward_gaps() {
        let mut acc = ReturnBucketAccumulator::new(3_600_000, Decimal::from(100));
        // Hourly changes: +20%, 0% (gap), -10%, +0%.
        for (hour, value) in [(0, 120), (2, 108), (3, 108)] {
            acc.record_equity(hour * 3_600_000, Decimal::from(value));
        }
        let stats = acc.finalize(None);
        let summary = BacktestSummary {
            start_time_ms: Some(0),
            end_time_ms: Some(10_800_000),
            initial_balance: Some(Decimal::from(100)),
            final_equity: Some(Decimal::from(108)),
            ..Default::default()
        };
        let a = analytics::performance(
            &summary,
            &stats,
            acc.downside_sum_sq,
            acc.non_positive_sample,
            Decimal::TEN,
        );
        assert_eq!(stats.sample_count, 4);
        let factor = 8760_f64.sqrt();
        assert!(
            (a["sharpe"].as_f64().unwrap() - 0.025 * factor / (0.0475_f64 / 3.).sqrt()).abs()
                < 1e-10
        );
        assert!((a["sortino"].as_f64().unwrap() - 0.5 * factor).abs() < 1e-10);
        assert_eq!(a["calmar"], "2336");
        assert_eq!(a["annualized_unreliable"], true);
        for (value, count, reason) in [
            (120, 1, "insufficient_return_samples"),
            (120, 2, "zero_downside_deviation"),
            (0, 2, "non_positive_equity"),
        ] {
            let mut acc = ReturnBucketAccumulator::new(100, Decimal::ONE_HUNDRED);
            for i in 0..count {
                acc.record_equity(i * 100, value.into());
            }
            let stats = acc.finalize(None);
            let a = analytics::performance(
                &summary,
                &stats,
                acc.downside_sum_sq,
                acc.non_positive_sample,
                Decimal::ZERO,
            );
            assert_eq!(a["sortino_unavailable_reason"], reason);
            assert!(a["sortino"].is_null() && a["calmar"].is_null());
            assert!(!a.to_string().contains("NaN") && !a.to_string().contains("Infinity"));
        }
    }

    #[test]
    fn avg_hold_ms_counts_each_closed_netting_cycle_once() -> anyhow::Result<()> {
        use nautilus_common::{
            factories::OrderFactory,
            messages::execution::{SubmitOrder, TradingCommand},
        };
        use nautilus_model::types::{Price, Quantity};

        let instrument = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());
        let id = instrument.id();
        let balance = Money::new(10_000.0, Currency::USDC());
        let mut spec = test_simulated_venue_spec(id.venue, balance);
        spec.book_type = BookType::L1_MBP;
        let mut engine =
            BacktestEngine::new(BacktestEngineConfig::builder().bypass_logging(true).build())?;
        let clock = engine.kernel().clock.clone();
        let cache = engine.kernel().cache.clone();
        engine.add_venue(build_backtest_venue_config(&spec, clock.clone(), vec![])?)?;
        engine.add_instrument(&instrument)?;
        let trader = engine.trader_id();
        let mut orders = OrderFactory::new(
            trader,
            StrategyId::from("HOLD-001"),
            None,
            None,
            clock,
            false,
            true,
        );
        let mut trade = |engine: &mut BacktestEngine, seconds: u64, side| -> anyhow::Result<()> {
            let ts = UnixNanos::from(seconds * 1_000_000_000);
            let size = Quantity::from("1.0000");
            let quote = Data::Quote(QuoteTick::new(
                id,
                Price::from("99.90"),
                Price::from("100.10"),
                size,
                size,
                ts,
                ts,
            ));
            run_chunk(engine, vec![quote.clone()], 0)?;
            let order = orders.market(id, side, size, None, None, None, None, None, None, None);
            let submit = SubmitOrder::from_order(&order, trader, None, None, UUID4::new(), ts);
            engine
                .kernel()
                .exec_engine
                .borrow()
                .execute(TradingCommand::SubmitOrder(submit));
            // Drain the simulated venue queue without advancing the clock.
            run_chunk(engine, vec![quote], 0)
        };
        let snapshot = |engine: &BacktestEngine| {
            capture_snapshot(
                engine,
                id.venue,
                &instrument,
                balance,
                None,
                None,
                0,
                Decimal::ZERO,
                &[],
                true,
            )
        };

        trade(&mut engine, 1, OrderSide::Buy)?;
        assert_eq!(snapshot(&engine).summary.avg_hold_ms, 0);
        trade(&mut engine, 11, OrderSide::Sell)?;
        let first = snapshot(&engine);
        assert_eq!(first.summary.avg_hold_ms, 10_000);
        let pid = first.fills[0].venue_position_id.unwrap();
        assert_eq!(cache.borrow().oms_type(&pid), Some(OmsType::Netting));

        trade(&mut engine, 20, OrderSide::Buy)?;
        let reopened = snapshot(&engine);
        assert_eq!(reopened.positions.len(), 1);
        assert_eq!(reopened.summary.fill_count, 3);
        assert_eq!(reopened.summary.avg_hold_ms, 10_000);
        assert!(
            cache
                .borrow()
                .positions_closed(None, None, None, None, None)
                .is_empty()
        );
        let archived = cache.borrow().position_snapshots(Some(&pid), None);
        assert_eq!(archived.len(), 1);
        assert_ne!(archived[0].id, pid);
        assert_eq!(archived[0].duration_ns.as_u64(), 10_000_000_000);

        trade(&mut engine, 50, OrderSide::Sell)?;
        {
            let cache = cache.borrow();
            let closed = cache.positions_closed(None, None, None, None, None);
            assert_eq!(closed.len(), 1);
            assert_eq!(closed[0].id, pid);
            assert_eq!(closed[0].duration_ns.as_u64(), 30_000_000_000);
        }
        let flat = snapshot(&engine);
        assert!(flat.positions.is_empty());
        assert_eq!(flat.summary.fill_count, 4);
        assert_eq!(flat.summary.order_to_trade_ratio, Decimal::ONE);
        assert_eq!(flat.summary.avg_hold_ms, 20_000);

        // Repeated snapshots have unique IDs, even for the very same close.
        let current = cache.borrow().position_owned(&pid).unwrap();
        cache.borrow_mut().snapshot_position(&current)?;
        cache.borrow_mut().snapshot_position(&current)?;
        assert_eq!(snapshot(&engine).summary.avg_hold_ms, 20_000);
        trade(&mut engine, 60, OrderSide::Buy)?;
        let open = cache.borrow().position_owned(&pid).unwrap();
        cache.borrow_mut().snapshot_position(&open)?;
        assert_eq!(snapshot(&engine).summary.avg_hold_ms, 20_000);

        // Two distinct round trips can open and close at the same timestamp.
        trade(&mut engine, 60, OrderSide::Sell)?;
        trade(&mut engine, 60, OrderSide::Buy)?;
        trade(&mut engine, 60, OrderSide::Sell)?;
        assert_eq!(snapshot(&engine).summary.avg_hold_ms, 10_000);
        engine.dispose();
        Ok(())
    }

    #[test]
    fn raw_funding_cannot_enable_a_second_settlement_path() {
        let mut engine =
            BacktestEngine::new(BacktestEngineConfig::builder().bypass_logging(true).build())
                .unwrap();
        let rate = nautilus_model::data::FundingRateUpdate::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Decimal::new(1, 4),
            Some(60),
            None,
            1.into(),
            1.into(),
        );
        let error = run_chunk(&mut engine, vec![Data::FundingRate(rate)], 0).unwrap_err();
        assert!(error.to_string().contains("single funding settlement path"));
        engine.dispose();
    }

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
        fn next_batch(&mut self) -> anyhow::Result<Option<DataBatch>> {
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
            chunk_frames: DEFAULT_CHUNK_FRAMES,
            risk_gate: VeloRiskGuard::in_memory(),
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
            bar_execution: false,
            trade_execution: false,
            liquidity_consumption: false,
            queue_position: false,
        }
    }

    #[test]
    fn cancel_does_not_settle_inflight_amendment_or_stop_a_concurrent_job() {
        use crate::{
            data::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder},
            execution::{
                driver::{BacktestStepInput, BacktestStepOutput},
                strategy::plan_backtest_trade,
            },
            replay::ReplayBacktestSource,
        };
        use nautilus_common::cache::Cache;
        use std::sync::{atomic::AtomicUsize, mpsc};
        use velo_strategy_step::{StrategyExecutionEvent, StrategyTrade};

        struct Amend {
            instrument: InstrumentAny,
            strategy: StrategyId,
            step: usize,
            stops: Arc<AtomicUsize>,
        }
        impl BacktestStepHandler for Amend {
            fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
                unreachable!()
            }
            fn on_step_with_cache(
                &mut self,
                input: BacktestStepInput,
                cache: &Cache,
            ) -> BacktestStepOutput {
                if input.quote.is_none() {
                    return BacktestStepOutput::default();
                }
                self.step += 1;
                let instrument_id = self.instrument.id();
                let trade = match self.step {
                    // Rest on step 2. On step 4 an aggressive amendment is
                    // in the exchange queue and another submit is still local.
                    1 | 4 => StrategyTrade::Limit {
                        instrument_id,
                        side: OrderSide::Buy,
                        amount: "0.01000".into(),
                        price: "99.0".into(),
                        tif: None,
                        sl: None,
                        tp: None,
                        reduce_only: false,
                        ttl_ms: None,
                        client_order_id: None,
                    },
                    3 => StrategyTrade::Amend {
                        instrument_id,
                        order_id: cache.orders(None, None, None, None, None)[0]
                            .client_order_id()
                            .to_string(),
                        price: Some("106.0".into()),
                        amount: None,
                        ttl_ms: None,
                    },
                    _ => return BacktestStepOutput::default(),
                };
                BacktestStepOutput {
                    commands: vec![
                        plan_backtest_trade(
                            self.strategy,
                            &self.instrument,
                            trade,
                            Some(cache),
                            input.ts_event_ns,
                        )
                        .unwrap(),
                    ],
                    faulted: None,
                }
            }
            fn on_finish(&mut self, _: Vec<StrategyExecutionEvent>) {
                self.stops.fetch_add(1, Ordering::SeqCst);
            }
        }
        let (ready, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let deadline = std::time::Duration::from_secs(15);
        let launch = |job_id, meter| {
            let balance = Money::from("10000 USDC");
            let venue = Venue::from("HYPERLIQUID");
            let mut cfg = test_run_config(venue, balance);
            let mut sim = test_simulated_venue_spec(venue, balance);
            sim.latency_update_ms = 10_000;
            cfg.job_id = job_id;
            cfg.parquet_path =
                Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/opt_l2.parquet");
            cfg.from_ms = 1_704_083_260_000;
            cfg.to_ms = cfg.from_ms + 4000;
            cfg.chunk_frames = 1;
            let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
            let instrument = decoder.instrument().clone();
            let strategy_id = StrategyId::from("AMEND-001");
            let stops = Arc::new(AtomicUsize::new(0));
            cfg.strategies.push(MountedBacktestStrategy {
                strategy_id,
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions::single(
                        instrument.id(),
                        true,
                        false,
                        false,
                        vec![],
                    ),
                    handler: Box::new(Amend {
                        instrument,
                        strategy: strategy_id,
                        step: 0,
                        stops: stops.clone(),
                    }),
                },
                telemetry: BridgeTelemetry::default(),
            });
            let risk = cfg.risk_gate.clone();
            let source = ReplayBacktestSource::new(decoder).with_funding(false);
            let job =
                BacktestHostHandle::spawn_metered(sim, source, cfg, Arc::default(), None, meter)
                    .unwrap();
            (job, stops, risk)
        };
        let mut count = 0;
        let (a, stops_a, risk) = launch(
            1,
            Some(Box::new(move |_, _| {
                count += 1;
                if count == 4 {
                    ready.send(())?;
                    resume.recv_timeout(deadline)?;
                }
                Ok(())
            })),
        );
        wait.recv_timeout(deadline).unwrap();
        let (b, stops_b, _) = launch(2, None);
        a.request_stop_nonblocking();
        release.send(()).unwrap();
        let (status, partial) = a.finish();
        assert_eq!(status.state, BacktestState::Stopped, "{status:?}");
        assert_eq!(stops_a.load(Ordering::Acquire), 1);
        assert_eq!(partial.orders.len(), 1, "{partial:?}");
        assert_eq!(partial.orders[0].order_status, OrderStatus::PendingUpdate);
        assert_eq!(partial.summary.pending_unsubmitted_commands, 1);
        assert!(partial.fills.is_empty());
        assert_eq!(risk.status().open_orders_count, 1);
        let (status, completed) = b.finish();
        assert_eq!(status.state, BacktestState::Completed, "{status:?}");
        assert_eq!(stops_b.load(Ordering::Acquire), 1);
        assert_eq!(completed.fills.len(), 1, "{completed:?}");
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

        let mut handle = BacktestHostHandle::spawn(
            test_simulated_venue_spec(venue, balance),
            SpyDataSource {
                instrument: inst,
                opened: Arc::clone(&opened),
            },
            test_run_config(venue, balance),
        )
        .expect("consistent venue spec, config, and data source must spawn");

        let status = handle.wait_blocking();

        assert_eq!(status.state, BacktestState::Completed, "{status:?}");
        assert!(
            opened.load(Ordering::SeqCst),
            "consistent config must open backtest stream on engine thread"
        );
        assert_eq!(status.configured_initial_balance, Some(balance));
        assert_eq!(status.job_initial_balance, Some(balance));
        assert_eq!(
            status.summary.as_ref().and_then(|s| s.initial_balance),
            Some(balance.as_decimal())
        );
    }
}
