// SPDX-License-Identifier: LGPL-3.0-or-later
//! In-process shared-memory parallel parameter optimizer (`velo strat bt opt ...`).

use std::{
    cmp::Ordering,
    collections::BTreeMap,
    io::{self, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering},
    },
    thread,
    time::Instant,
};

use crate::execution::host::{
    BacktestHostHandle, BacktestReturnStats, BacktestRunConfig, MountedBacktestStrategy,
    MountedHandler, validate_historical_instrument,
};
use crate::replay::hyperliquid_simulated_venue_spec_with_params;
use crate::replay::{BacktestDataSource, InMemoryDataSource};
use crate::{
    data::Catalog,
    replay::{DEFAULT_CHUNK_FRAMES, Dataset, StreamingDataBatcher},
};
use clap::{Args, ValueEnum};
use nautilus_model::{
    identifiers::{StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use velo_command::{
    manifest::{FundingMode, RunFile},
    protocol::{BacktestState, BacktestSummary},
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine_core::{
    bridge::BridgeTelemetry,
    risk_guard::VeloRiskGuard,
    strategy_staging::{StagedStrategy, stage},
};
use velo_ts_runtime::RuntimeGuardConfig;
use velo_venues_core::funding::FundingPlan;
use velo_venues_core::{SimulatedVenueConfig, default_decoder_for_venue};

use crate::{
    JobError::{self, InvalidInput},
    backtest_cli::{MarketArgs, SimArgs, positive_decimal, risk_config},
    budget::{HostMemory, JobHistory, MemoryLease, lane_bytes},
    in_process_ts::SyncDirectDriverFactory,
};

const YEAR_MS: f64 = 365.0 * 86_400_000.0;
const SHARPE_BASIS: &str = "24x7_365d_fixed_bucket_returns_zero_filled_gaps";
const SHARPE_GAP_HANDLING: &str = "carry_forward_zero_return_buckets";
const CALMAR_BASIS: &str = "linearized_365d_annualized_return_over_peak_relative_drawdown_pct";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptMetric {
    #[default]
    #[value(name = "net_pnl")]
    NetPnl,
    #[value(name = "return_pct")]
    ReturnPct,
    #[value(name = "sharpe")]
    Sharpe,
    #[value(name = "calmar")]
    Calmar,
    #[value(name = "max_drawdown")]
    MaxDrawdown,
}

impl OptMetric {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NetPnl => "net_pnl",
            Self::ReturnPct => "return_pct",
            Self::Sharpe => "sharpe",
            Self::Calmar => "calmar",
            Self::MaxDrawdown => "max_drawdown",
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct OptArgs {
    /// Publish the complete optimization report as JSON.
    #[arg(long, value_name = "PATH", conflicts_with = "report_dir")]
    pub export_json: Option<PathBuf>,
    /// Publish summary.json in a new or empty directory.
    #[arg(long, value_name = "DIR")]
    pub report_dir: Option<PathBuf>,
    #[arg(long, conflicts_with = "manifest", default_value = "required")]
    pub funding: FundingMode,
    #[arg(long, value_name = "PATH")]
    pub parquet: Option<PathBuf>,
    #[arg(long, value_name = "DIR", requires = "parquet", conflicts_with_all = ["data_dir", "manifest"])]
    pub funding_catalog: Option<PathBuf>,
    #[arg(long, conflicts_with_all = ["parquet", "symbol"])]
    pub data_dir: Option<PathBuf>,
    #[command(flatten)]
    pub market: MarketArgs,
    #[arg(long, requires = "data_dir", conflicts_with = "bind")]
    pub symbols: Option<String>,
    #[arg(long, requires = "data_dir")]
    pub bind: Option<String>,
    #[arg(long, conflicts_with_all = ["parquet","symbol","data_dir","symbols","bind","from","to","strategies","balance","latency_ms","max_order_notional","max_market_exposure","seed","warmup_ms"])]
    pub manifest: Option<PathBuf>,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    pub seed: u64,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    pub warmup_ms: u64,
    #[arg(long)]
    pub chunk_frames: Option<usize>,
    #[arg(long, value_name = "MS")]
    pub from: Option<u64>,
    #[arg(long, value_name = "MS")]
    pub to: Option<u64>,
    #[arg(long, default_value = "10000", value_parser = positive_decimal, value_name = "USDC")]
    pub balance: Decimal,
    #[arg(long = "latency-ms", default_value_t = 0, value_name = "MS")]
    pub latency_ms: u64,
    #[arg(long, value_name = "SYM")]
    pub symbol: Option<String>,
    #[arg(long = "max-order-notional", value_parser = positive_decimal, value_name = "DECIMAL")]
    pub max_order_notional: Option<Decimal>,
    #[arg(long = "max-market-exposure", value_parser = positive_decimal, value_name = "DECIMAL")]
    pub max_market_exposure: Option<Decimal>,
    #[arg(
        long = "strategy",
        required_unless_present = "manifest",
        value_name = "PROJECT"
    )]
    pub strategies: Vec<PathBuf>,
    #[arg(long = "param", required = true, value_name = "KEY=SPEC")]
    pub params: Vec<String>,
    #[arg(long = "max-trials", default_value_t = 1000, value_parser = positive_usize, value_name = "N")]
    pub max_trials: usize,
    #[arg(long, value_name = "TRAIN/VAL[/HOLDOUT]")]
    pub split: Option<String>,
    #[arg(long, value_enum, default_value_t = OptMetric::NetPnl)]
    pub metric: OptMetric,
    #[arg(long = "return-bucket-ms", default_value_t = 3_600_000, value_parser = positive_u64, value_name = "MS")]
    pub return_bucket_ms: u64,
    #[arg(long, value_parser = positive_usize, value_name = "N")]
    pub jobs: Option<usize>,
    #[arg(long, default_value_t = 5, value_parser = positive_usize, value_name = "K")]
    pub top: usize,
    #[command(flatten)]
    pub sim: SimArgs,
    #[arg(long)]
    pub json: bool,
    /// Benchmark diagnostics are deliberately excluded from regular reports.
    #[arg(long, hide = true, requires = "json")]
    pub profile: bool,
}

fn positive_u64(s: &str) -> Result<u64, &'static str> {
    s.parse::<u64>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or("Enter a positive integer")
}
fn positive_usize(s: &str) -> Result<usize, &'static str> {
    s.parse::<usize>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or("Enter a positive integer")
}
/// Job slots admit requests. Every running engine must also lease a lane.
/// Only block job threads, never the IPC runtime or a partial set of lanes.
pub struct WorkerBudget {
    job_slots: usize,
    lanes: tokio::sync::Semaphore,
    ceiling: usize,
    auto_ceiling: usize,
    pub(crate) memory: Arc<HostMemory>,
    cache: crate::window_cache::WindowCache,
}

impl WorkerBudget {
    pub fn for_host(max_jobs: usize) -> Self {
        Self::for_host_with_memory_limit_mib(max_jobs, None)
    }

    pub fn for_host_with_memory_limit_mib(
        max_jobs: usize,
        memory_limit_mib: Option<usize>,
    ) -> Self {
        let cpus = thread::available_parallelism().map_or(2, usize::from);
        let memory = match memory_limit_mib {
            Some(mib) => HostMemory::new(
                mib.max(1)
                    .saturating_mul(crate::budget::MIB)
                    .min(isize::MAX as usize),
            ),
            None => HostMemory::for_host(),
        };
        Self::new(cpus, max_jobs, memory)
    }
    fn new(cpus: usize, max_jobs: usize, memory: Arc<HostMemory>) -> Self {
        // Leave one CPU for realtime work even on small hosts when possible.
        let capacity = cpus.saturating_sub(1).max(1);
        let job_slots = capacity.min(max_jobs.max(1));
        let ceiling = capacity.min(31);
        Self {
            job_slots,
            memory,
            cache: Default::default(),
            lanes: tokio::sync::Semaphore::new(ceiling),
            ceiling,
            auto_ceiling: ceiling.saturating_sub(job_slots - 1).max(1),
        }
    }
    pub fn job_slots(&self) -> usize {
        self.job_slots
    }
    fn validate_jobs(&self, requested: Option<usize>) -> Result<(), String> {
        if requested.is_some_and(|n| n == 0 || n > self.ceiling) {
            return Err(format!("--jobs must be between 1 and {}", self.ceiling));
        }
        Ok(())
    }
    fn lease(
        &self,
        requested: Option<usize>,
        trials: usize,
        mut stopped: impl FnMut() -> bool,
    ) -> Result<Option<tokio::sync::SemaphorePermit<'_>>, String> {
        self.validate_jobs(requested)?;
        while !stopped() {
            // Only explicit requests can borrow lanes set aside for later jobs.
            let want = requested
                .unwrap_or_else(|| self.lanes.available_permits().min(self.auto_ceiling))
                .min(trials.max(1));
            if want > 0
                && let Ok(lease) = self.lanes.try_acquire_many(want as u32)
            {
                return Ok(Some(lease));
            }
            thread::sleep(std::time::Duration::from_millis(10));
        }
        Ok(None)
    }

    // Both run and opt wait for CPU first. Memory reservations never wait,
    // so failure releases the whole CPU lease before retry or return.
    fn engines(
        &self,
        requested: Option<usize>,
        mut trials: usize,
        lane: usize,
        stop: &AtomicBool,
    ) -> Result<Option<(tokio::sync::SemaphorePermit<'_>, MemoryLease)>, String> {
        loop {
            if requested.is_none() {
                trials = trials.min(self.memory.free() / lane);
            }
            let Some(cpu) = self.lease(requested, trials, || stop.load(AtomicOrdering::Acquire))?
            else {
                return Ok(None);
            };
            let jobs = cpu.num_permits();
            match self.memory.reserve(lane.saturating_mul(jobs)) {
                Ok(_) if stop.load(AtomicOrdering::Acquire) => return Ok(None),
                Ok(memory) => return Ok(Some((cpu, memory))),
                // A competing reservation can invalidate the free-space sample.
                // Return these permits before retrying with fewer automatic lanes.
                Err(_) if requested.is_none() && jobs > 1 => trials = jobs - 1,
                Err(e) => return Err(e),
            }
        }
    }

    pub(crate) fn run_engine(
        &self,
        lane: usize,
        stop: &AtomicBool,
    ) -> Result<Option<(tokio::sync::SemaphorePermit<'_>, MemoryLease)>, String> {
        self.engines(Some(1), 1, lane, stop)
    }

    // Only a running phase owns engine capacity. In particular the holdout
    // decoder must be able to reuse the training workers' memory.
    fn run_lanes(
        &self,
        requested: Option<usize>,
        trials: usize,
        lane: usize,
        stop: &AtomicBool,
        run: impl Fn() + Sync,
    ) -> Result<Option<usize>, String> {
        let Some((cpu, _memory)) = self.engines(requested, trials, lane, stop)? else {
            return Ok(None);
        };
        let jobs = cpu.num_permits();
        thread::scope(|scope| {
            for _ in 0..jobs {
                scope.spawn(&run);
            }
        });
        Ok(Some(jobs))
    }
}
fn norm_decimal(d: Decimal) -> Decimal {
    if d.is_zero() {
        Decimal::ZERO
    } else {
        d.normalize()
    }
}

fn parse_exact_decimal(text: &str) -> Result<Decimal, String> {
    let b = text.as_bytes();
    let mut i = usize::from(b.first() == Some(&b'-'));
    let s0 = i;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    if i == s0 {
        return Err(format!("Invalid decimal {text:?}"));
    }
    if i < b.len() {
        if b[i] != b'.' {
            return Err(format!("Invalid decimal {text:?}"));
        }
        i += 1;
        let f0 = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == f0 || i != b.len() {
            return Err(format!("Invalid decimal {text:?}"));
        }
    }
    Decimal::from_str_exact(text)
        .map(norm_decimal)
        .map_err(|e| format!("Invalid decimal {text:?}: {e}"))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TimeWindow {
    pub from_ms: u64,
    pub to_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SplitWindows {
    pub train: TimeWindow,
    pub validate: Option<TimeWindow>,
    pub holdout: Option<TimeWindow>,
}

pub fn resolve_windows(
    from: Option<u64>,
    to: Option<u64>,
    split: Option<&str>,
) -> Result<SplitWindows, String> {
    let (Some(from_ms), Some(to_ms)) = (from, to) else {
        return Err(if split.is_some() {
            "--split requires both --from and --to timestamps in milliseconds"
        } else {
            "Both --from and --to timestamps in milliseconds are required"
        }
        .to_owned());
    };
    let Some(spec) = split else {
        if to_ms < from_ms {
            return Err(format!(
                "End timestamp `--to` ({to_ms}) must be at or after `--from` ({from_ms})"
            ));
        }
        return Ok(SplitWindows {
            train: TimeWindow { from_ms, to_ms },
            validate: None,
            holdout: None,
        });
    };
    let parts: Vec<&str> = spec.split('/').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return Err(format!(
            "Invalid --split {spec:?}: expected TRAIN/VAL or TRAIN/VAL/HOLDOUT"
        ));
    }
    let mut w = Vec::with_capacity(parts.len());
    let mut sum = 0u64;
    for p in parts {
        if p.is_empty() || !p.bytes().all(|c| c.is_ascii_digit()) {
            return Err(format!(
                "Invalid --split {spec:?}: weights must be positive integers"
            ));
        }
        let v = p
            .parse::<u64>()
            .ok()
            .filter(|&v| v > 0)
            .ok_or_else(|| format!("Invalid --split {spec:?}: invalid weight"))?;
        sum = sum
            .checked_add(v)
            .ok_or_else(|| format!("Invalid --split {spec:?}: weight overflow"))?;
        w.push(v);
    }
    if sum != 100 {
        return Err(format!(
            "Invalid --split {spec:?}: weights must sum to 100 (got {sum})"
        ));
    }
    if from_ms >= to_ms {
        return Err(format!(
            "--from ({from_ms}) must be strictly less than --to ({to_ms}) when using --split"
        ));
    }
    let span = u128::from(to_ms - from_ms);
    let cut = |pct: u64| from_ms + ((span * u128::from(pct)) / 100) as u64;
    match w.as_slice() {
        [wt, _] => {
            let t1 = cut(*wt);
            if !(from_ms < t1 && t1 < to_ms) {
                return Err(format!(
                    "Range [{from_ms}, {to_ms}) is too narrow for --split {spec}"
                ));
            }
            Ok(SplitWindows {
                train: TimeWindow { from_ms, to_ms: t1 },
                validate: Some(TimeWindow { from_ms: t1, to_ms }),
                holdout: None,
            })
        }
        [wt, wv, _] => {
            let (t1, t2) = (cut(*wt), cut(*wt + *wv));
            if !(from_ms < t1 && t1 < t2 && t2 < to_ms) {
                return Err(format!(
                    "Range [{from_ms}, {to_ms}) is too narrow for --split {spec}"
                ));
            }
            Ok(SplitWindows {
                train: TimeWindow { from_ms, to_ms: t1 },
                validate: Some(TimeWindow {
                    from_ms: t1,
                    to_ms: t2,
                }),
                holdout: Some(TimeWindow { from_ms: t2, to_ms }),
            })
        }
        _ => unreachable!(),
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
struct U256 {
    hi: u128,
    lo: u128,
}
impl U256 {
    const ZERO: Self = Self { hi: 0, lo: 0 };
    fn add(self, r: Self) -> Self {
        let (lo, c) = self.lo.overflowing_add(r.lo);
        Self {
            hi: self.hi + r.hi + u128::from(c),
            lo,
        }
    }
    fn sub(self, r: Self) -> Self {
        let (lo, b) = self.lo.overflowing_sub(r.lo);
        Self {
            hi: self.hi - r.hi - u128::from(b),
            lo,
        }
    }
    fn mul_u128(a: u128, b: u128) -> Self {
        let ((al, ah), (bl, bh)) = (
            (a & u64::MAX as u128, a >> 64),
            (b & u64::MAX as u128, b >> 64),
        );
        let (p0, p1, p2, p3) = (al * bl, al * bh, ah * bl, ah * bh);
        let mid = (p0 >> 64) + (p1 & u64::MAX as u128) + (p2 & u64::MAX as u128);
        Self {
            lo: (p0 & u64::MAX as u128) | (mid << 64),
            hi: p3 + (p1 >> 64) + (p2 >> 64) + (mid >> 64),
        }
    }
}

fn decimal_scaled_28(d: Decimal) -> (bool, U256) {
    (
        d.mantissa() < 0,
        U256::mul_u128(d.mantissa().unsigned_abs(), 10_u128.pow(28 - d.scale())),
    )
}

fn exact_span_lt_step(start: Decimal, end: Decimal, step: Decimal) -> bool {
    let ((sn, sm), (en, em), (_, tm)) = (
        decimal_scaled_28(start),
        decimal_scaled_28(end),
        decimal_scaled_28(step),
    );
    let span = match (sn, en) {
        (false, false) => em.sub(sm),
        (true, false) => sm.add(em),
        (true, true) => sm.sub(em),
        (false, true) => U256::ZERO,
    };
    span < tm
}

fn expand_decimal_range(
    key: &str,
    start: Decimal,
    end: Decimal,
    step: Decimal,
    max_trials: usize,
    memory: &mut MemoryLease,
) -> Result<Vec<String>, JobError> {
    let (start, end, step) = (norm_decimal(start), norm_decimal(end), norm_decimal(step));
    if start == end || exact_span_lt_step(start, end, step) {
        memory.grow(64)?;
        return Ok(vec![start.to_string()]);
    }
    let scale = start.scale().max(end.scale()).max(step.scale());
    let scale_i = |d: Decimal, lbl: &str| -> Result<i128, String> {
        let diff = scale
            .checked_sub(d.scale())
            .ok_or_else(|| format!("Invalid range for '{key}': {lbl} scale"))?;
        let fac = 10_i128
            .checked_pow(diff)
            .ok_or_else(|| format!("Invalid range for '{key}': {lbl} overflow"))?;
        d.mantissa()
            .checked_mul(fac)
            .ok_or_else(|| format!("Invalid range for '{key}': {lbl} overflow"))
    };
    let (mut cur, end_i, step_i) = (
        scale_i(start, "start").map_err(InvalidInput)?,
        scale_i(end, "end").map_err(InvalidInput)?,
        scale_i(step, "step").map_err(InvalidInput)?,
    );
    if step_i <= 0 {
        return Err(InvalidInput(format!(
            "Invalid range for '{key}': step must be positive"
        )));
    }
    let step_u = u128::try_from(step_i).expect("positive step_i");
    let count = (end_i.abs_diff(cur) / step_u).saturating_add(1);
    if count > max_trials as u128 {
        return Err(InvalidInput(format!(
            "Parameter grid for '{key}' exceeds --max-trials ({max_trials})"
        )));
    }
    let count = count as usize;
    memory.grow(count.saturating_mul(64))?;
    let mut values = Vec::with_capacity(count);
    loop {
        let (mut m, mut sc) = (cur, scale);
        while m != 0 && sc > 0 && m % 10 == 0 {
            m /= 10;
            sc -= 1;
        }
        let dec = Decimal::try_from_i128_with_scale(m, sc)
            .map(norm_decimal)
            .map_err(|_| InvalidInput(format!("Invalid range for '{key}': precision loss")))?;
        values.push(dec.to_string());
        if end_i.abs_diff(cur) < step_u {
            break;
        }
        cur = cur
            .checked_add(step_i)
            .ok_or_else(|| InvalidInput(format!("Range arithmetic overflow for '{key}'")))?;
    }
    Ok(values)
}

fn expand_param_grid(
    entries: &[String],
    max_trials: usize,
    memory: &mut MemoryLease,
) -> Result<Vec<BTreeMap<String, String>>, JobError> {
    if entries.is_empty() {
        return Err(InvalidInput(
            "At least one --param KEY=SPEC argument is required".to_owned(),
        ));
    }
    if max_trials == 0 {
        return Err(InvalidInput("--max-trials must be at least 1".to_owned()));
    }
    let mut axes: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for entry in entries {
        let Some((key, spec)) = entry.split_once('=') else {
            return Err(InvalidInput(format!(
                "Invalid --param {entry:?}: expected KEY=SPEC"
            )));
        };
        if key.is_empty() || spec.is_empty() {
            return Err(InvalidInput(format!(
                "Invalid --param {entry:?}: empty key or spec"
            )));
        }
        if axes.contains_key(key) {
            return Err(InvalidInput(format!("Duplicate --param key '{key}'")));
        }
        let values = if spec.contains(',') {
            let count = spec.split(',').count();
            if count > max_trials {
                return Err(InvalidInput(format!(
                    "Parameter '{key}' exceeds --max-trials ({max_trials})"
                )));
            }
            memory.grow(
                count
                    .saturating_mul(size_of::<String>())
                    .saturating_add(spec.len()),
            )?;
            let mut items = Vec::with_capacity(count);
            for item in spec.split(',') {
                if item.is_empty() {
                    return Err(InvalidInput(format!(
                        "Invalid --param '{key}={spec}': empty enum item"
                    )));
                }
                items.push(item.to_owned());
            }
            items
        } else if let Some((s, rest)) = spec.split_once("..") {
            let Some((e, st)) = rest.split_once(':') else {
                return Err(InvalidInput(format!(
                    "Invalid range --param '{key}={spec}': expected START..END:STEP"
                )));
            };
            if rest.contains("..") || st.contains(':') {
                return Err(InvalidInput(format!(
                    "Invalid range --param '{key}={spec}': expected START..END:STEP"
                )));
            }
            let (start, end, step) = (
                parse_exact_decimal(s).map_err(InvalidInput)?,
                parse_exact_decimal(e).map_err(InvalidInput)?,
                parse_exact_decimal(st).map_err(InvalidInput)?,
            );
            if step <= Decimal::ZERO {
                return Err(InvalidInput(format!(
                    "Invalid range for '{key}': step must be positive"
                )));
            }
            if start > end {
                return Err(InvalidInput(format!(
                    "Invalid range for '{key}': start ({start}) must be <= end ({end})"
                )));
            }
            expand_decimal_range(key, start, end, step, max_trials, memory)?
        } else {
            memory.grow(size_of::<String>() + spec.len())?;
            vec![spec.to_owned()]
        };
        axes.insert(key.to_owned(), values);
    }
    let mut total = 1usize;
    for (k, v) in &axes {
        total = total.checked_mul(v.len()).ok_or_else(|| {
            InvalidInput(format!(
                "Parameter grid overflows at '{k}' (exceeds --max-trials {max_trials})"
            ))
        })?;
        if total > max_trials {
            return Err(InvalidInput(format!(
                "Parameter grid has {total} trials, exceeding --max-trials ({max_trials})"
            )));
        }
    }
    // Account before expanding the Cartesian product: the transient generation,
    // report slots, sort scratch and copies of variable-size parameter strings.
    let mut trial_bytes = 3 * size_of::<TrialReport>();
    for (key, values) in &axes {
        let longest = values.iter().map(String::len).max().unwrap_or_default();
        let params = key.len().saturating_add(longest).saturating_add(512);
        trial_bytes = trial_bytes.saturating_add(params.saturating_mul(3));
    }
    memory.grow(total.saturating_mul(trial_bytes))?;
    let mut grid = vec![BTreeMap::new()];
    for (key, values) in axes {
        let mut next = Vec::with_capacity(grid.len() * values.len());
        for existing in &grid {
            for val in &values {
                let mut combo = existing.clone();
                combo.insert(key.clone(), val.clone());
                next.push(combo);
            }
        }
        grid = next;
    }
    Ok(grid)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WindowMetrics {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger: Option<Vec<serde_json::Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribution: Option<serde_json::Value>,
    pub net_pnl: Decimal,
    pub return_pct: Decimal,
    pub annualized_return_pct: Option<f64>,
    pub fees: Decimal,
    pub funding_cashflow: Decimal,
    pub max_drawdown: Decimal,
    pub max_drawdown_pct: Decimal,
    pub trades: u64,
    pub frames: u64,
    pub sample_count: u64,
    pub sharpe: Option<f64>,
    pub sharpe_unavailable_reason: Option<String>,
    pub calmar: Option<f64>,
}

fn build_window_metrics(
    summary: &BacktestSummary,
    stats: Option<&BacktestReturnStats>,
    fallback_bal: Decimal,
    window: TimeWindow,
) -> Result<WindowMetrics, String> {
    if summary.funding_disabled {
        return Err("funding=disabled experiments cannot enter ranking".into());
    }
    let peak_dd = stats
        .and_then(|r| r.peak_drawdown_pct)
        .ok_or("missing peak_drawdown_pct in backtest return_stats")?;
    let init_bal = summary.initial_balance.unwrap_or(fallback_bal);
    let net_pnl = match (summary.final_equity, summary.initial_balance) {
        (Some(eq), Some(init)) => norm_decimal(eq - init),
        _ => return Err("missing final or initial equity for funding-inclusive ranking".into()),
    };
    let return_pct = if init_bal > Decimal::ZERO {
        norm_decimal((net_pnl / init_bal) * Decimal::from(100))
    } else {
        Decimal::ZERO
    };
    let max_drawdown_pct = norm_decimal(peak_dd.max(Decimal::ZERO));
    let dur = window.to_ms.saturating_sub(window.from_ms);
    let annualized_return_pct = (dur > 0)
        .then(|| {
            return_pct
                .to_f64()
                .map(|r| r * (YEAR_MS / (dur as f64)))
                .filter(|v| v.is_finite())
        })
        .flatten();
    let calmar = match (annualized_return_pct, max_drawdown_pct.to_f64()) {
        (Some(ann), Some(dd)) if dd > 0.0 => (ann / dd).is_finite().then_some(ann / dd),
        _ => None,
    };
    let sharpe = stats.and_then(|r| r.sharpe).filter(|v| v.is_finite());
    Ok(WindowMetrics {
        manifest: None,
        ledger: None,
        attribution: None,
        net_pnl,
        return_pct,
        annualized_return_pct,
        fees: norm_decimal(summary.total_fees),
        funding_cashflow: summary.funding_cashflow,
        max_drawdown: norm_decimal(summary.max_drawdown),
        max_drawdown_pct,
        trades: summary.fill_count,
        frames: summary.frames,
        sample_count: stats.map_or(0, |r| r.sample_count),
        sharpe,
        sharpe_unavailable_reason: if sharpe.is_some() {
            None
        } else {
            stats.and_then(|r| r.sharpe_unavailable_reason.clone())
        },
        calmar,
    })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TrialReport {
    pub rank: usize,
    pub trial_id: usize,
    pub params: BTreeMap<String, String>,
    pub status: String,
    pub error: Option<String>,
    pub train: Option<WindowMetrics>,
    pub validate: Option<WindowMetrics>,
    pub holdout: Option<WindowMetrics>,
    pub holdout_status: Option<String>,
    pub holdout_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SharpeMethodology {
    pub bucket_ms: u64,
    pub annualization_periods_per_year: f64,
    pub basis: String,
    pub gap_handling: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CalmarMethodology {
    pub annualization_ms_per_year: f64,
    pub basis: String,
}

#[derive(Debug, Serialize)]
pub struct OptReport<'a> {
    pub tier: &'static str,
    pub bundle_sha256: String,
    pub status: String,
    pub strategy: String,
    pub parquet: String,
    pub metric: String,
    pub selection_window: String,
    pub jobs: usize,
    pub top: usize,
    pub total_trials: usize,
    pub completed_trials: usize,
    pub failed_trials: usize,
    pub holdout_trials: usize,
    pub holdout_completed_trials: usize,
    pub holdout_failed_trials: usize,
    pub windows: SplitWindows,
    pub sharpe_methodology: SharpeMethodology,
    pub calmar_methodology: CalmarMethodology,
    pub trials: &'a [TrialReport],
    pub top_trials: Vec<&'a TrialReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    profile: Option<Profile>,
}

fn cmp_opt_f64_desc(a: Option<f64>, b: Option<f64>) -> Ordering {
    let n = |o: Option<f64>| {
        o.filter(|v| v.is_finite())
            .map(|v| if v == 0.0 { 0.0 } else { v })
    };
    match (n(a), n(b)) {
        (Some(x), Some(y)) => y.total_cmp(&x),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

pub fn rank_trials(trials: &mut [TrialReport], metric: OptMetric, use_validate: bool) {
    trials.sort_by(|a, b| {
        match (a.status == "completed", b.status == "completed") {
            (true, false) => return Ordering::Less,
            (false, true) => return Ordering::Greater,
            (false, false) => return a.params.cmp(&b.params),
            (true, true) => {}
        }
        let (ma, mb) = if use_validate {
            (a.validate.as_ref(), b.validate.as_ref())
        } else {
            (a.train.as_ref(), b.train.as_ref())
        };
        let (Some(ma), Some(mb)) = (ma, mb) else {
            return a.params.cmp(&b.params);
        };
        let primary = match metric {
            OptMetric::NetPnl => mb.net_pnl.cmp(&ma.net_pnl),
            OptMetric::ReturnPct => mb.return_pct.cmp(&ma.return_pct),
            OptMetric::MaxDrawdown => ma.max_drawdown.cmp(&mb.max_drawdown),
            OptMetric::Sharpe => cmp_opt_f64_desc(ma.sharpe, mb.sharpe),
            OptMetric::Calmar => cmp_opt_f64_desc(ma.calmar, mb.calmar),
        };
        primary
            .then_with(|| mb.net_pnl.cmp(&ma.net_pnl))
            .then_with(|| ma.max_drawdown.cmp(&mb.max_drawdown))
            .then_with(|| a.params.cmp(&b.params))
    });
    for (idx, t) in trials.iter_mut().enumerate() {
        t.rank = idx + 1;
    }
}

// Wall times and summed worker times have different denominators. Never
// derive one from the other by assuming an even distribution across lanes.
#[derive(Debug, Default, Clone, Serialize)]
struct Profile {
    // The Windows host probe overlaps decode. Only the join is additive.
    cpu_probe_ns: u128,
    cpu_join_ns: u128,
    compile_ns: u128,
    decode_window_ns: u128,
    parquet_decodes: usize,
    lanes_ns: u128,
    worker_ns: u128,
    isolates: usize,
    isolate_ns: u128,
    replay_ns: u128,
}

struct OptContext {
    profile: Option<Arc<Mutex<Profile>>>,
    history: Arc<JobHistory>,
    strategy_path: PathBuf,
    strategy_name: String,
    staged: Arc<StagedStrategy>,
    prepared: velo_ts_runtime::runtime::PreparedStrategy,
    strategy_hash: String,
    input_path: PathBuf,
    data_dir: Option<PathBuf>,
    market: MarketArgs,
    parquet: Option<PathBuf>,
    funding_catalog: Option<PathBuf>,
    symbols: Option<Vec<String>>,
    bind: Option<String>,
    symbol: Option<String>,
    balance: Decimal,
    initial_balance: Money,
    latency_ms: u64,
    warmup_ms: u64,
    seed: u64,
    chunk_frames: usize,
    risk: velo_engine_core::PersistedRiskConfig,
    return_bucket_ms: u64,
    sim_venue: SimulatedVenueConfig,
    verify_hash: bool,
    stop_flag: Arc<AtomicBool>,
}

struct DecodedWindow {
    window: TimeWindow,
    source: InMemoryDataSource,
    dataset: Option<Dataset>,
    single_file_manifest: Option<serde_json::Value>,
    total_frames: u64,
    _memory: Arc<MemoryLease>,
}

// Nautilus calls sysinfo::System::refresh_cpu_all in the kernel header
// even with logging bypassed. On Windows the first call initializes process
// counters and can stall the entire first wave. Overlap it with decode once,
// without sharing an engine, strategy, clock or any per-trial state.
#[cfg(windows)]
fn decode_first_window(
    ctx: &OptContext,
    window: TimeWindow,
    workers: &WorkerBudget,
    parallel: bool,
) -> Result<DecodedWindow, JobError> {
    static STARTED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    let decode = || decode_window(ctx, window, workers);
    if !parallel || workers.auto_ceiling < 2 || STARTED.get().is_some() {
        return decode();
    }
    // Never queue behind another job or hold a permit into run_lanes.
    let Ok(permit) = workers.lanes.try_acquire() else {
        return decode();
    };
    if STARTED.set(()).is_err() {
        drop(permit);
        return decode();
    }
    thread::scope(|scope| {
        let probe = thread::Builder::new()
            .name("opt-cpu-info".into())
            .spawn_scoped(scope, move || {
                let _permit = permit;
                let start = Instant::now();
                if let Ok(mut system) = sysinfo::System::new() {
                    system.refresh_cpu_all();
                }
                start.elapsed()
            });
        let decoded = decode();
        // Best effort. A missed probe leaves normal kernel setup in charge.
        let join = Instant::now();
        if let Ok(handle) = probe
            && let Ok(duration) = handle.join()
            && let Some(p) = &ctx.profile
        {
            let mut p = p.lock().unwrap();
            p.cpu_probe_ns = duration.as_nanos();
            p.cpu_join_ns = join.elapsed().as_nanos();
        }
        decoded
    })
}

fn decode_window(
    ctx: &OptContext,
    window: TimeWindow,
    workers: &WorkerBudget,
) -> Result<DecodedWindow, JobError> {
    let start = Instant::now();
    let result = load_window(ctx, window, workers);
    if let Some(p) = &ctx.profile {
        p.lock().unwrap().decode_window_ns += start.elapsed().as_nanos();
    }
    result
}

fn load_window(
    ctx: &OptContext,
    window: TimeWindow,
    workers: &WorkerBudget,
) -> Result<DecodedWindow, JobError> {
    if ctx.stop_flag.load(AtomicOrdering::Acquire) {
        return Err(JobError::Runtime("cancelled".into()));
    }
    let control = ctx
        .history
        .decode_control(ctx.stop_flag.clone(), ctx.chunk_frames);
    if let Some(dir) = &ctx.data_dir {
        let run = RunFile {
            funding: FundingMode::Required,
            version: 1,
            data_dir: dir.clone(),
            market_data: ctx.market.market_data.clone(),
            bars: ctx.market.bars.clone(),
            bar_source: ctx.market.bar_source,
            strategy: ctx.strategy_path.clone(),
            symbols: ctx.symbols.clone(),
            bind: ctx.bind.clone(),
            from: Some(window.from_ms),
            to: Some(window.to_ms),
            warmup_ms: ctx.warmup_ms,
            latency_ms: ctx.latency_ms,
            queue_position: ctx.sim_venue.queue_position,
            seed: ctx.seed,
            balance: Some(ctx.balance),
            max_order_notional: ctx.risk.max_order_notional,
            max_market_exposure: ctx.risk.max_market_exposure,
            indicators: None,
            params: Vec::new(),
        };
        let ds = Dataset::load_controlled(dir, Some(&run), ctx.verify_hash, control)?;
        let _decoder = workers
            .memory
            .decoder(ctx.chunk_frames, ds.source_count())?;
        let mut memory = workers.memory.reserve(0)?;
        let (warmup, active) = ds
            .decode_with(ctx.chunk_frames, |batch| {
                crate::window_cache::retain_batch(&mut memory, batch).map_err(anyhow::Error::msg)
            })
            .map_err(|e| e.to_string())?;
        let total_frames = active.iter().map(|b| b.frames).sum();
        let funding = ds.funding().map_err(|e| e.to_string())?;
        let ds_check = ds.clone();
        let source = InMemoryDataSource {
            market_streams: ds.market_streams().map_err(|e| e.to_string())?,
            instruments: ds.instruments.clone(),
            warmup_batches: Arc::new(warmup),
            batches: Arc::new(active),
            funding,
            binding_ids: ds.binding_ids(),
            record_ledger: true,
            validator: Some(Arc::new(move |sub| ds_check.check_inputs(sub))),
        };
        Ok(DecodedWindow {
            _memory: Arc::new(memory),
            window,
            source,
            dataset: Some(ds),
            single_file_manifest: None,
            total_frames,
        })
    } else {
        let parquet = ctx
            .parquet
            .as_ref()
            .ok_or_else(|| InvalidInput("missing --parquet".into()))?;
        let decoder = default_decoder_for_venue(ctx.sim_venue.venue)
            .map_err(|e| format!("Failed to initialize historical decoder: {e}"))?;
        let instrument = decoder.instrument().clone();
        if let Some(sym) = ctx.symbol.as_deref() {
            validate_historical_instrument(&instrument, sym)
                .map_err(|e| InvalidInput(e.to_string()))?;
        }
        let (streams, mut single_file_manifest) = ctx
            .market
            .single_file_plan(
                &instrument,
                FundingMode::Required,
                window.from_ms,
                window.to_ms,
            )
            .map_err(InvalidInput)?;
        let (active, memory) = workers.cache.read(
            &workers.memory,
            control.clone(),
            parquet,
            window,
            instrument.id(),
            ctx.chunk_frames,
            |reader, memory| {
                if let Some(p) = &ctx.profile {
                    p.lock().unwrap().parquet_decodes += 1;
                }
                let mut batcher =
                    StreamingDataBatcher::new_incremental(reader, decoder, ctx.chunk_frames);
                let mut active = Vec::new();
                while let Some(batch) = batcher
                    .next_batch()
                    .map_err(|e| format!("{}: {e}", parquet.display()))?
                {
                    if ctx.stop_flag.load(AtomicOrdering::Acquire) {
                        return Err("cancelled".to_owned());
                    }
                    crate::window_cache::retain_batch(memory, &batch)?;
                    active.push(batch);
                }
                Ok(active)
            },
        )?;
        let total_frames = active.iter().map(|b| b.frames).sum();
        let funding = if let Some(dir) = &ctx.funding_catalog {
            let catalog = Catalog::load_controlled(&dir.join("catalog.json"), control)
                .map_err(|e| format!("Invalid --funding-catalog: {e}"))?;
            let (plan, hash) = catalog
                .funding_for_instrument(&instrument, window.from_ms, window.to_ms)
                .map_err(|e| format!("Invalid --funding-catalog: {e}"))?;
            let manifest = single_file_manifest.get_or_insert_with(|| {
                serde_json::json!({
                    "version": 1, "funding": FundingMode::Required, "instrument": instrument.id(),
                    "from": window.from_ms, "to": window.to_ms,
                })
            });
            manifest["funding_catalog_sha256"] = serde_json::json!(hash);
            Some(plan)
        } else {
            Some(FundingPlan::default())
        };
        let source = InMemoryDataSource {
            market_streams: Some(streams),
            instruments: vec![instrument],
            warmup_batches: Arc::new(Vec::new()),
            batches: active,
            funding,
            binding_ids: Vec::new(),
            record_ledger: ctx.funding_catalog.is_some(),
            validator: None,
        };
        Ok(DecodedWindow {
            _memory: memory,
            window,
            source,
            dataset: None,
            single_file_manifest,
            total_frames,
        })
    }
}

fn run_in_memory_window(
    ctx: &OptContext,
    decoded: &DecodedWindow,
    params: &BTreeMap<String, String>,
    trial_id: usize,
) -> Result<WindowMetrics, String> {
    if ctx.stop_flag.load(AtomicOrdering::Acquire) {
        return Err("cancelled".to_owned());
    }
    let worker_start = Instant::now();
    if decoded.total_frames == 0 {
        return Err("window contained zero market frames".to_owned());
    }
    let sim_venue = ctx.sim_venue.clone();
    let risk_gate = VeloRiskGuard::in_memory_with_config(ctx.risk.clone())?;

    type InstSpec = (InstrumentAny, Option<Vec<(String, InstrumentAny)>>);
    let instances: Vec<InstSpec> = if let Some(ds) = &decoded.dataset {
        ds.bindings
            .iter()
            .map(|(_, targets)| match targets {
                velo_command::binding::Targets::Single(id) => {
                    let primary = ds.resolve(id).map_err(|e| e.to_string())?.clone();
                    Ok((primary, None))
                }
                velo_command::binding::Targets::Roles(role_map) => {
                    let pairs: Vec<(String, InstrumentAny)> = role_map
                        .iter()
                        .map(|(r, rid)| {
                            ds.resolve(rid)
                                .map(|i| (r.clone(), i.clone()))
                                .map_err(|e| e.to_string())
                        })
                        .collect::<Result<_, _>>()?;
                    let primary = pairs
                        .first()
                        .map(|(_, i)| i.clone())
                        .ok_or_else(|| "empty role binding".to_owned())?;
                    Ok((primary, Some(pairs)))
                }
            })
            .collect::<Result<Vec<_>, String>>()?
    } else {
        vec![(decoded.source.instruments[0].clone(), None)]
    };
    let catalog_resolver: Option<crate::execution::strategy::MarketResolver> =
        decoded.dataset.as_ref().map(|ds| {
            let cat = Arc::clone(ds.catalog());
            Arc::new(move |s: &str| cat.lookup(s)) as _
        });

    let (mut mounted, mut status_receivers) = (
        Vec::with_capacity(instances.len()),
        Vec::with_capacity(instances.len()),
    );
    for (idx, (instrument, role_bindings)) in instances.into_iter().enumerate() {
        let ordinal = idx + 1;
        let strategy_id = StrategyId::from(format!("VELO-OPT-{trial_id}-{ordinal}").as_str());
        let (status_tx, status_rx) = watch::channel(StrategyStatus {
            metrics: None,
            name: ctx.strategy_name.clone(),
            instrument_id: Some(instrument.id().to_string()),
            run_id: format!("opt-{trial_id}-{ordinal}"),
            version: ctx.strategy_hash.clone(),
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            conflated_quotes: 0,
            bars_dropped: 0,
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            run_epoch: 1,
        });
        status_receivers.push(status_rx);
        let mut guard_config =
            RuntimeGuardConfig::default().with_stop_flag(Arc::clone(&ctx.stop_flag));
        guard_config.historical_seed = Some(ctx.seed);
        guard_config.log_level = None;
        let factory = match role_bindings {
            Some(roles) => SyncDirectDriverFactory::new_multi(
                Arc::clone(&ctx.staged),
                strategy_id,
                roles,
                None,
                BTreeMap::new(),
                guard_config,
                status_tx,
            ),
            None => SyncDirectDriverFactory::new(
                Arc::clone(&ctx.staged),
                strategy_id,
                instrument,
                None,
                BTreeMap::new(),
                guard_config,
                status_tx,
            ),
        }
        .with_prepared(ctx.prepared.clone())
        .with_raw_params(params.clone())
        .with_catalog_start(decoded.dataset.as_ref().map(|ds| ds.from))
        .with_market_resolver(catalog_resolver.clone());
        mounted.push(MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Factory(Box::new(factory)),
            telemetry: BridgeTelemetry::default(),
        });
    }

    let run_cfg = BacktestRunConfig {
        job_id: trial_id as u64,
        trader_id: TraderId::from("TRADER-OPT"),
        venue: sim_venue.venue,
        parquet_path: ctx.input_path.clone(),
        from_ms: decoded.window.from_ms,
        to_ms: decoded.window.to_ms,
        initial_balance: ctx.initial_balance,
        latency_ms: 0, // Action delays are already resolved in the simulation parameters.
        chunk_frames: ctx.chunk_frames,
        risk_gate,
        strategies: mounted,
    };
    let handle = BacktestHostHandle::spawn_metered(
        sim_venue,
        decoded.source.clone(),
        run_cfg,
        Arc::clone(&ctx.stop_flag),
        Some(ctx.return_bucket_ms),
        Some(ctx.history.meter()),
    )
    .map_err(|e| format!("Failed to start trial {trial_id}: {e}"))?;
    let (final_status, snapshot, replay) = handle.finish_timed();
    if ctx.stop_flag.load(AtomicOrdering::Acquire) {
        return Err("cancelled".to_owned());
    }
    let strategies: Vec<StrategyStatus> = status_receivers
        .into_iter()
        .map(|rx| rx.borrow().clone())
        .collect();
    if final_status.state != BacktestState::Completed
        || strategies.iter().any(|s| s.state == StrategyState::Faulted)
    {
        let fault = strategies
            .iter()
            .find_map(|s| s.last_error.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        return Err(match (fault, final_status.error.as_deref()) {
            (Some(f), Some(e)) if !e.contains(f) => format!("{f} ({e})"),
            (Some(f), _) => f.to_owned(),
            (None, Some(e)) => e.to_owned(),
            (None, None) => "backtest trial failed".to_owned(),
        });
    }
    let summary = final_status.summary.unwrap_or(snapshot.summary);
    if summary.frames == 0 {
        return Err("window contained zero market frames".to_owned());
    }
    let mut metrics = build_window_metrics(
        &summary,
        snapshot.return_stats.as_ref(),
        ctx.balance,
        decoded.window,
    )?;
    if let Some(ds) = &decoded.dataset {
        let bindings: Vec<_> = ds.bindings.iter().zip(&strategies).map(|((id, targets), s)| {
            let inst_val = match targets {
                velo_command::binding::Targets::Single(inst) => serde_json::json!(inst),
                velo_command::binding::Targets::Roles(roles) => serde_json::json!(roles),
            };
            serde_json::json!({"binding_id": id, "instrument": inst_val, "strategy": s.name, "strategy_hash": s.version, "params": s.params})
        }).collect();
        metrics.manifest = Some(serde_json::json!({
            "version": 1, "catalog_sha256": ds.catalog_hash, "market_data": ds.market_data(),
            "execution_data": ds.execution_data(ctx.sim_venue.trade_execution),
            "bar_source": ctx.market.bar_source, "bar_plan": ds.bar_plan(),
            "funding": FundingMode::Required, "from": decoded.window.from_ms, "to": decoded.window.to_ms,
            "warmup_ms": ds.warmup_ms, "latency_ms": ctx.latency_ms, "queue_position": ctx.sim_venue.queue_position, "clock": "event/visible-ms",
            "balance": ctx.balance.normalize(), "max_order_notional": ctx.risk.max_order_notional, "max_market_exposure": ctx.risk.max_market_exposure, "bindings": bindings
        }));
    } else {
        metrics.manifest = decoded.single_file_manifest.clone();
    }
    crate::backtest_cli::record_bar_subscriptions(
        &mut metrics.manifest,
        &snapshot.bar_subscriptions,
        ctx.market.bar_source,
    );
    crate::backtest_cli::record_simulation_inputs(
        &mut metrics.manifest,
        ctx.seed,
        decoded
            .source
            .funding
            .as_ref()
            .and_then(FundingPlan::mark_price_source),
        std::iter::once((
            ctx.strategy_name.as_str(),
            ctx.strategy_hash.as_str(),
            ctx.staged.extended,
        )),
    );
    if decoded.source.record_ledger {
        metrics.ledger = Some(snapshot.ledger);
        metrics.attribution = serde_json::to_value(&snapshot.attribution).ok();
    }
    if let Some(p) = &ctx.profile {
        let mut p = p.lock().unwrap();
        p.worker_ns += worker_start.elapsed().as_nanos();
        p.replay_ns += replay.as_nanos();
    }
    Ok(metrics)
}

fn fmt_params(p: &BTreeMap<String, String>) -> String {
    p.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(", ")
}
fn fmt_f64(v: Option<f64>) -> String {
    v.map_or_else(|| "-".to_owned(), |x| format!("{x:.4}"))
}

fn write_human_report(out: &mut dyn Write, r: &OptReport<'_>) -> io::Result<()> {
    writeln!(out, "Parameter Optimization Summary ({})", r.status)?;
    writeln!(out, "  {:<24} {}", "Strategy", r.strategy)?;
    writeln!(out, "  {:<24} {}", "Tier", r.tier)?;
    writeln!(out, "  {:<24} {}", "Parquet", r.parquet)?;
    writeln!(
        out,
        "  {:<24} {} (selection window: {})",
        "Metric", r.metric, r.selection_window
    )?;
    writeln!(
        out,
        "  {:<24} total={} completed={} failed={} jobs={}",
        "Trials", r.total_trials, r.completed_trials, r.failed_trials, r.jobs
    )?;
    writeln!(
        out,
        "  {:<24} [{} .. {})",
        "Train Window (ms)", r.windows.train.from_ms, r.windows.train.to_ms
    )?;
    if let Some(v) = r.windows.validate {
        writeln!(
            out,
            "  {:<24} [{} .. {})",
            "Validate Window (ms)", v.from_ms, v.to_ms
        )?;
    }
    if let Some(h) = r.windows.holdout {
        writeln!(
            out,
            "  {:<24} [{} .. {}) (requested={} completed={} failed={})",
            "Holdout Window (ms)",
            h.from_ms,
            h.to_ms,
            r.holdout_trials,
            r.holdout_completed_trials,
            r.holdout_failed_trials
        )?;
    }
    let (use_val, has_hold) = (r.windows.validate.is_some(), r.windows.holdout.is_some());
    if !r.top_trials.is_empty() {
        writeln!(
            out,
            "\nTop Trials (ranked by {} on {})",
            r.metric, r.selection_window
        )?;
        for t in &r.top_trials {
            if let Some(m) = if use_val {
                t.validate.as_ref()
            } else {
                t.train.as_ref()
            } {
                let hold = if !has_hold {
                    String::new()
                } else if t.holdout_status.as_deref() == Some("failed") {
                    " | Hold: FAILED".to_owned()
                } else if let Some(hm) = &t.holdout {
                    format!(
                        " | Hold: pnl={} ret={:.2}% shp={}",
                        hm.net_pnl,
                        hm.return_pct,
                        fmt_f64(hm.sharpe)
                    )
                } else {
                    String::new()
                };
                writeln!(
                    out,
                    "  #{:<3} [{}] pnl={} ret={:.2}% dd={} shp={} cal={} trades={}{}",
                    t.rank,
                    fmt_params(&t.params),
                    m.net_pnl,
                    m.return_pct,
                    m.max_drawdown,
                    fmt_f64(m.sharpe),
                    fmt_f64(m.calmar),
                    m.trades,
                    hold
                )?;
            }
        }
    }
    if r.failed_trials > 0 {
        writeln!(out, "\nFailed Trials ({})", r.failed_trials)?;
        for t in r.trials.iter().filter(|t| t.status != "completed") {
            writeln!(
                out,
                "  #{:<3} [{}] {}",
                t.trial_id,
                fmt_params(&t.params),
                t.error.as_deref().unwrap_or("failed")
            )?;
        }
    }
    if r.holdout_failed_trials > 0 {
        writeln!(out, "\nHoldout Failures ({})", r.holdout_failed_trials)?;
        for t in r
            .top_trials
            .iter()
            .filter(|t| t.holdout_status.as_deref() == Some("failed"))
        {
            writeln!(
                out,
                "  rank={} #{:<3} [{}] {}",
                t.rank,
                t.trial_id,
                fmt_params(&t.params),
                t.holdout_error.as_deref().unwrap_or("holdout failed")
            )?;
        }
    }
    writeln!(
        out,
        "\nSharpe methodology: bucket_ms={}, annualization_periods_per_year={:.2}, basis={}, gap_handling={}",
        r.sharpe_methodology.bucket_ms,
        r.sharpe_methodology.annualization_periods_per_year,
        r.sharpe_methodology.basis,
        r.sharpe_methodology.gap_handling
    )?;
    writeln!(
        out,
        "Calmar methodology: annualization_ms_per_year={:.0}, basis={}",
        r.calmar_methodology.annualization_ms_per_year, r.calmar_methodology.basis
    )?;
    out.flush()
}

pub(crate) fn run_opt(
    args: &mut OptArgs,
    bundles: &[velo_command::strategy_bundle::BundleRef],
    stop_flag: Arc<AtomicBool>,
    out: &mut dyn Write,
    workers: &WorkerBudget,
    diagnostics: &mut crate::JobDiagnostics,
) -> Result<u8, JobError> {
    workers.validate_jobs(args.jobs).map_err(InvalidInput)?;
    if let Some(path) = &args.manifest {
        let run = RunFile::load(path).map_err(InvalidInput)?;
        args.strategies.push(run.strategy);
        args.params.extend(run.params);
        args.funding = run.funding;
        args.data_dir = Some(run.data_dir);
        args.market = MarketArgs {
            market_data: run.market_data,
            bars: run.bars,
            bar_source: run.bar_source,
        };
        args.symbols = run.symbols.map(|s| s.join(","));
        args.bind = run.bind;
        args.seed = run.seed;
        args.from = run.from;
        args.to = run.to;
        args.warmup_ms = run.warmup_ms;
        args.latency_ms = run.latency_ms;
        args.sim.queue_position |= run.queue_position;
        if let Some(bal) = run.balance {
            args.balance = bal;
        }
        args.max_order_notional = run.max_order_notional;
        args.max_market_exposure = run.max_market_exposure;
    }
    if args.sim.queue_position && args.data_dir.is_none() {
        return Err(InvalidInput(
            "--queue-position requires a catalog with both L2 and trades".into(),
        ));
    }
    if args.funding == FundingMode::Disabled {
        return Err(InvalidInput(
            "funding=disabled is an unranked experiment, use velo strat bt run".to_owned(),
        ));
    }
    if args.strategies.len() != 1 {
        return Err(InvalidInput("`velo strat bt opt` requires a single --strategy project; multiple --strategy arguments were provided".to_owned()));
    }
    let strategy_path = args.strategies[0].clone();
    let root = strategy_path.canonicalize().map_err(|e| e.to_string())?;
    let reference = bundles
        .iter()
        .find(|b| b.root == root)
        .ok_or_else(|| "missing prepared strategy bundle".to_owned())?;
    let input_path = args
        .data_dir
        .clone()
        .or_else(|| args.parquet.clone())
        .ok_or_else(|| InvalidInput("expected --manifest, --data-dir or --parquet".into()))?;
    if args.data_dir.is_some() {
        if args.bind.is_none() && args.symbols.is_none() {
            return Err(InvalidInput("missing --symbols or --bind".to_owned()));
        }
    } else if !input_path.is_file() {
        return Err(InvalidInput(format!(
            "Input Parquet file not found: {}",
            input_path.display()
        )));
    }
    let windows =
        resolve_windows(args.from, args.to, args.split.as_deref()).map_err(InvalidInput)?;
    let mut grid_memory = workers.memory.reserve(0)?;
    let grid = expand_param_grid(&args.params, args.max_trials, &mut grid_memory)?;
    let chunk_frames = args.chunk_frames.unwrap_or(DEFAULT_CHUNK_FRAMES);
    if chunk_frames == 0 {
        return Err(InvalidInput("chunk-frames must be positive".to_owned()));
    }
    let initial_balance = Money::from_decimal_exact(args.balance, Currency::USDC())
        .map_err(|e| InvalidInput(format!("Invalid --balance: {e}")))?;
    // Validate shared settings once, before any trial can turn an invalid
    // option into a failed strategy report. Each trial still owns its guard.
    let sim_venue = hyperliquid_simulated_venue_spec_with_params(
        initial_balance,
        args.sim.to_sim_params(args.seed, args.latency_ms),
    )
    .map_err(|e| InvalidInput(format!("Failed to configure simulated venue: {e}")))?;
    let risk = risk_config(args.max_order_notional, args.max_market_exposure)?;
    let staged = stage(reference)?;
    let strategy_hash = reference.expected_sha256.clone();
    let strategy_name = reference.name.clone();
    let source = velo_ts_runtime::read_source(staged.source.path())?;
    let start = Instant::now();
    let mut prepared =
        velo_ts_runtime::runtime::PreparedStrategy::compile(staged.source.path(), &source)?;
    let profile = args.profile.then(|| {
        Arc::new(Mutex::new(Profile {
            compile_ns: start.elapsed().as_nanos(),
            ..Default::default()
        }))
    });
    if let Some(p) = profile.clone() {
        prepared = prepared.with_isolate_observer(move |elapsed| {
            let mut p = p.lock().unwrap();
            p.isolates += 1;
            p.isolate_ns += elapsed.as_nanos();
        });
    }
    let ctx = OptContext {
        profile,
        history: JobHistory::new(grid_memory),
        strategy_path: strategy_path.clone(),
        strategy_name,
        prepared,
        staged: Arc::new(staged),
        strategy_hash,
        input_path: input_path.clone(),
        data_dir: args.data_dir.clone(),
        market: args.market.clone(),
        parquet: args.parquet.clone(),
        funding_catalog: args.funding_catalog.clone(),
        symbols: args
            .symbols
            .as_ref()
            .map(|v| v.split(',').map(str::to_owned).collect()),
        bind: args.bind.clone(),
        symbol: args.symbol.clone(),
        balance: args.balance,
        initial_balance,
        latency_ms: args.latency_ms,
        warmup_ms: args.warmup_ms,
        seed: args.seed,
        chunk_frames,
        risk,
        return_bucket_ms: args.return_bucket_ms,
        sim_venue,
        verify_hash: args.sim.verify_hash,
        stop_flag: Arc::clone(&stop_flag),
    };

    #[cfg(windows)]
    let decoded_train = decode_first_window(
        &ctx,
        windows.train,
        workers,
        grid.len() > 1 && args.jobs != Some(1),
    )?;
    #[cfg(not(windows))]
    let decoded_train = decode_window(&ctx, windows.train, workers)?;
    let decoded_val = windows
        .validate
        .map(|w| decode_window(&ctx, w, workers))
        .transpose()?;
    let instances = decoded_train
        .dataset
        .as_ref()
        .map_or(1, |ds| ds.bindings.len());
    let lane = lane_bytes(instances, chunk_frames, reference.extended);
    let total = grid.len();
    let results: Vec<Mutex<Option<TrialReport>>> = (0..total).map(|_| Mutex::new(None)).collect();
    let next_idx = AtomicUsize::new(0);
    let lanes_start = Instant::now();
    let Some(jobs) = workers.run_lanes(args.jobs, total, lane, &stop_flag, || {
        loop {
            if ctx.stop_flag.load(AtomicOrdering::Acquire) || ctx.history.check().is_err() {
                break;
            }
            let idx = next_idx.fetch_add(1, AtomicOrdering::Relaxed);
            if idx >= total {
                break;
            }
            let (params, trial_id) = (&grid[idx], idx + 1);
            let mk = |status: &str, error, train, validate| TrialReport {
                rank: 0,
                trial_id,
                params: params.clone(),
                status: status.to_owned(),
                error,
                train,
                validate,
                holdout: None,
                holdout_status: None,
                holdout_error: None,
            };
            let report = match run_in_memory_window(&ctx, &decoded_train, params, trial_id) {
                Ok(tm) => match decoded_val.as_ref() {
                    Some(vd) => match run_in_memory_window(&ctx, vd, params, trial_id) {
                        Ok(vm) => mk("completed", None, Some(tm), Some(vm)),
                        Err(e) => mk(
                            "failed",
                            Some(format!("validate window failed: {e}")),
                            Some(tm),
                            None,
                        ),
                    },
                    None => mk("completed", None, Some(tm), None),
                },
                Err(e) => mk("failed", Some(e), None, None),
            };
            *results[idx].lock().unwrap() = Some(report);
        }
    })?
    else {
        return Ok(130);
    };
    if stop_flag.load(AtomicOrdering::Acquire) {
        return Ok(130);
    }

    if let Some(p) = &ctx.profile {
        p.lock().unwrap().lanes_ns += lanes_start.elapsed().as_nanos();
    }
    // All train/validate workers are joined. Unpin these before loading holdout.
    drop((decoded_train, decoded_val));
    ctx.history.check()?;
    let mut trials: Vec<TrialReport> = results
        .into_iter()
        .enumerate()
        .map(|(i, slot)| {
            slot.into_inner().unwrap().unwrap_or_else(|| TrialReport {
                rank: 0,
                trial_id: i + 1,
                params: grid[i].clone(),
                status: "failed".to_owned(),
                error: Some("cancelled".to_owned()),
                train: None,
                validate: None,
                holdout: None,
                holdout_status: None,
                holdout_error: None,
            })
        })
        .collect();
    let use_validate = windows.validate.is_some();
    rank_trials(&mut trials, args.metric, use_validate);
    let top_indices: Vec<usize> = trials
        .iter()
        .enumerate()
        .filter(|(_, t)| t.status == "completed")
        .take(args.top)
        .map(|(i, _)| i)
        .collect();

    if let Some(hw) = windows.holdout
        && !top_indices.is_empty()
    {
        match decode_window(&ctx, hw, workers) {
            Ok(decoded_h) => {
                let count = top_indices.len();
                let params_list: Vec<_> = top_indices
                    .iter()
                    .map(|&i| (trials[i].trial_id, trials[i].params.clone()))
                    .collect();
                let outcomes: Vec<Mutex<Option<Result<WindowMetrics, String>>>> =
                    (0..count).map(|_| Mutex::new(None)).collect();
                let next_pos = AtomicUsize::new(0);
                let lanes_start = Instant::now();
                let completed =
                    workers.run_lanes(args.jobs, count.min(jobs), lane, &stop_flag, || {
                        loop {
                            if ctx.stop_flag.load(AtomicOrdering::Acquire)
                                || ctx.history.check().is_err()
                            {
                                break;
                            }
                            let pos = next_pos.fetch_add(1, AtomicOrdering::Relaxed);
                            if pos >= count {
                                break;
                            }
                            let (id, params) = &params_list[pos];
                            *outcomes[pos].lock().unwrap() =
                                Some(run_in_memory_window(&ctx, &decoded_h, params, *id));
                        }
                    })?;
                if let Some(p) = &ctx.profile {
                    p.lock().unwrap().lanes_ns += lanes_start.elapsed().as_nanos();
                }
                if completed.is_none() {
                    return Ok(130);
                }
                for (pos, &ti) in top_indices.iter().enumerate() {
                    if let Some(res) = outcomes[pos].lock().unwrap().take() {
                        match res {
                            Ok(m) => {
                                trials[ti].holdout = Some(m);
                                trials[ti].holdout_status = Some("completed".to_owned());
                                trials[ti].holdout_error = None;
                            }
                            Err(e) => {
                                trials[ti].holdout = None;
                                trials[ti].holdout_status = Some("failed".to_owned());
                                trials[ti].holdout_error = Some(e);
                            }
                        }
                    }
                }
            }
            Err(e) => {
                for &ti in &top_indices {
                    trials[ti].holdout = None;
                    trials[ti].holdout_status = Some("failed".to_owned());
                    trials[ti].holdout_error = Some(e.to_string());
                }
            }
        }
    }
    if stop_flag.load(AtomicOrdering::Acquire) {
        return Ok(130);
    }

    ctx.history.check()?;
    let completed_trials = trials.iter().filter(|t| t.status == "completed").count();
    let failed_trials = trials.len() - completed_trials;
    let top_trials: Vec<_> = top_indices.iter().map(|&i| &trials[i]).collect();
    let holdout_trials = if windows.holdout.is_some() {
        top_trials.len()
    } else {
        0
    };
    let holdout_completed_trials = top_trials
        .iter()
        .filter(|t| t.holdout_status.as_deref() == Some("completed"))
        .count();
    let holdout_failed_trials = top_trials
        .iter()
        .filter(|t| t.holdout_status.as_deref() == Some("failed"))
        .count();
    let (status, exit_code) = if completed_trials == 0 {
        ("failed", 1)
    } else if holdout_failed_trials > 0 && holdout_completed_trials == 0 {
        ("holdout_failed", 1)
    } else if holdout_failed_trials > 0 {
        ("completed_with_holdout_failures", 1)
    } else {
        ("completed", 0)
    };

    let report = OptReport {
        profile: ctx.profile.as_ref().map(|p| p.lock().unwrap().clone()),
        status: status.to_owned(),
        tier: if reference.extended {
            "extended"
        } else {
            "standard"
        },
        bundle_sha256: reference.expected_sha256.clone(),
        strategy: strategy_path.display().to_string(),
        parquet: input_path.display().to_string(),
        metric: args.metric.as_str().to_owned(),
        selection_window: if use_validate { "validate" } else { "full" }.to_owned(),
        jobs,
        top: args.top,
        total_trials: trials.len(),
        completed_trials,
        failed_trials,
        holdout_trials,
        holdout_completed_trials,
        holdout_failed_trials,
        windows,
        sharpe_methodology: SharpeMethodology {
            bucket_ms: args.return_bucket_ms,
            annualization_periods_per_year: YEAR_MS / (args.return_bucket_ms as f64),
            basis: SHARPE_BASIS.to_owned(),
            gap_handling: SHARPE_GAP_HANDLING.to_owned(),
        },
        calmar_methodology: CalmarMethodology {
            annualization_ms_per_year: YEAR_MS,
            basis: CALMAR_BASIS.to_owned(),
        },
        trials: &trials,
        top_trials,
    };
    if args.export_json.is_some() || args.report_dir.is_some() {
        diagnostics.spool(velo_command::jobs::StreamKind::AnalyticsJson, |writer| {
            serde_json::to_writer(&mut *writer, &report)?;
            writeln!(writer)
        })?;
    }
    if args.json {
        serde_json::to_writer(&mut *out, &report).map_err(|e| e.to_string())?;
        writeln!(out).map_err(|e| e.to_string())?;
        out.flush().map_err(|e| e.to_string())?;
    } else {
        write_human_report(out, &report).map_err(|e| e.to_string())?;
    }
    Ok(exit_code)
}

#[cfg(test)]
mod isolation;

#[cfg(test)]
mod tests {
    #[test]
    fn explicit_host_limit_also_bounds_window_cache() {
        use crate::budget::MIB;
        let pool = WorkerBudget::for_host_with_memory_limit_mib(1, Some(64));
        assert_eq!(pool.memory.free(), 64 * MIB);
        assert_eq!(pool.memory.cache_limit(), 16 * MIB);
        let _lease = pool.memory.reserve(64 * MIB).unwrap();
        assert!(
            pool.memory
                .reserve(1)
                .err()
                .unwrap()
                .starts_with("Backtest host memory budget exceeded")
        );
    }

    use super::*;

    #[test]
    fn opt_manifest_rejects_explicit_defaults_and_requires_a_search_axis() {
        use clap::{Parser, error::ErrorKind};
        #[derive(Parser, Debug)]
        struct Opt {
            #[command(flatten)]
            args: OptArgs,
        }
        let base = ["opt", "--manifest", "run.json"];
        let missing = Opt::try_parse_from(base).unwrap_err();
        assert_eq!(missing.kind(), ErrorKind::MissingRequiredArgument);
        assert!(missing.to_string().contains("--param <KEY=SPEC>"));

        let parse = |extra: &[&str]| {
            Opt::try_parse_from(
                base.into_iter()
                    .chain(["--param", "bias=1,2"])
                    .chain(extra.iter().copied()),
            )
        };
        let args = parse(&[]).unwrap().args;
        assert_eq!((args.latency_ms, args.seed, args.warmup_ms), (0, 0, 0));
        assert_eq!(args.balance, Decimal::from(10_000));
        assert_eq!(args.funding, FundingMode::Required);
        assert_eq!(
            args.market.bar_source,
            velo_command::manifest::BarSource::Auto
        );
        for (flag, default) in [
            ("--latency-ms", "0"),
            ("--seed", "0"),
            ("--warmup-ms", "0"),
            ("--balance", "10000"),
            ("--funding", "required"),
            ("--bar-source", "auto"),
        ] {
            let err = parse(&[flag, default]).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ArgumentConflict, "{flag}: {err}");
            let text = err.to_string();
            let reason = text.lines().next().unwrap();
            assert!(
                reason.contains("--manifest") && reason.contains(flag),
                "{text}"
            );
        }
    }

    #[test]
    fn run_opt_merges_manifest_parameters_with_unique_cli_axes() {
        use serde_json::{Value, json};
        use sha2::{Digest, Sha256};
        use std::fs;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let book = include_bytes!("../../tests/fixtures/opt_l2.parquet");
        let mut catalog: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/short-funding/catalog.json"
        ))
        .unwrap();
        catalog["instruments"][0]["shards"].as_array_mut().unwrap().push(json!({
            "source":"l2_book", "from":1704083260000_u64, "to":1704085200000_u64,
            "time_unit":"ms", "path":"book.parquet", "sha256":format!("{:x}", Sha256::digest(book))
        }));
        fs::write(root.join("book.parquet"), book).unwrap();
        fs::write(
            root.join("BTC-funding.json"),
            include_bytes!("../../tests/fixtures/short-funding/BTC-funding.json"),
        )
        .unwrap();
        fs::write(root.join("catalog.json"), catalog.to_string()).unwrap();
        velo_command::test_project::write_test_strategy_project(root.join("opt"), r#"export default {
            params: { bias: { type: "integer", default: 0 }, period: { type: "integer", default: 1 } },
            on_quote() {}
        }"#).unwrap();
        fs::write(
            root.join("run.json"),
            json!({
                "version":1, "strategy":"opt", "symbols":["BTC"], "data_dir":".",
                "from":1704083260000_u64, "to":1704083267000_u64, "seed":9, "latency_ms":3,
                "params":["period=3"]
            })
            .to_string(),
        )
        .unwrap();
        let pool = WorkerBudget::for_host(1);
        let run = |axes: &[&str]| {
            let mut out = Vec::new();
            let code = crate::execute(
                ["opt", "--manifest", "run.json", "--jobs", "1", "--json"]
                    .into_iter()
                    .chain(axes.iter().copied())
                    .map(String::from)
                    .collect(),
                root,
                Arc::default(),
                &mut out,
                &mut io::sink(),
                &pool,
                &mut Default::default(),
            )?;
            let report: Value = serde_json::from_slice(&out).unwrap();
            assert_eq!(code, 0, "{report}");
            Ok::<_, JobError>(report)
        };
        assert_eq!(
            run(&["--param", "period=1,2"]).unwrap_err().to_string(),
            "Duplicate --param key 'period'"
        );
        assert_eq!(
            run(&["--param", "bias=1", "--param", "bias=2"])
                .unwrap_err()
                .to_string(),
            "Duplicate --param key 'bias'"
        );
        let report = run(&["--param", "bias=1,2"]).unwrap();
        assert_eq!(report["completed_trials"], 2, "{report}");
        for (i, bias) in ["1", "2"].into_iter().enumerate() {
            let trial = &report["trials"][i];
            assert_eq!(trial["params"], json!({"bias":bias, "period":"3"}));
            assert_eq!(trial["train"]["manifest"]["seed"], 9);
            assert_eq!(trial["train"]["manifest"]["latency_ms"], 3);
        }
    }

    #[test]
    fn malformed_or_excessive_grids_are_usage_errors() {
        let pool = HostMemory::new(1024 * 1024);
        for (entries, limit) in [
            ("", 1),
            ("x=1", 0),
            ("oops", 1),
            ("=1", 1),
            ("x=", 1),
            ("x=1 x=2", 1),
            ("x=1,,3", 3),
            ("x=1..2", 2),
            ("x=1..2:1:1", 2),
            ("x=a..2:1", 2),
            ("x=1..2:0", 2),
            ("x=2..1:1", 2),
            ("x=1,2,3", 2),
            ("x=1..5:1", 2),
            ("x=1,2 y=1,2", 3),
            (
                "x=9..9.000000000000000000000000001:0.0000000000000000000000000001",
                100,
            ),
        ] {
            let entries: Vec<_> = entries.split_whitespace().map(str::to_owned).collect();
            let mut memory = pool.reserve(0).unwrap();
            let error = expand_param_grid(&entries, limit, &mut memory).unwrap_err();
            assert_eq!(error.exit_code(), 2, "{entries:?}: {error}");
        }
    }

    #[test]
    fn budget_rejects_an_oversized_cartesian_product_before_grid_allocation() {
        let pool = HostMemory::new(1024 * 1024);
        let mut memory = pool.reserve(0).unwrap();
        let result = expand_param_grid(
            &["x=1..100:1".into(), "y=1..100:1".into()],
            10_000,
            &mut memory,
        );
        let err = result.unwrap_err();
        assert_eq!(err.exit_code(), 1);
        assert!(err.to_string().contains("memory budget"));
        drop(memory);
        assert_eq!(pool.free(), 1024 * 1024);
    }

    #[test]
    fn run_and_opt_share_host_capacity_and_roll_back_failed_admissions() {
        let small = WorkerBudget::new(2, 2, HostMemory::new(1));
        assert_eq!(small.job_slots(), 1);
        let pool = WorkerBudget::new(12, 2, HostMemory::new(300));
        assert_eq!(pool.job_slots(), 2);
        let stop = AtomicBool::new(false);
        let run = pool.run_engine(100, &stop).unwrap().unwrap();
        assert!(pool.engines(Some(3), 8, 100, &stop).is_err());
        assert!(pool.engines(None, 8, usize::MAX, &stop).is_err());
        assert_eq!(pool.lanes.available_permits(), 10);
        assert_eq!(pool.memory.free(), 200);
        let (cpu, opt) = pool.engines(None, 8, 100, &stop).unwrap().unwrap();
        assert_eq!(cpu.num_permits(), 2);
        assert_eq!(pool.memory.free(), 0);
        drop((cpu, opt, run));
        assert_eq!(pool.lanes.available_permits(), 11);
        assert_eq!(pool.memory.free(), 300);
    }

    #[test]
    fn holdout_decoder_reuses_training_capacity_and_readmits_only_top_trials() {
        let lane = lane_bytes(1, DEFAULT_CHUNK_FRAMES, false);
        let pool = WorkerBudget::new(12, 2, HostMemory::new(2 * lane));
        let stop = AtomicBool::new(false);
        let train = pool
            .run_lanes(None, 8, lane, &stop, || {
                assert_eq!(pool.memory.free(), 0);
            })
            .unwrap();
        assert_eq!(train, Some(2));
        assert_eq!(pool.lanes.available_permits(), 11);
        let decoder = pool.memory.decoder(DEFAULT_CHUNK_FRAMES, 1).unwrap();
        drop(decoder);
        let holdout = pool
            .run_lanes(Some(2), 1, lane, &stop, || {
                assert_eq!(pool.memory.free(), lane);
            })
            .unwrap();
        assert_eq!(holdout, Some(1));
        assert_eq!(pool.memory.free(), 2 * lane);
    }

    #[test]
    fn invalid_job_count_is_rejected_before_reading_strategy_or_market_data() {
        let pool = WorkerBudget::new(2, 2, HostMemory::new(1));
        let err = crate::execute_prepared(
            [
                "opt",
                "--strategy",
                "missing",
                "--param",
                "x=1",
                "--jobs",
                "2",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            (std::path::Path::new("."), &[]),
            Arc::new(AtomicBool::new(false)),
            &mut io::sink(),
            &mut io::sink(),
            &pool,
            &mut Default::default(),
        )
        .unwrap_err();
        assert_eq!(err.exit_code(), 2);
        assert_eq!(err.to_string(), "--jobs must be between 1 and 1");
    }

    #[test]
    fn session_reservation_survives_disconnect_and_oversized_queue_is_rejected() {
        let request = velo_command::jobs::JobRequest {
            bundles: vec![],
            args: vec!["run".into()],
            cwd: PathBuf::new(),
            server_instance_id: "test".into(),
            session_id: "test".into(),
            request_id: 1,
        };
        let limit = 10 * crate::budget::MIB;
        let pool = WorkerBudget::new(12, 2, HostMemory::new(limit));
        assert!(pool.reserve_session(&request, usize::MAX).is_err());
        let socket = Arc::new(pool.reserve_session(&request, 8).unwrap());
        let worker = socket.clone();
        drop(socket);
        assert!(pool.reserve_session(&request, 8).is_err());
        drop(worker);
        assert_eq!(pool.memory.free(), limit);
    }

    #[test]
    fn optimizer_shares_spare_workers_and_releases_on_cancel() {
        let pool = WorkerBudget::new(12, 2, HostMemory::new(1024));
        let stop = AtomicBool::new(false);
        let stopped = || stop.load(AtomicOrdering::Acquire);
        let a = pool.lease(None, 20, stopped).unwrap().unwrap();
        assert_eq!(a.num_permits(), 10);
        let b = pool.lease(None, 10, stopped).unwrap().unwrap();
        assert_eq!(b.num_permits(), 1);
        assert!(pool.lease(Some(12), 20, stopped).is_err());
        stop.store(true, AtomicOrdering::Release);
        assert!(pool.lease(Some(2), 20, stopped).unwrap().is_none());
        drop(a);
        stop.store(false, AtomicOrdering::Release);
        let c = pool.lease(None, 3, stopped).unwrap().unwrap();
        assert_eq!(c.num_permits(), 3);
        assert_eq!(
            pool.lease(None, 20, stopped)
                .unwrap()
                .unwrap()
                .num_permits(),
            7
        );
    }

    #[test]
    fn explicit_jobs_can_borrow_idle_slots_but_never_the_realtime_core() {
        for (cpus, ceiling) in [(1, 1), (2, 1), (3, 2), (4, 3), (12, 11), (64, 31)] {
            let pool = WorkerBudget::new(cpus, 2, HostMemory::new(1024));
            assert_eq!(pool.job_slots(), ceiling.min(2));
            assert_eq!(pool.ceiling, ceiling);
            assert!(pool.validate_jobs(Some(0)).is_err());
            assert!(pool.validate_jobs(Some(ceiling + 1)).is_err());
            let all = pool.lease(Some(ceiling), 40, || false).unwrap().unwrap();
            assert_eq!(all.num_permits(), ceiling);
            assert_eq!(pool.lanes.available_permits(), 0);
        }
    }

    #[test]
    fn capped_pool_reserves_one_lane_for_a_later_run_or_opt() {
        let limit = 8192 * crate::budget::MIB;
        let lane = lane_bytes(1, DEFAULT_CHUNK_FRAMES, false);
        let stop = AtomicBool::new(false);
        let pools = [32, 33, 64].map(|cpus| WorkerBudget::new(cpus, 2, HostMemory::new(limit)));
        let first = pools
            .each_ref()
            .map(|pool| pool.engines(None, 40, lane, &stop).unwrap().unwrap());
        // Measure all three hosts before a failed reservation can block a later job.
        let widths = first.each_ref().map(|(cpu, _)| cpu.num_permits());
        assert_eq!(widths, [30; 3], "automatic lanes on 32, 33 and 64 CPUs");

        for (pool, first) in pools.iter().zip(first) {
            let check = |used| {
                assert_eq!(pool.lanes.available_permits(), 31 - used);
                assert_eq!(pool.memory.free(), limit - used * lane);
            };
            check(30);
            let run = pool.run_engine(lane, &stop).unwrap().unwrap();
            assert_eq!(run.0.num_permits(), 1);
            check(31);
            drop(run);
            check(30);
            let second = pool.engines(None, 40, lane, &stop).unwrap().unwrap();
            assert_eq!(second.0.num_permits(), 1);
            check(31);
            drop(second);
            check(30);
            drop(first);
            check(0);

            assert!(pool.validate_jobs(Some(32)).is_err());
            let all = pool.engines(Some(31), 40, lane, &stop).unwrap().unwrap();
            assert_eq!(all.0.num_permits(), 31);
            check(31);
            // Cancel only after the first failed attempt, without a timing deadline.
            let mut polls = 0;
            let waiting = pool
                .lease(None, 40, || {
                    polls += 1;
                    polls == 2
                })
                .unwrap();
            assert!(waiting.is_none());
            assert_eq!(polls, 2);
            check(31);
            drop(all);
            check(0);
        }
    }

    #[test]
    fn three_cpus_leave_one_lane_for_a_later_automatic_job() {
        let pool = WorkerBudget::new(3, 2, HostMemory::new(300));
        let stop = AtomicBool::new(false);
        let first = pool.engines(None, 20, 100, &stop).unwrap().unwrap();
        assert_eq!(first.0.num_permits(), 1);
        let second = pool.engines(None, 20, 100, &stop).unwrap().unwrap();
        assert_eq!(second.0.num_permits(), 1);
        assert_eq!(pool.lanes.available_permits(), 0);
        assert_eq!(pool.memory.free(), 100);
        drop((first, second));
        assert_eq!(pool.lanes.available_permits(), 2);
    }

    #[test]
    fn run_blocks_two_lane_opt_without_a_partial_lease_and_waiters_can_cancel() {
        let pool = WorkerBudget::new(3, 2, HostMemory::new(300));
        let stop = AtomicBool::new(false);
        let run = pool.run_engine(100, &stop).unwrap().unwrap();
        // Cancel on the second poll, after a failed acquisition, without a timer race.
        let cancel_wait = |jobs, available| {
            let mut polls = 0;
            let lease = pool
                .lease(jobs, 8, || {
                    polls += 1;
                    assert_eq!(pool.lanes.available_permits(), available);
                    polls == 2
                })
                .unwrap();
            assert!(lease.is_none());
            assert_eq!(polls, 2);
        };
        cancel_wait(Some(2), 1);
        assert_eq!(pool.memory.free(), 200);
        drop(run);
        let opt = pool.engines(Some(2), 8, 100, &stop).unwrap().unwrap();
        assert_eq!(opt.0.num_permits(), 2);
        cancel_wait(None, 0);
        cancel_wait(Some(1), 0);
        assert_eq!(pool.memory.free(), 100);
        drop(opt);
        assert_eq!(pool.lanes.available_permits(), 2);
        assert_eq!(pool.memory.free(), 300);
    }
    fn mk_metrics(
        pnl: &str,
        ret: &str,
        dd: &str,
        sharpe: Option<f64>,
        calmar: Option<f64>,
    ) -> WindowMetrics {
        WindowMetrics {
            manifest: None,
            ledger: None,
            attribution: None,
            net_pnl: Decimal::from_str_exact(pnl).unwrap(),
            return_pct: Decimal::from_str_exact(ret).unwrap(),
            annualized_return_pct: None,
            fees: Decimal::ZERO,
            funding_cashflow: Decimal::ZERO,
            max_drawdown: Decimal::from_str_exact(dd).unwrap(),
            max_drawdown_pct: Decimal::ZERO,
            trades: 1,
            frames: 10,
            sample_count: 2,
            sharpe,
            sharpe_unavailable_reason: None,
            calmar,
        }
    }
    fn mk_trial(
        trial_id: usize,
        params: &[(&str, &str)],
        status: &str,
        train: Option<WindowMetrics>,
    ) -> TrialReport {
        TrialReport {
            rank: 0,
            trial_id,
            params: params
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            status: status.to_owned(),
            error: (status != "completed").then(|| "fault".to_owned()),
            train,
            validate: None,
            holdout: None,
            holdout_status: None,
            holdout_error: None,
        }
    }
    #[test]
    fn exact_decimal_grid_split_and_ranking_work() {
        let mut memory = HostMemory::new(1024 * 1024).reserve(0).unwrap();
        let grid =
            expand_param_grid(&["spread=0.01..0.05:0.01".to_owned()], 100, &mut memory).unwrap();
        assert_eq!(
            grid.iter()
                .map(|m| m["spread"].as_str())
                .collect::<Vec<_>>(),
            vec!["0.01", "0.02", "0.03", "0.04", "0.05"]
        );
        assert!(
            expand_param_grid(
                &["p=9..9.000000000000000000000000001:0.0000000000000000000000000001".to_owned()],
                100,
                &mut memory,
            )
            .is_err()
        );
        let w3 = resolve_windows(Some(1000), Some(2000), Some("60/20/20")).unwrap();
        assert_eq!(
            (w3.train, w3.validate, w3.holdout),
            (
                TimeWindow {
                    from_ms: 1000,
                    to_ms: 1600
                },
                Some(TimeWindow {
                    from_ms: 1600,
                    to_ms: 1800
                }),
                Some(TimeWindow {
                    from_ms: 1800,
                    to_ms: 2000
                })
            )
        );
        let mut trials = vec![
            mk_trial(1, &[("k", "b")], "failed", None),
            mk_trial(
                2,
                &[("k", "c")],
                "completed",
                Some(mk_metrics("50", "5", "10", None, None)),
            ),
            mk_trial(
                3,
                &[("k", "d")],
                "completed",
                Some(mk_metrics("100", "10", "20", Some(1.5), Some(0.5))),
            ),
            mk_trial(
                4,
                &[("k", "a")],
                "completed",
                Some(mk_metrics("100", "10", "10", Some(1.5), Some(1.0))),
            ),
            mk_trial(
                5,
                &[("k", "e")],
                "completed",
                Some(mk_metrics("20", "2", "5", Some(2.0), Some(0.4))),
            ),
        ];
        rank_trials(&mut trials, OptMetric::Sharpe, false);
        assert_eq!(
            trials.iter().map(|t| t.trial_id).collect::<Vec<_>>(),
            vec![5, 4, 3, 2, 1]
        );
    }
}
