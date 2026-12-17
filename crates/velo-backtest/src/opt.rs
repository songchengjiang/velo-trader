//! In-process shared-memory parallel parameter optimizer (`velo bt opt ...`).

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
};

use crate::replay_source::hyperliquid_simulated_venue_spec_with_params;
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
    backtest_host::{
        BacktestDataBatch, BacktestDataSource, BacktestHostHandle, BacktestReturnStats,
        BacktestRunConfig, BacktestRunMode, InMemoryDataSource, MountedBacktestStrategy,
        MountedHandler, funding::FundingPlan, validate_historical_instrument,
    },
    bridge::BridgeTelemetry,
    risk_guard::VeloRiskGuard,
    strategy_staging::{StagedStrategy, stage_strategy_file},
};
use velo_replay::{Catalog, DEFAULT_CHUNK_FRAMES, StreamingDataBatcher, run::Dataset};
use velo_ts_runtime::RuntimeGuardConfig;
use velo_venues_core::{SimExecutionParams, default_decoder_for_venue};

use crate::{
    backtest_cli::{SimArgs, positive_decimal},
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
    #[arg(long, conflicts_with = "manifest", default_value = "required")]
    pub funding: FundingMode,
    #[arg(long, value_name = "PATH")]
    pub parquet: Option<PathBuf>,
    #[arg(long, value_name = "DIR", requires = "parquet", conflicts_with_all = ["data_dir", "manifest"])]
    pub funding_catalog: Option<PathBuf>,
    #[arg(long, conflicts_with_all = ["parquet", "symbol"])]
    pub data_dir: Option<PathBuf>,
    #[arg(long, requires = "data_dir", conflicts_with = "bind")]
    pub symbols: Option<String>,
    #[arg(long, requires = "data_dir")]
    pub bind: Option<String>,
    #[arg(long, conflicts_with_all = ["parquet","symbol","data_dir","symbols","bind","from","to","strategies","balance","latency_ms","indicators","max_order_notional","max_market_exposure","seed","warmup_ms"])]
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
    #[arg(long, value_name = "DIR")]
    pub indicators: Option<PathBuf>,
    #[arg(long = "max-order-notional", value_parser = positive_decimal, value_name = "DECIMAL")]
    pub max_order_notional: Option<Decimal>,
    #[arg(long = "max-market-exposure", value_parser = positive_decimal, value_name = "DECIMAL")]
    pub max_market_exposure: Option<Decimal>,
    #[arg(
        long = "strategy",
        required_unless_present = "manifest",
        value_name = "FILE"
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
/// Each admitted run/opt already has one worker. Only surplus lanes are shared.
/// Never wait on the IPC runtime, or acquire a partial set while waiting for more.
pub struct WorkerBudget {
    surplus: tokio::sync::Semaphore,
    ceiling: usize,
}

impl WorkerBudget {
    pub fn for_host(max_jobs: usize) -> Self {
        let cpus = thread::available_parallelism().map_or(2, usize::from);
        // Reserve one logical CPU for realtime work where possible.
        Self::new(cpus.saturating_sub(max_jobs + 1).min(30))
    }
    fn new(extra: usize) -> Self {
        Self {
            surplus: tokio::sync::Semaphore::new(extra),
            ceiling: extra + 1,
        }
    }
    fn lease(
        &self,
        requested: Option<usize>,
        trials: usize,
        stop: &AtomicBool,
    ) -> Result<Option<tokio::sync::SemaphorePermit<'_>>, String> {
        if requested.is_some_and(|n| n == 0 || n > self.ceiling) {
            return Err(format!("--jobs must be between 1 and {}", self.ceiling));
        }
        while !stop.load(AtomicOrdering::Acquire) {
            let lanes = requested
                .unwrap_or_else(|| self.surplus.available_permits() + 1)
                .min(trials.max(1));
            if let Ok(lease) = self.surplus.try_acquire_many((lanes - 1) as u32) {
                return Ok(Some(lease));
            }
            thread::sleep(std::time::Duration::from_millis(10));
        }
        Ok(None)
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
) -> Result<Vec<String>, String> {
    let (start, end, step) = (norm_decimal(start), norm_decimal(end), norm_decimal(step));
    if start == end || exact_span_lt_step(start, end, step) {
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
        scale_i(start, "start")?,
        scale_i(end, "end")?,
        scale_i(step, "step")?,
    );
    if step_i <= 0 {
        return Err(format!("Invalid range for '{key}': step must be positive"));
    }
    let step_u = u128::try_from(step_i).expect("positive step_i");
    let mut values = Vec::new();
    loop {
        let (mut m, mut sc) = (cur, scale);
        while m != 0 && sc > 0 && m % 10 == 0 {
            m /= 10;
            sc -= 1;
        }
        let dec = Decimal::try_from_i128_with_scale(m, sc)
            .map(norm_decimal)
            .map_err(|_| format!("Invalid range for '{key}': precision loss"))?;
        values.push(dec.to_string());
        if values.len() > max_trials {
            return Err(format!(
                "Parameter grid for '{key}' exceeds --max-trials ({max_trials})"
            ));
        }
        if end_i.abs_diff(cur) < step_u {
            break;
        }
        cur = cur
            .checked_add(step_i)
            .ok_or_else(|| format!("Range arithmetic overflow for '{key}'"))?;
    }
    Ok(values)
}

pub fn expand_param_grid(
    entries: &[String],
    max_trials: usize,
) -> Result<Vec<BTreeMap<String, String>>, String> {
    if entries.is_empty() {
        return Err("At least one --param KEY=SPEC argument is required".to_owned());
    }
    if max_trials == 0 {
        return Err("--max-trials must be at least 1".to_owned());
    }
    let mut axes: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for entry in entries {
        let Some((key, spec)) = entry.split_once('=') else {
            return Err(format!("Invalid --param {entry:?}: expected KEY=SPEC"));
        };
        if key.is_empty() || spec.is_empty() {
            return Err(format!("Invalid --param {entry:?}: empty key or spec"));
        }
        if axes.contains_key(key) {
            return Err(format!("Duplicate --param key '{key}'"));
        }
        let values = if spec.contains(',') {
            let mut items = Vec::new();
            for item in spec.split(',') {
                if item.is_empty() {
                    return Err(format!("Invalid --param '{key}={spec}': empty enum item"));
                }
                items.push(item.to_owned());
                if items.len() > max_trials {
                    return Err(format!(
                        "Parameter '{key}' exceeds --max-trials ({max_trials})"
                    ));
                }
            }
            items
        } else if let Some((s, rest)) = spec.split_once("..") {
            let Some((e, st)) = rest.split_once(':') else {
                return Err(format!(
                    "Invalid range --param '{key}={spec}': expected START..END:STEP"
                ));
            };
            if rest.contains("..") || st.contains(':') {
                return Err(format!(
                    "Invalid range --param '{key}={spec}': expected START..END:STEP"
                ));
            }
            let (start, end, step) = (
                parse_exact_decimal(s)?,
                parse_exact_decimal(e)?,
                parse_exact_decimal(st)?,
            );
            if step <= Decimal::ZERO {
                return Err(format!("Invalid range for '{key}': step must be positive"));
            }
            if start > end {
                return Err(format!(
                    "Invalid range for '{key}': start ({start}) must be <= end ({end})"
                ));
            }
            expand_decimal_range(key, start, end, step, max_trials)?
        } else {
            vec![spec.to_owned()]
        };
        axes.insert(key.to_owned(), values);
    }
    let mut total = 1usize;
    for (k, v) in &axes {
        total = total.checked_mul(v.len()).ok_or_else(|| {
            format!("Parameter grid overflows at '{k}' (exceeds --max-trials {max_trials})")
        })?;
        if total > max_trials {
            return Err(format!(
                "Parameter grid has {total} trials, exceeding --max-trials ({max_trials})"
            ));
        }
    }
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
    let init_bal = summary
        .initial_balance
        .map(|m| m.as_decimal())
        .unwrap_or(fallback_bal);
    let net_pnl = match (summary.final_equity, summary.initial_balance) {
        (Some(eq), Some(init)) => norm_decimal(eq.as_decimal() - init.as_decimal()),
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OptReport {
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
    pub trials: Vec<TrialReport>,
    pub top_trials: Vec<TrialReport>,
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

struct OptContext {
    strategy_path: PathBuf,
    strategy_name: String,
    staged: Arc<StagedStrategy>,
    prepared: velo_ts_runtime::runtime::PreparedStrategy,
    strategy_hash: String,
    input_path: PathBuf,
    data_dir: Option<PathBuf>,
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
    max_order_notional: Option<Decimal>,
    max_market_exposure: Option<Decimal>,
    return_bucket_ms: u64,
    sim_params: SimExecutionParams,
    verify_hash: bool,
    stop_flag: Arc<AtomicBool>,
}

struct DecodedWindow {
    window: TimeWindow,
    source: InMemoryDataSource,
    dataset: Option<Dataset>,
    funding_manifest: Option<serde_json::Value>,
    total_frames: u64,
}

fn decode_window(ctx: &OptContext, window: TimeWindow) -> Result<DecodedWindow, String> {
    if let Some(dir) = &ctx.data_dir {
        let run = RunFile {
            funding: FundingMode::Required,
            version: 1,
            data_dir: dir.clone(),
            strategy: ctx.strategy_path.clone(),
            symbols: ctx.symbols.clone(),
            bind: ctx.bind.clone(),
            from: Some(window.from_ms),
            to: Some(window.to_ms),
            warmup_ms: ctx.warmup_ms,
            latency_ms: ctx.latency_ms,
            seed: ctx.seed,
            balance: Some(ctx.balance),
            max_order_notional: ctx.max_order_notional,
            max_market_exposure: ctx.max_market_exposure,
            indicators: None,
            params: Vec::new(),
        };
        let ds = Dataset::load_with_options(dir, Some(&run), ctx.verify_hash)
            .map_err(|e| e.to_string())?;
        let (warmup, active) = ds
            .decode_all_batches(ctx.chunk_frames)
            .map_err(|e| e.to_string())?;
        let total_frames = active.iter().map(|b| b.frames).sum();
        let funding = ds.funding().map_err(|e| e.to_string())?;
        let ds_check = ds.clone();
        let source = InMemoryDataSource {
            instruments: ds.instruments.clone(),
            warmup_batches: Arc::new(warmup),
            batches: Arc::new(active),
            funding,
            binding_ids: ds.binding_ids(),
            record_ledger: true,
            validator: Some(Arc::new(move |sub| ds_check.check_inputs(sub))),
        };
        Ok(DecodedWindow {
            window,
            source,
            dataset: Some(ds),
            funding_manifest: None,
            total_frames,
        })
    } else {
        let parquet = ctx.parquet.as_ref().ok_or("missing --parquet")?;
        let sim_venue = hyperliquid_simulated_venue_spec_with_params(
            ctx.initial_balance,
            ctx.sim_params.clone(),
        )
        .map_err(|e| format!("Failed to configure simulated venue: {e}"))?;
        let decoder = default_decoder_for_venue(sim_venue.venue)
            .map_err(|e| format!("Failed to initialize historical decoder: {e}"))?;
        let instrument = decoder.instrument().clone();
        if let Some(sym) = ctx.symbol.as_deref() {
            validate_historical_instrument(&instrument, sym).map_err(|e| e.to_string())?;
        }
        let active = crate::window_cache::read(
            parquet,
            window,
            instrument.id(),
            ctx.chunk_frames,
            |reader| {
                let mut batcher =
                    StreamingDataBatcher::new_incremental(reader, decoder, ctx.chunk_frames);
                let mut active = Vec::new();
                while let Some(b) = batcher
                    .next_batch()
                    .map_err(|e| format!("{}: {e}", parquet.display()))?
                {
                    if ctx.stop_flag.load(AtomicOrdering::Acquire) {
                        return Err("cancelled".to_owned());
                    }
                    let quote_frames = b
                        .data
                        .iter()
                        .filter_map(|d| match d {
                            nautilus_model::data::Data::BookDeltas(bd) => {
                                Some((bd.instrument_id, bd.sequence))
                            }
                            _ => None,
                        })
                        .collect();
                    active.push(BacktestDataBatch {
                        quote_frames,
                        data: b.data,
                        first_time_ms: b.first_time_ms,
                        last_time_ms: b.last_time_ms,
                        frames: b.frames,
                    });
                }
                Ok(active)
            },
        )?;
        let total_frames = active.iter().map(|b| b.frames).sum();
        let (funding, funding_manifest) = if let Some(dir) = &ctx.funding_catalog {
            let catalog = Catalog::load(&dir.join("catalog.json"))
                .map_err(|e| format!("Invalid --funding-catalog: {e}"))?;
            let (plan, hash) = catalog
                .funding_for_instrument(&instrument, window.from_ms, window.to_ms)
                .map_err(|e| format!("Invalid --funding-catalog: {e}"))?;
            (
                Some(plan),
                Some(
                    serde_json::json!({ "version": 1, "funding": FundingMode::Required, "funding_catalog_sha256": hash, "instrument": instrument.id(), "from": window.from_ms, "to": window.to_ms }),
                ),
            )
        } else {
            (Some(FundingPlan::default()), None)
        };
        let source = InMemoryDataSource {
            instruments: vec![instrument],
            warmup_batches: Arc::new(Vec::new()),
            batches: active,
            funding,
            binding_ids: Vec::new(),
            record_ledger: funding_manifest.is_some(),
            validator: None,
        };
        Ok(DecodedWindow {
            window,
            source,
            dataset: None,
            funding_manifest,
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
    if decoded.total_frames == 0 {
        return Err("window contained zero market frames".to_owned());
    }
    let sim_venue =
        hyperliquid_simulated_venue_spec_with_params(ctx.initial_balance, ctx.sim_params.clone())
            .map_err(|e| format!("Failed to configure simulated venue: {e}"))?;
    let risk_gate = VeloRiskGuard::in_memory_with_config(velo_engine_core::PersistedRiskConfig {
        max_order_notional: ctx.max_order_notional,
        max_market_exposure: ctx.max_market_exposure,
        ..Default::default()
    })
    .map_err(|e| format!("Invalid risk limit: {e}"))?;

    type InstSpec = (InstrumentAny, Option<Vec<(String, InstrumentAny)>>);
    let instances: Vec<InstSpec> = if let Some(ds) = &decoded.dataset {
        ds.bindings
            .iter()
            .map(|(_, targets)| match targets {
                velo_command::binding::Targets::Single(id) => {
                    let primary = ds.instrument_by_id(*id).map_err(|e| e.to_string())?.clone();
                    Ok((primary, None))
                }
                velo_command::binding::Targets::Roles(role_map) => {
                    let pairs: Vec<(String, InstrumentAny)> = role_map
                        .iter()
                        .map(|(r, rid)| {
                            ds.instrument_by_id(*rid)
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
    let catalog_resolver: Option<velo_engine_core::backtest_strategy_core::MarketResolver> =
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
            name: ctx.strategy_name.clone(),
            instrument_id: Some(instrument.id()),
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
        let bars = decoded
            .dataset
            .as_ref()
            .map(|ds| ds.bars(instrument.id()))
            .transpose()
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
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
        .with_catalog_bars(bars)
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
        mode: BacktestRunMode::Batch {
            chunk_frames: ctx.chunk_frames,
        },
        risk_gate,
        strategies: mounted,
    };
    let mut handle = BacktestHostHandle::spawn_with_options(
        sim_venue,
        decoded.source.clone(),
        run_cfg,
        Arc::clone(&ctx.stop_flag),
        Some(ctx.return_bucket_ms),
    )
    .map_err(|e| format!("Failed to start trial {trial_id}: {e}"))?;
    let final_status = handle.wait_blocking();
    if ctx.stop_flag.load(AtomicOrdering::Acquire) {
        return Err("cancelled".to_owned());
    }
    let snapshot = handle.snapshot();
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
            "version": 1, "catalog_sha256": ds.catalog_hash, "funding": FundingMode::Required, "from": decoded.window.from_ms, "to": decoded.window.to_ms,
            "warmup_ms": ds.warmup_ms, "latency_ms": ctx.latency_ms, "clock": "event/visible-ms", "seed": ctx.seed,
            "balance": ctx.balance.normalize(), "max_order_notional": ctx.max_order_notional, "max_market_exposure": ctx.max_market_exposure, "bindings": bindings
        }));
        metrics.ledger = Some(snapshot.ledger);
        metrics.attribution = serde_json::to_value(&snapshot.attribution).ok();
    } else if let Some(fm) = &decoded.funding_manifest {
        metrics.manifest = Some(fm.clone());
        metrics.ledger = Some(snapshot.ledger);
        metrics.attribution = serde_json::to_value(&snapshot.attribution).ok();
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

fn write_human_report(out: &mut dyn Write, r: &OptReport) -> io::Result<()> {
    writeln!(out, "Parameter Optimization Summary ({})", r.status)?;
    writeln!(out, "  {:<24} {}", "Strategy", r.strategy)?;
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
    stop_flag: Arc<AtomicBool>,
    out: &mut dyn Write,
    workers: &WorkerBudget,
) -> Result<u8, String> {
    if let Some(path) = &args.manifest {
        let run = RunFile::load(path)?;
        args.strategies.push(run.strategy);
        args.params.extend(run.params);
        args.funding = run.funding;
        args.data_dir = Some(run.data_dir);
        args.symbols = run.symbols.map(|s| s.join(","));
        args.bind = run.bind;
        args.seed = run.seed;
        args.from = run.from;
        args.to = run.to;
        args.warmup_ms = run.warmup_ms;
        args.latency_ms = run.latency_ms;
        if let Some(bal) = run.balance {
            args.balance = bal;
        }
        args.indicators = run.indicators;
        args.max_order_notional = run.max_order_notional;
        args.max_market_exposure = run.max_market_exposure;
    }
    if args.funding == FundingMode::Disabled {
        return Err("funding=disabled is an unranked experiment, use bt run".to_owned());
    }
    if args.strategies.len() != 1 {
        return Err("`velo backtest opt` requires a single --strategy file; multiple --strategy arguments were provided".to_owned());
    }
    let strategy_path = args.strategies[0].clone();
    if !strategy_path.is_file() {
        return Err(format!(
            "Strategy file not found: {}",
            strategy_path.display()
        ));
    }
    let input_path = args
        .data_dir
        .clone()
        .or_else(|| args.parquet.clone())
        .ok_or("expected --manifest, --data-dir or --parquet")?;
    if args.data_dir.is_some() {
        if args.bind.is_none() && args.symbols.is_none() {
            return Err("missing --symbols or --bind".to_owned());
        }
        if !input_path.join("catalog.json").is_file() {
            return Err("missing catalog.json".to_owned());
        }
    } else if !input_path.is_file() {
        return Err(format!(
            "Input Parquet file not found: {}",
            input_path.display()
        ));
    }
    let windows = resolve_windows(args.from, args.to, args.split.as_deref())?;
    let grid = expand_param_grid(&args.params, args.max_trials)?;
    let Some(lease) = workers.lease(args.jobs, grid.len(), &stop_flag)? else {
        return Ok(130);
    };
    let jobs = lease.num_permits() + 1;
    let chunk_frames = args.chunk_frames.unwrap_or(DEFAULT_CHUNK_FRAMES);
    if chunk_frames == 0 {
        return Err("chunk-frames must be positive".to_owned());
    }
    let initial_balance = Money::from_decimal_exact(args.balance, Currency::USDC())
        .map_err(|e| format!("Invalid --balance: {e}"))?;
    let (staged, strategy_hash) =
        stage_strategy_file(&strategy_path, args.indicators.as_deref())
            .map_err(|e| format!("Could not load {}: {e}", strategy_path.display()))?;
    let strategy_name = strategy_path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("strategy")
        .to_owned();

    let ctx = OptContext {
        strategy_path: strategy_path.clone(),
        strategy_name,
        prepared: velo_ts_runtime::runtime::PreparedStrategy::compile(
            staged.source.path(),
            &velo_ts_runtime::read_source(staged.source.path())?,
        )?,
        staged: Arc::new(staged),
        strategy_hash,
        input_path: input_path.clone(),
        data_dir: args.data_dir.clone(),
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
        max_order_notional: args.max_order_notional,
        max_market_exposure: args.max_market_exposure,
        return_bucket_ms: args.return_bucket_ms,
        sim_params: args.sim.to_sim_params(args.seed, args.latency_ms),
        verify_hash: args.sim.verify_hash,
        stop_flag: Arc::clone(&stop_flag),
    };

    let decoded_train = decode_window(&ctx, windows.train)?;
    let decoded_val = windows
        .validate
        .map(|w| decode_window(&ctx, w))
        .transpose()?;
    let total = grid.len();
    let results: Vec<Mutex<Option<TrialReport>>> = (0..total).map(|_| Mutex::new(None)).collect();
    let next_idx = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..jobs.min(total).max(1) {
            let (ctx, dt, dv, grid, next_idx, results) = (
                &ctx,
                &decoded_train,
                decoded_val.as_ref(),
                &grid,
                &next_idx,
                &results,
            );
            scope.spawn(move || {
                loop {
                    if ctx.stop_flag.load(AtomicOrdering::Acquire) {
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
                    let report = match run_in_memory_window(ctx, dt, params, trial_id) {
                        Ok(tm) => match dv {
                            Some(vd) => match run_in_memory_window(ctx, vd, params, trial_id) {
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
            });
        }
    });
    if stop_flag.load(AtomicOrdering::Acquire) {
        return Ok(130);
    }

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
        match decode_window(&ctx, hw) {
            Ok(decoded_h) => {
                let count = top_indices.len();
                let params_list: Vec<_> = top_indices
                    .iter()
                    .map(|&i| (trials[i].trial_id, trials[i].params.clone()))
                    .collect();
                let outcomes: Vec<Mutex<Option<Result<WindowMetrics, String>>>> =
                    (0..count).map(|_| Mutex::new(None)).collect();
                let next_pos = AtomicUsize::new(0);
                thread::scope(|scope| {
                    for _ in 0..jobs.min(count).max(1) {
                        let (ctx, dh, pl, outcomes, next_pos) =
                            (&ctx, &decoded_h, &params_list, &outcomes, &next_pos);
                        scope.spawn(move || {
                            loop {
                                if ctx.stop_flag.load(AtomicOrdering::Acquire) {
                                    break;
                                }
                                let pos = next_pos.fetch_add(1, AtomicOrdering::Relaxed);
                                if pos >= count {
                                    break;
                                }
                                *outcomes[pos].lock().unwrap() =
                                    Some(run_in_memory_window(ctx, dh, &pl[pos].1, pl[pos].0));
                            }
                        });
                    }
                });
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
                    trials[ti].holdout_error = Some(e.clone());
                }
            }
        }
    }
    if stop_flag.load(AtomicOrdering::Acquire) {
        return Ok(130);
    }

    let completed_trials = trials.iter().filter(|t| t.status == "completed").count();
    let failed_trials = trials.len() - completed_trials;
    let top_trials: Vec<TrialReport> = top_indices.iter().map(|&i| trials[i].clone()).collect();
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
        status: status.to_owned(),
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
        trials,
        top_trials,
    };
    if args.json {
        serde_json::to_writer_pretty(&mut *out, &report).map_err(|e| e.to_string())?;
        writeln!(out).map_err(|e| e.to_string())?;
        out.flush().map_err(|e| e.to_string())?;
    } else {
        write_human_report(out, &report).map_err(|e| e.to_string())?;
    }
    Ok(exit_code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optimizer_shares_spare_workers_and_releases_on_cancel() {
        let pool = WorkerBudget::new(9);
        let stop = AtomicBool::new(false);
        let a = pool.lease(None, 20, &stop).unwrap().unwrap();
        assert_eq!(a.num_permits(), 9);
        let b = pool.lease(None, 10, &stop).unwrap().unwrap();
        assert_eq!(b.num_permits(), 0);
        assert!(pool.lease(Some(11), 20, &stop).is_err());
        stop.store(true, AtomicOrdering::Release);
        assert!(pool.lease(Some(2), 20, &stop).unwrap().is_none());
        drop(a);
        stop.store(false, AtomicOrdering::Release);
        let c = pool.lease(None, 3, &stop).unwrap().unwrap();
        assert_eq!(c.num_permits(), 2);
        assert_eq!(
            pool.lease(None, 20, &stop).unwrap().unwrap().num_permits(),
            7
        );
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
        let grid = expand_param_grid(&["spread=0.01..0.05:0.01".to_owned()], 100).unwrap();
        assert_eq!(
            grid.iter()
                .map(|m| m["spread"].as_str())
                .collect::<Vec<_>>(),
            vec!["0.01", "0.02", "0.03", "0.04", "0.05"]
        );
        assert!(
            expand_param_grid(
                &["p=9..9.000000000000000000000000001:0.0000000000000000000000000001".to_owned()],
                100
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
