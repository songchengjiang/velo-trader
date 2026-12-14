//! Unified headless parallel parameter optimizer (`velo backtest opt` / `velo bt opt`).
//!
//! Spawns a bounded pool of sibling `velo-runner run` processes without linking V8,
//! `deno_core`, `velo-ts-runtime`, or `parquet`/`arrow` into `velo-cli`.
//! Enforces deterministic grid expansion (`rust_decimal::Decimal`), strict two-phase
//! holdout isolation, per-trial fault isolation, deterministic stable ranking, and
//! zero-orphan Ctrl+C cancellation across Windows and Unix.

use std::{
    cmp::Ordering,
    collections::BTreeMap,
    error::Error,
    ffi::OsString,
    io::{self, Read, Write},
    path::PathBuf,
    process::{Command, Stdio},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering},
    },
    thread,
};

use clap::{Args, Parser, ValueEnum, error::ErrorKind};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};
use velo_command::{protocol::BacktestSummary, strategy::StrategyStatus};

const DEFAULT_BALANCE_USDC: &str = "10000";
const DEFAULT_MAX_TRIALS: usize = 1000;
const DEFAULT_RETURN_BUCKET_MS: u64 = 3_600_000;
const DEFAULT_TOP: usize = 5;
const YEAR_MS: f64 = 365.0 * 86_400_000.0;
const SHARPE_BASIS: &str = "24x7_365d_fixed_bucket_returns_zero_filled_gaps";
const SHARPE_GAP_HANDLING: &str = "carry_forward_zero_return_buckets";
const CALMAR_BASIS: &str = "linearized_365d_annualized_return_over_peak_relative_drawdown_pct";
const CANCEL_EXIT_CODE: i32 = 130;

static OPT_CANCELLED: AtomicBool = AtomicBool::new(false);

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
pub struct SharedBacktestArgs {
    /// Official ranking requires hourly funding. Disabled runs are experiments only.
    #[arg(long, conflicts_with = "manifest", default_value = "required")]
    pub funding: velo_command::manifest::FundingMode,
    /// Path to historical L2 Parquet dataset.
    #[arg(long, value_name = "PATH")]
    pub parquet: Option<PathBuf>,
    /// With --parquet, read only funding evidence from DIR/catalog.json for each window.
    #[arg(long, value_name = "DIR", requires = "parquet", conflicts_with_all = ["data_dir", "manifest"])]
    pub funding_catalog: Option<PathBuf>,
    /// Historical dataset directory, independent of daemon storage.
    #[arg(long,conflicts_with_all=["parquet","symbol"])]
    pub data_dir: Option<PathBuf>,
    #[arg(long, requires = "data_dir", conflicts_with = "bind")]
    pub symbols: Option<String>,
    #[arg(long, requires = "data_dir")]
    pub bind: Option<String>,
    #[arg(long,conflicts_with_all=["parquet","symbol","data_dir","symbols","bind","from","to","strategies","balance","latency_ms","indicators","max_order_notional","max_market_exposure","seed","warmup_ms"])]
    pub manifest: Option<PathBuf>,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    pub seed: u64,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    pub warmup_ms: u64,
    #[arg(long)]
    pub chunk_frames: Option<usize>,

    /// Inclusive start timestamp in Unix milliseconds.
    #[arg(long, value_name = "MS")]
    pub from: Option<u64>,

    /// Exclusive end timestamp in Unix milliseconds.
    #[arg(long, value_name = "MS")]
    pub to: Option<u64>,

    /// Starting USDC balance (default 10000).
    #[arg(long, default_value = DEFAULT_BALANCE_USDC, value_parser = positive_decimal, value_name = "USDC")]
    pub balance: Decimal,

    /// Simulated submission latency in milliseconds (default 0).
    #[arg(long = "latency-ms", default_value_t = 0, value_name = "MS")]
    pub latency_ms: u64,

    /// Optional instrument symbol check against the dataset (e.g. BTC).
    #[arg(long, value_name = "SYM")]
    pub symbol: Option<String>,

    /// Optional directory containing custom `@velo/indicators/*` `.ts` modules.
    #[arg(long, value_name = "DIR")]
    pub indicators: Option<PathBuf>,

    /// Optional per-order opening notional cap in USDC.
    #[arg(long = "max-order-notional", value_parser = positive_decimal, value_name = "DECIMAL")]
    pub max_order_notional: Option<Decimal>,

    /// Optional per-market gross opening exposure cap in USDC.
    #[arg(long = "max-market-exposure", value_parser = positive_decimal, value_name = "DECIMAL")]
    pub max_market_exposure: Option<Decimal>,
}

#[derive(Clone, Debug, Parser)]
#[command(
    name = "velo backtest opt",
    version,
    about = "Run a bounded parallel parameter optimization over historical L2 Parquet data via velo-runner"
)]
pub struct OptArgs {
    #[command(flatten)]
    pub shared: SharedBacktestArgs,

    /// Strategy TypeScript file to optimize (single strategy file required).
    #[arg(
        long = "strategy",
        required_unless_present = "manifest",
        value_name = "FILE"
    )]
    pub strategies: Vec<PathBuf>,

    /// Parameter search specification (`KEY=VALUE`, `KEY=V1,V2,...`, or `KEY=START..END:STEP`; repeatable).
    #[arg(long = "param", required = true, value_name = "KEY=SPEC")]
    pub params: Vec<String>,

    /// Maximum allowed grid size before refusing to spawn (default 1000).
    #[arg(long = "max-trials", default_value_t = DEFAULT_MAX_TRIALS, value_parser = positive_usize, value_name = "N")]
    pub max_trials: usize,

    /// Optional chronological split ratios `TRAIN/VAL` or `TRAIN/VAL/HOLDOUT` summing to 100 (e.g. `60/20/20`).
    #[arg(long, value_name = "TRAIN/VAL[/HOLDOUT]")]
    pub split: Option<String>,

    /// Ranking metric for selection (default `net_pnl`).
    #[arg(long, value_enum, default_value_t = OptMetric::NetPnl)]
    pub metric: OptMetric,

    /// Periodic return bucket size in milliseconds for Sharpe statistics (default 3600000 = 1h).
    #[arg(long = "return-bucket-ms", default_value_t = DEFAULT_RETURN_BUCKET_MS, value_parser = positive_u64, value_name = "MS")]
    pub return_bucket_ms: u64,

    /// Maximum concurrent `velo-runner` worker processes (default min(CPUs, 4)).
    #[arg(long, value_parser = positive_usize, value_name = "N")]
    pub jobs: Option<usize>,

    /// Number of top-ranked trials to evaluate on holdout and display prominently (default 5).
    #[arg(long, default_value_t = DEFAULT_TOP, value_parser = positive_usize, value_name = "K")]
    pub top: usize,

    /// Emit deterministic structured JSON report to stdout.
    #[arg(long)]
    pub json: bool,
}

fn positive_decimal(input: &str) -> Result<Decimal, &'static str> {
    parse_exact_decimal(input)
        .ok()
        .filter(|amount| *amount > Decimal::ZERO)
        .ok_or("Enter a positive decimal amount")
}

fn positive_u64(input: &str) -> Result<u64, &'static str> {
    input
        .parse::<u64>()
        .ok()
        .filter(|v| *v > 0)
        .ok_or("Enter a positive integer")
}

fn positive_usize(input: &str) -> Result<usize, &'static str> {
    input
        .parse::<usize>()
        .ok()
        .filter(|v| *v > 0)
        .ok_or("Enter a positive integer")
}

fn default_jobs() -> usize {
    thread::available_parallelism()
        .map(|n| n.get().min(4))
        .unwrap_or(2)
}

fn norm_decimal(d: Decimal) -> Decimal {
    if d.is_zero() {
        Decimal::ZERO
    } else {
        d.normalize()
    }
}

fn parse_exact_decimal(text: &str) -> Result<Decimal, String> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return Err("Decimal value cannot be empty".to_owned());
    }
    let mut i = 0;
    if bytes[0] == b'-' {
        i = 1;
        if i >= bytes.len() {
            return Err(format!("Invalid decimal {text:?}"));
        }
    }
    let int_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == int_start {
        return Err(format!("Invalid decimal {text:?}"));
    }
    if i < bytes.len() {
        if bytes[i] != b'.' {
            return Err(format!("Invalid decimal {text:?}"));
        }
        i += 1;
        let frac_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == frac_start || i != bytes.len() {
            return Err(format!("Invalid decimal {text:?}"));
        }
    }
    Decimal::from_str_exact(text)
        .map(norm_decimal)
        .map_err(|err| format!("Invalid decimal {text:?}: {err}"))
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SplitRatios {
    Two(u64, u64),
    Three(u64, u64, u64),
}

fn parse_split_ratios(spec: &str) -> Result<SplitRatios, String> {
    let parts: Vec<&str> = spec.split('/').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return Err(format!(
            "Invalid --split {spec:?}: expected TRAIN/VAL or TRAIN/VAL/HOLDOUT (e.g. 70/30 or 60/20/20)"
        ));
    }
    let mut weights = Vec::with_capacity(parts.len());
    let mut sum = 0u64;
    for part in parts {
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!(
                "Invalid --split {spec:?}: weights must be positive integers"
            ));
        }
        let weight = part
            .parse::<u64>()
            .map_err(|_| format!("Invalid --split {spec:?}: weight overflow"))?;
        if weight == 0 {
            return Err(format!(
                "Invalid --split {spec:?}: every split weight must be greater than 0"
            ));
        }
        sum = sum
            .checked_add(weight)
            .ok_or_else(|| format!("Invalid --split {spec:?}: weight sum overflow"))?;
        weights.push(weight);
    }
    if sum != 100 {
        return Err(format!(
            "Invalid --split {spec:?}: weights must sum to 100 (got {sum})"
        ));
    }
    match weights.as_slice() {
        [train, val] => Ok(SplitRatios::Two(*train, *val)),
        [train, val, holdout] => Ok(SplitRatios::Three(*train, *val, *holdout)),
        _ => unreachable!(),
    }
}

pub fn resolve_windows(
    from: Option<u64>,
    to: Option<u64>,
    split: Option<&str>,
) -> Result<SplitWindows, String> {
    match split {
        Some(spec) => {
            let ratios = parse_split_ratios(spec)?;
            let (Some(from_ms), Some(to_ms)) = (from, to) else {
                return Err(
                    "--split requires both --from and --to timestamps in milliseconds".to_owned(),
                );
            };
            if from_ms >= to_ms {
                return Err(format!(
                    "--from ({from_ms}) must be strictly less than --to ({to_ms}) when using --split"
                ));
            }
            let total_span = u128::from(to_ms - from_ms);
            match ratios {
                SplitRatios::Two(w_train, _w_val) => {
                    let t1 = from_ms + ((total_span * u128::from(w_train)) / 100) as u64;
                    if !(from_ms < t1 && t1 < to_ms) {
                        return Err(format!(
                            "Range [{from_ms}, {to_ms}) is too narrow for --split {spec} to produce non-empty train and validate windows"
                        ));
                    }
                    Ok(SplitWindows {
                        train: TimeWindow { from_ms, to_ms: t1 },
                        validate: Some(TimeWindow { from_ms: t1, to_ms }),
                        holdout: None,
                    })
                }
                SplitRatios::Three(w_train, w_val, _w_holdout) => {
                    let t1 = from_ms + ((total_span * u128::from(w_train)) / 100) as u64;
                    let t2 = from_ms + ((total_span * u128::from(w_train + w_val)) / 100) as u64;
                    if !(from_ms < t1 && t1 < t2 && t2 < to_ms) {
                        return Err(format!(
                            "Range [{from_ms}, {to_ms}) is too narrow for --split {spec} to produce non-empty train, validate, and holdout windows"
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
            }
        }
        None => {
            let (Some(from_ms), Some(to_ms)) = (from, to) else {
                return Err(
                    "Both --from and --to timestamps in milliseconds are required".to_owned(),
                );
            };
            if to_ms < from_ms {
                return Err(format!(
                    "End timestamp `--to` ({to_ms}) must be at or after `--from` ({from_ms})"
                ));
            }
            Ok(SplitWindows {
                train: TimeWindow { from_ms, to_ms },
                validate: None,
                holdout: None,
            })
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct U256 {
    hi: u128,
    lo: u128,
}

impl U256 {
    const ZERO: Self = Self { hi: 0, lo: 0 };

    fn add(self, rhs: Self) -> Self {
        let (lo, carry) = self.lo.overflowing_add(rhs.lo);
        let hi = self.hi + rhs.hi + u128::from(carry);
        Self { hi, lo }
    }

    fn sub(self, rhs: Self) -> Self {
        let (lo, borrow) = self.lo.overflowing_sub(rhs.lo);
        let hi = self.hi - rhs.hi - u128::from(borrow);
        Self { hi, lo }
    }

    /// Exact 128x128 -> 256-bit unsigned multiplication.
    fn mul_u128(a: u128, b: u128) -> Self {
        let a_lo = a & 0xFFFF_FFFF_FFFF_FFFF;
        let a_hi = a >> 64;
        let b_lo = b & 0xFFFF_FFFF_FFFF_FFFF;
        let b_hi = b >> 64;

        let p0 = a_lo * b_lo;
        let p1 = a_lo * b_hi;
        let p2 = a_hi * b_lo;
        let p3 = a_hi * b_hi;

        let mid_sum = (p0 >> 64) + (p1 & 0xFFFF_FFFF_FFFF_FFFF) + (p2 & 0xFFFF_FFFF_FFFF_FFFF);
        let lo = (p0 & 0xFFFF_FFFF_FFFF_FFFF) | (mid_sum << 64);
        let hi = p3 + (p1 >> 64) + (p2 >> 64) + (mid_sum >> 64);
        Self { hi, lo }
    }
}

/// Exact `(negative, |d| * 10^28)` in 256-bit unsigned magnitude (never overflows since
/// `Decimal::MAX * 10^28 < 2^190 < 2^256`).
fn decimal_scaled_28(d: Decimal) -> (bool, U256) {
    let m = d.mantissa();
    let neg = m < 0;
    let mag = m.unsigned_abs();
    let factor = 10_u128.pow(28 - d.scale());
    (neg, U256::mul_u128(mag, factor))
}

/// Exact `(end - start) < step` comparison for `start <= end` and `step > 0` without overflow.
fn exact_span_lt_step(start: Decimal, end: Decimal, step: Decimal) -> bool {
    let (s_neg, s_mag) = decimal_scaled_28(start);
    let (e_neg, e_mag) = decimal_scaled_28(end);
    let (_, step_mag) = decimal_scaled_28(step);
    let span = match (s_neg, e_neg) {
        (false, false) => e_mag.sub(s_mag),
        (true, false) => s_mag.add(e_mag),
        (true, true) => s_mag.sub(e_mag),
        (false, true) => U256::ZERO,
    };
    span < step_mag
}

fn scale_to_i128(d: Decimal, target_scale: u32) -> Option<i128> {
    let diff = target_scale.checked_sub(d.scale())?;
    let factor = 10_i128.checked_pow(diff)?;
    d.mantissa().checked_mul(factor)
}

fn exact_decimal_from_scaled_i128(mut mantissa: i128, mut scale: u32) -> Result<Decimal, String> {
    if mantissa == 0 {
        return Ok(Decimal::ZERO);
    }
    while scale > 0 && mantissa % 10 == 0 {
        mantissa /= 10;
        scale -= 1;
    }
    Decimal::try_from_i128_with_scale(mantissa, scale)
        .map(norm_decimal)
        .map_err(|_| {
            format!(
                "value (mantissa={mantissa}, scale={scale}) cannot be represented exactly in Decimal without precision loss"
            )
        })
}

fn expand_decimal_range(
    key: &str,
    start: Decimal,
    end: Decimal,
    step: Decimal,
    max_trials: usize,
) -> Result<Vec<String>, String> {
    let start = norm_decimal(start);
    let end = norm_decimal(end);
    let step = norm_decimal(step);

    // Representable one-point grids (start == end or (end - start) < step) never require
    // stepping, so return `[start]` immediately without failing on common-scale conversion.
    if start == end || exact_span_lt_step(start, end, step) {
        return Ok(vec![start.to_string()]);
    }

    let common_scale = start.scale().max(end.scale()).max(step.scale());

    let start_i = scale_to_i128(start, common_scale).ok_or_else(|| {
        format!(
            "Invalid range for '{key}': start ({start}) overflows exact scaled arithmetic at scale {common_scale}"
        )
    })?;
    let end_i = scale_to_i128(end, common_scale).ok_or_else(|| {
        format!(
            "Invalid range for '{key}': end ({end}) overflows exact scaled arithmetic at scale {common_scale}"
        )
    })?;
    let step_i = scale_to_i128(step, common_scale).ok_or_else(|| {
        format!(
            "Invalid range for '{key}': step ({step}) overflows exact scaled arithmetic at scale {common_scale}"
        )
    })?;
    if step_i <= 0 {
        return Err(format!(
            "Invalid range for '{key}': step must be positive (got {step})"
        ));
    }
    let step_u = u128::try_from(step_i).expect("positive step_i fits in u128");

    let mut values = Vec::new();
    let mut val_i = start_i;
    loop {
        let dec = exact_decimal_from_scaled_i128(val_i, common_scale)
            .map_err(|err| format!("Invalid range for '{key}': {err}"))?;
        values.push(dec.to_string());
        if values.len() > max_trials {
            return Err(format!(
                "Parameter grid for '{key}' exceeds --max-trials ({max_trials})"
            ));
        }
        if end_i.abs_diff(val_i) < step_u {
            break;
        }
        val_i = val_i
            .checked_add(step_i)
            .ok_or_else(|| format!("Range arithmetic overflow for parameter '{key}'"))?;
    }
    Ok(values)
}

fn expand_single_param_spec(
    key: &str,
    spec: &str,
    max_trials: usize,
) -> Result<Vec<String>, String> {
    if spec.is_empty() {
        return Err(format!(
            "Invalid --param '{key}=': value specification cannot be empty"
        ));
    }
    if spec.contains(',') {
        let mut items = Vec::new();
        for item in spec.split(',') {
            if item.is_empty() {
                return Err(format!(
                    "Invalid --param '{key}={spec}': enum list contains an empty item"
                ));
            }
            items.push(item.to_owned());
            if items.len() > max_trials {
                return Err(format!(
                    "Parameter '{key}' has more than --max-trials ({max_trials}) values"
                ));
            }
        }
        return Ok(items);
    }
    if let Some((start_str, rest)) = spec.split_once("..") {
        if rest.contains("..") {
            return Err(format!(
                "Invalid range --param '{key}={spec}': expected START..END:STEP"
            ));
        }
        let Some((end_str, step_str)) = rest.split_once(':') else {
            return Err(format!(
                "Invalid range --param '{key}={spec}': expected START..END:STEP"
            ));
        };
        if step_str.contains(':') {
            return Err(format!(
                "Invalid range --param '{key}={spec}': expected START..END:STEP"
            ));
        }
        let start = parse_exact_decimal(start_str)
            .map_err(|err| format!("Invalid range start for '{key}': {err}"))?;
        let end = parse_exact_decimal(end_str)
            .map_err(|err| format!("Invalid range end for '{key}': {err}"))?;
        let step = parse_exact_decimal(step_str)
            .map_err(|err| format!("Invalid range step for '{key}': {err}"))?;
        if step <= Decimal::ZERO {
            return Err(format!(
                "Invalid range for '{key}': step must be positive (got {step})"
            ));
        }
        if start > end {
            return Err(format!(
                "Invalid range for '{key}': start ({start}) must be <= end ({end})"
            ));
        }
        return expand_decimal_range(key, start, end, step, max_trials);
    }
    Ok(vec![spec.to_owned()])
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
        if key.is_empty() {
            return Err(format!(
                "Invalid --param {entry:?}: parameter key cannot be empty"
            ));
        }
        if axes.contains_key(key) {
            return Err(format!("Duplicate --param key '{key}'"));
        }
        let values = expand_single_param_spec(key, spec, max_trials)?;
        axes.insert(key.to_owned(), values);
    }

    let mut total_trials: usize = 1;
    for (key, values) in &axes {
        total_trials = total_trials.checked_mul(values.len()).ok_or_else(|| {
            format!(
                "Parameter grid size overflows while adding '{key}' (exceeds --max-trials {max_trials})"
            )
        })?;
        if total_trials > max_trials {
            return Err(format!(
                "Parameter grid has {total_trials} trials, exceeding --max-trials ({max_trials})"
            ));
        }
    }

    let keys: Vec<String> = axes.keys().cloned().collect();
    let mut grid = vec![BTreeMap::new()];
    for key in keys {
        let values = &axes[&key];
        let mut next = Vec::with_capacity(grid.len() * values.len());
        for existing in &grid {
            for val in values {
                let mut combo = existing.clone();
                combo.insert(key.clone(), val.clone());
                next.push(combo);
            }
        }
        grid = next;
    }
    Ok(grid)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct RunnerReturnStats {
    bucket_ms: u64,
    sample_count: u64,
    mean_return: Option<f64>,
    std_dev: Option<f64>,
    annualization_periods_per_year: f64,
    sharpe: Option<f64>,
    #[serde(default)]
    sharpe_unavailable_reason: Option<String>,
    #[serde(default)]
    peak_drawdown_pct: Option<Decimal>,
}

#[derive(Clone, Debug, Deserialize)]
struct RunnerAccounting {
    manifest: Option<serde_json::Value>,
    ledger: Option<Vec<serde_json::Value>>,
    attribution: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Deserialize)]
struct RunnerSummary {
    #[serde(flatten)]
    metrics: BacktestSummary,
    funding_catalog: Option<RunnerAccounting>,
}

#[derive(Clone, Debug, Deserialize)]
struct RunnerJsonOutput {
    #[serde(flatten)]
    accounting: RunnerAccounting,
    status: String,
    summary: RunnerSummary,
    #[serde(default)]
    strategies: Vec<StrategyStatus>,
    #[serde(default)]
    return_stats: Option<RunnerReturnStats>,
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

fn metrics_from_runner(
    summary: &BacktestSummary,
    return_stats: Option<&RunnerReturnStats>,
    fallback_balance: Decimal,
    window: TimeWindow,
) -> Result<WindowMetrics, String> {
    if summary.funding_disabled {
        return Err("funding=disabled experiments cannot enter ranking".into());
    }
    let peak_drawdown_pct = return_stats
        .and_then(|r| r.peak_drawdown_pct)
        .ok_or_else(|| {
            "velo-runner output is missing peak_drawdown_pct; ensure velo-runner matches this velo binary"
                .to_owned()
        })?;
    let initial_balance = summary
        .initial_balance
        .map(|m| m.as_decimal())
        .unwrap_or(fallback_balance);
    let net_pnl = match (summary.final_equity, summary.initial_balance) {
        (Some(eq), Some(init)) => norm_decimal(eq.as_decimal() - init.as_decimal()),
        _ => return Err("missing final or initial equity for funding-inclusive ranking".into()),
    };
    let return_pct = if initial_balance > Decimal::ZERO {
        norm_decimal((net_pnl / initial_balance) * Decimal::from(100))
    } else {
        Decimal::ZERO
    };
    let fees = norm_decimal(summary.total_fees);
    let max_drawdown = norm_decimal(summary.max_drawdown);
    let max_drawdown_pct = norm_decimal(peak_drawdown_pct.max(Decimal::ZERO));
    let duration_ms = window.to_ms.saturating_sub(window.from_ms);
    let annualized_return_pct = if duration_ms > 0 {
        return_pct
            .to_f64()
            .map(|r| r * (YEAR_MS / (duration_ms as f64)))
            .filter(|v| v.is_finite())
    } else {
        None
    };
    let calmar = match (annualized_return_pct, max_drawdown_pct.to_f64()) {
        (Some(ann), Some(dd_pct)) if dd_pct > 0.0 => {
            let ratio = ann / dd_pct;
            ratio.is_finite().then_some(ratio)
        }
        _ => None,
    };
    let sample_count = return_stats.map_or(0, |r| r.sample_count);
    let sharpe = return_stats
        .and_then(|r| r.sharpe)
        .filter(|v| v.is_finite());
    let sharpe_unavailable_reason = if sharpe.is_some() {
        None
    } else {
        return_stats.and_then(|r| r.sharpe_unavailable_reason.clone())
    };
    Ok(WindowMetrics {
        manifest: None,
        ledger: None,
        attribution: None,
        net_pnl,
        return_pct,
        annualized_return_pct,
        fees,
        funding_cashflow: summary.funding_cashflow,
        max_drawdown,
        max_drawdown_pct,
        trades: summary.fill_count,
        frames: summary.frames,
        sample_count,
        sharpe,
        sharpe_unavailable_reason,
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
    let norm = |opt: Option<f64>| {
        opt.filter(|v| v.is_finite())
            .map(|v| if v == 0.0 { 0.0 } else { v })
    };
    match (norm(a), norm(b)) {
        (Some(av), Some(bv)) => bv.total_cmp(&av),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

pub fn compare_trials(
    a: &TrialReport,
    b: &TrialReport,
    metric: OptMetric,
    use_validate: bool,
) -> Ordering {
    let a_ok = a.status == "completed";
    let b_ok = b.status == "completed";
    match (a_ok, b_ok) {
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        (false, false) => return a.params.cmp(&b.params),
        (true, true) => {}
    }

    let sel_a = if use_validate {
        a.validate.as_ref()
    } else {
        a.train.as_ref()
    };
    let sel_b = if use_validate {
        b.validate.as_ref()
    } else {
        b.train.as_ref()
    };
    let (Some(ma), Some(mb)) = (sel_a, sel_b) else {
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
}

pub fn rank_trials(trials: &mut [TrialReport], metric: OptMetric, use_validate: bool) {
    trials.sort_by(|a, b| compare_trials(a, b, metric, use_validate));
    for (idx, trial) in trials.iter_mut().enumerate() {
        trial.rank = idx + 1;
    }
}

#[cfg(windows)]
mod platform_cancel {
    use std::{
        io,
        os::windows::{io::AsRawHandle, process::CommandExt},
        process::{Child, Command},
        ptr,
        sync::atomic::Ordering,
        thread,
        time::{Duration, Instant},
    };

    use windows_sys::{
        Win32::{
            Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE},
            System::{
                Console::{CTRL_C_EVENT, SetConsoleCtrlHandler},
                Diagnostics::ToolHelp::{
                    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First,
                    Thread32Next,
                },
                JobObjects::{
                    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                    JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation,
                    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
                },
                Threading::{
                    CREATE_NO_WINDOW, CREATE_SUSPENDED, OpenThread, ResumeThread,
                    THREAD_SUSPEND_RESUME,
                },
            },
        },
        core::BOOL,
    };

    use super::OPT_CANCELLED;

    const PIPE_EOF_GRACE_AFTER_EXIT: Duration = Duration::from_millis(250);

    unsafe extern "system" fn handle_ctrl_c(ctrl_type: u32) -> BOOL {
        if ctrl_type == CTRL_C_EVENT {
            OPT_CANCELLED.store(true, Ordering::SeqCst);
            1
        } else {
            0
        }
    }

    pub struct CancelGuard {
        installed: bool,
    }

    impl CancelGuard {
        pub fn install() -> io::Result<Self> {
            OPT_CANCELLED.store(false, Ordering::SeqCst);
            // Clear any inherited `SetConsoleCtrlHandler(None, 1)` Ctrl+C suppression before
            // installing our handler so console Ctrl+C is still delivered when launched under
            // an inherited ignore flag.
            // SAFETY: `(None, 0)` clears the process-level Ctrl+C ignore attribute.
            let _ = unsafe { SetConsoleCtrlHandler(None, 0) };
            // SAFETY: `handle_ctrl_c` matches `PHANDLER_ROUTINE` and only performs an atomic store.
            let installed = unsafe { SetConsoleCtrlHandler(Some(handle_ctrl_c), 1) } != 0;
            Ok(Self { installed })
        }
    }

    impl Drop for CancelGuard {
        fn drop(&mut self) {
            if self.installed {
                // SAFETY: Removes the exact handler installed by `CancelGuard::install`.
                unsafe { SetConsoleCtrlHandler(Some(handle_ctrl_c), 0) };
            }
            OPT_CANCELLED.store(false, Ordering::SeqCst);
        }
    }

    struct ChildJob {
        handle: HANDLE,
    }

    impl ChildJob {
        fn create_and_assign(child: &Child) -> io::Result<Self> {
            // SAFETY: Creates a private anonymous Win32 Job Object.
            let handle = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }
            let job = Self { handle };
            // SAFETY: POD struct safe to zero-initialize.
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            // SAFETY: `job.handle` is a valid owned job handle and `info` matches struct size.
            if unsafe {
                SetInformationJobObject(
                    job.handle,
                    JobObjectExtendedLimitInformation,
                    (&raw const info).cast(),
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `job.handle` is valid and `child.as_raw_handle()` is a live suspended process.
            if unsafe { AssignProcessToJobObject(job.handle, child.as_raw_handle()) } == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(job)
        }

        fn active_processes(&self) -> Option<u32> {
            // SAFETY: POD struct safe to zero-initialize.
            let mut info: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { std::mem::zeroed() };
            let mut returned = 0u32;
            // SAFETY: `self.handle` is valid and `info` matches struct size.
            let ok = unsafe {
                QueryInformationJobObject(
                    self.handle,
                    JobObjectBasicAccountingInformation,
                    (&raw mut info).cast(),
                    std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    &mut returned,
                )
            };
            (ok != 0).then_some(info.ActiveProcesses)
        }

        fn terminate_and_wait(&self, timeout: Duration) {
            // SAFETY: `self.handle` is an owned valid Win32 Job Object handle.
            unsafe {
                TerminateJobObject(self.handle, 1);
            }
            let deadline = Instant::now() + timeout;
            while Instant::now() < deadline {
                match self.active_processes() {
                    Some(0) | None => break,
                    Some(_) => thread::sleep(Duration::from_millis(10)),
                }
            }
        }
    }

    impl Drop for ChildJob {
        fn drop(&mut self) {
            // SAFETY: `self.handle` is an owned non-null handle with KILL_ON_JOB_CLOSE.
            unsafe {
                CloseHandle(self.handle);
            }
        }
    }

    fn resume_suspended_process_threads(pid: u32) -> io::Result<()> {
        // SAFETY: `TH32CS_SNAPTHREAD` snapshots system threads.
        let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
        if snapshot == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        let result = (|| {
            // SAFETY: POD struct safe to zero-initialize; `dwSize` required before `Thread32First`.
            let mut entry: THREADENTRY32 = unsafe { std::mem::zeroed() };
            entry.dwSize = std::mem::size_of::<THREADENTRY32>() as u32;
            // SAFETY: `snapshot` is valid and `entry.dwSize` is initialized.
            if unsafe { Thread32First(snapshot, &mut entry) } == 0 {
                return Err(io::Error::last_os_error());
            }
            let mut resumed = 0usize;
            loop {
                if entry.th32OwnerProcessID == pid {
                    // SAFETY: Opening thread belonging to our freshly spawned suspended child.
                    let thread =
                        unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
                    if thread.is_null() {
                        return Err(io::Error::last_os_error());
                    }
                    // SAFETY: `thread` is a valid handle opened with `THREAD_SUSPEND_RESUME`.
                    let prev_count = unsafe { ResumeThread(thread) };
                    // SAFETY: Closing our owned thread handle.
                    unsafe {
                        CloseHandle(thread);
                    }
                    if prev_count == u32::MAX {
                        return Err(io::Error::last_os_error());
                    }
                    resumed += 1;
                }
                entry.dwSize = std::mem::size_of::<THREADENTRY32>() as u32;
                // SAFETY: `snapshot` is valid and `entry.dwSize` is initialized.
                if unsafe { Thread32Next(snapshot, &mut entry) } == 0 {
                    break;
                }
            }
            if resumed == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("No threads found for suspended child pid {pid}"),
                ));
            }
            Ok(())
        })();
        // SAFETY: `snapshot` is a valid handle.
        unsafe {
            CloseHandle(snapshot);
        }
        result
    }

    pub struct ContainedChild {
        pub child: Child,
        job: ChildJob,
    }

    impl ContainedChild {
        pub fn spawn(cmd: &mut Command) -> io::Result<Self> {
            cmd.creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW);
            let mut child = cmd.spawn()?;
            let job = match ChildJob::create_and_assign(&child) {
                Ok(job) => job,
                Err(err) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(io::Error::new(
                        err.kind(),
                        format!("failed to contain runner in Windows Job Object: {err}"),
                    ));
                }
            };
            if let Err(err) = resume_suspended_process_threads(child.id()) {
                job.terminate_and_wait(Duration::from_secs(2));
                let _ = child.wait();
                return Err(io::Error::new(
                    err.kind(),
                    format!("failed to resume contained runner process: {err}"),
                ));
            }
            Ok(Self { child, job })
        }

        pub fn terminate_tree(&mut self) {
            self.job.terminate_and_wait(Duration::from_secs(5));
            let _ = self.child.kill();
        }

        pub fn wait_pipes_or_cancel(
            &mut self,
            wake_pair: &(std::sync::Mutex<super::PipeDoneState>, std::sync::Condvar),
        ) -> (Result<Option<std::process::ExitStatus>, String>, bool) {
            loop {
                match self.child.try_wait() {
                    Ok(Some(st)) => {
                        // Normal child exit on Windows: wait briefly for stdout/stderr EOF.
                        // Because our Win32 Job Object is a kernel handle (never a recycled PID),
                        // terminating it if a stray descendant holds pipes open is race-free.
                        let deadline = Instant::now() + PIPE_EOF_GRACE_AFTER_EXIT;
                        loop {
                            let both_done =
                                wake_pair.0.lock().map(|s| s.both_done()).unwrap_or(false);
                            if both_done {
                                return (Ok(Some(st)), false);
                            }
                            if OPT_CANCELLED.load(Ordering::Acquire) {
                                self.terminate_tree();
                                return (Ok(Some(st)), true);
                            }
                            let now = Instant::now();
                            if now >= deadline {
                                self.terminate_tree();
                                return (Ok(Some(st)), false);
                            }
                            let remaining = deadline.saturating_duration_since(now);
                            if let Ok(state) = wake_pair.0.lock()
                                && !state.both_done()
                            {
                                let _ = wake_pair
                                    .1
                                    .wait_timeout(state, remaining.min(Duration::from_millis(25)));
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        self.terminate_tree();
                        let _ = self.child.wait();
                        return (Err(format!("Failed waiting for velo-runner: {err}")), false);
                    }
                }
                if OPT_CANCELLED.load(Ordering::Acquire) {
                    self.terminate_tree();
                    let status = self
                        .child
                        .wait()
                        .map(Some)
                        .map_err(|err| format!("Failed reaping cancelled velo-runner: {err}"));
                    return (status, true);
                }
                if let Ok(state) = wake_pair.0.lock() {
                    if !state.both_done() {
                        let _ = wake_pair.1.wait_timeout(state, Duration::from_millis(25));
                    } else {
                        drop(state);
                        thread::sleep(Duration::from_millis(25));
                    }
                }
            }
        }
    }
}

#[cfg(unix)]
mod platform_cancel {
    use std::{
        io,
        mem::{self, MaybeUninit},
        os::unix::process::CommandExt,
        process::{Child, Command, ExitStatus},
        ptr,
        sync::{Condvar, Mutex, atomic::Ordering},
        thread,
        time::{Duration, Instant},
    };

    use super::OPT_CANCELLED;

    const PIPE_EOF_GRACE_AFTER_EXIT: Duration = Duration::from_millis(250);

    extern "C" fn handle_sigint(_: libc::c_int) {
        OPT_CANCELLED.store(true, Ordering::SeqCst);
    }

    pub struct CancelGuard {
        prev_sigint: Option<libc::sigaction>,
        prev_sigchld: libc::sigaction,
    }

    impl CancelGuard {
        pub fn install() -> io::Result<Self> {
            OPT_CANCELLED.store(false, Ordering::SeqCst);

            // Establish explicit default `SIGCHLD` disposition (without `SA_NOCLDWAIT` or
            // inherited `SIG_IGN`) before spawning any runners so the kernel never auto-reaps
            // children before we observe exit via `waitid(..., WNOWAIT)` and release PGIDs.
            // SAFETY: Zero-initializing `libc::sigaction` is valid across Unix targets.
            let mut chld_action: libc::sigaction = unsafe { mem::zeroed() };
            // SAFETY: `chld_action.sa_mask` points to valid `sigset_t` storage.
            if unsafe { libc::sigemptyset(&mut chld_action.sa_mask) } != 0 {
                return Err(io::Error::last_os_error());
            }
            chld_action.sa_flags = 0;
            chld_action.sa_sigaction = libc::SIG_DFL;
            let mut prev_sigchld = MaybeUninit::<libc::sigaction>::uninit();
            // SAFETY: `chld_action` is fully initialized with `SIG_DFL`.
            if unsafe { libc::sigaction(libc::SIGCHLD, &chld_action, prev_sigchld.as_mut_ptr()) }
                != 0
            {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `sigaction` succeeded and initialized `prev_sigchld`.
            let mut guard = Self {
                prev_sigint: None,
                prev_sigchld: unsafe { prev_sigchld.assume_init() },
            };

            let mut prev_sigint = MaybeUninit::<libc::sigaction>::uninit();
            // SAFETY: Querying current `SIGINT` disposition.
            if unsafe { libc::sigaction(libc::SIGINT, ptr::null(), prev_sigint.as_mut_ptr()) } != 0
            {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `sigaction` succeeded and initialized `prev_sigint`.
            let prev_sigint = unsafe { prev_sigint.assume_init() };
            if (prev_sigint.sa_flags & libc::SA_SIGINFO) == 0
                && prev_sigint.sa_sigaction == libc::SIG_IGN
            {
                return Ok(guard);
            }

            // SAFETY: Zero-initializing `libc::sigaction` is valid across Unix targets.
            let mut action: libc::sigaction = unsafe { mem::zeroed() };
            // SAFETY: `action.sa_mask` points to valid `sigset_t` storage.
            if unsafe { libc::sigemptyset(&mut action.sa_mask) } != 0 {
                return Err(io::Error::last_os_error());
            }
            action.sa_flags = libc::SA_RESTART;
            action.sa_sigaction = handle_sigint as *const () as libc::sighandler_t;
            // SAFETY: `action` is fully initialized and `handle_sigint` is async-signal-safe.
            if unsafe { libc::sigaction(libc::SIGINT, &action, ptr::null_mut()) } != 0 {
                return Err(io::Error::last_os_error());
            }
            guard.prev_sigint = Some(prev_sigint);
            Ok(guard)
        }
    }

    impl Drop for CancelGuard {
        fn drop(&mut self) {
            if let Some(prev) = &self.prev_sigint {
                // SAFETY: Restores the exact `SIGINT` `sigaction` captured during `install`.
                unsafe { libc::sigaction(libc::SIGINT, prev, ptr::null_mut()) };
            }
            // SAFETY: Restores the exact `SIGCHLD` `sigaction` captured during `install`.
            unsafe { libc::sigaction(libc::SIGCHLD, &self.prev_sigchld, ptr::null_mut()) };
            OPT_CANCELLED.store(false, Ordering::SeqCst);
        }
    }

    pub struct ContainedChild {
        pub child: Child,
        pgid: libc::pid_t,
    }

    impl ContainedChild {
        pub fn spawn(cmd: &mut Command) -> io::Result<Self> {
            // SAFETY: `setpgid(0, 0)` is async-signal-safe per POSIX `signal-safety(7)` and
            // isolates the runner and all its descendants into a dedicated process group.
            unsafe {
                cmd.pre_exec(|| {
                    if libc::setpgid(0, 0) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let child = cmd.spawn()?;
            let pgid = libc::pid_t::try_from(child.id())
                .ok()
                .filter(|&pid| pid > 0)
                .ok_or_else(|| io::Error::other(format!("invalid child pid {}", child.id())))?;
            Ok(Self { child, pgid })
        }

        fn leader_exited_without_reap(&self) -> io::Result<bool> {
            // SAFETY: `siginfo_t` is a C POD struct; POSIX requires zeroing `info` before
            // `waitid(..., WNOHANG)` so a still-running child leaves `si_signo == 0`.
            let mut info: libc::siginfo_t = unsafe { mem::zeroed() };
            // SAFETY: `P_PID` + `WEXITED | WNOHANG | WNOWAIT` polls exit status of our unreaped
            // child WITHOUT reaping it, keeping `self.pgid` pinned so the OS cannot recycle it.
            let rc = unsafe {
                libc::waitid(
                    libc::P_PID,
                    self.pgid as libc::id_t,
                    &mut info,
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if rc == 0 {
                return Ok(info.si_signo == libc::SIGCHLD);
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                return Ok(false);
            }
            Err(err)
        }

        pub fn terminate_tree(&mut self) {
            if self.pgid > 0 {
                // SAFETY: Leader has not been reaped yet, so `self.pgid` cannot be recycled by the OS.
                let rc = unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
                if rc != 0 {
                    let _ = self.child.kill();
                }
            } else {
                let _ = self.child.kill();
            }
        }

        pub fn wait_pipes_or_cancel(
            &mut self,
            wake_pair: &(Mutex<super::PipeDoneState>, Condvar),
        ) -> (Result<Option<ExitStatus>, String>, bool) {
            // Poll leader exit via `waitid(..., WNOWAIT)` WITHOUT reaping so `self.pgid` remains
            // pinned until we will never call `kill(-self.pgid, SIGKILL)` again. Handles BOTH:
            // - Ordering A (runner exits while descendant holds stdout/stderr open past grace),
            // - Ordering B (pipes close to EOF while runner is still running and Ctrl+C arrives).
            loop {
                if OPT_CANCELLED.load(Ordering::Acquire) {
                    self.terminate_tree();
                    return (Ok(None), true);
                }

                match self.leader_exited_without_reap() {
                    Ok(true) => {
                        let deadline = Instant::now() + PIPE_EOF_GRACE_AFTER_EXIT;
                        loop {
                            let both_done =
                                wake_pair.0.lock().map(|s| s.both_done()).unwrap_or(false);
                            if both_done {
                                return (Ok(None), false);
                            }
                            if OPT_CANCELLED.load(Ordering::Acquire) {
                                self.terminate_tree();
                                return (Ok(None), true);
                            }
                            let now = Instant::now();
                            if now >= deadline {
                                // Leader is still an unreaped zombie; zero PGID reuse possible.
                                self.terminate_tree();
                                return (Ok(None), false);
                            }
                            let remaining = deadline.saturating_duration_since(now);
                            if let Ok(state) = wake_pair.0.lock()
                                && !state.both_done()
                            {
                                let _ = wake_pair
                                    .1
                                    .wait_timeout(state, remaining.min(Duration::from_millis(25)));
                            }
                        }
                    }
                    Ok(false) => {}
                    Err(err) => {
                        if err.raw_os_error() == Some(libc::ECHILD) {
                            // `ECHILD` proves child ownership was lost; do NOT signal `-self.pgid`
                            // because the process group may have emptied and been recycled.
                            return (
                                Err(format!(
                                    "Lost child ownership waiting for velo-runner (ECHILD): {err}"
                                )),
                                false,
                            );
                        }
                        self.terminate_tree();
                        let _ = self.child.wait();
                        return (
                            Err(format!("Failed polling velo-runner exit status: {err}")),
                            false,
                        );
                    }
                }

                if let Ok(state) = wake_pair.0.lock() {
                    if !state.both_done() {
                        let _ = wake_pair.1.wait_timeout(state, Duration::from_millis(25));
                    } else {
                        // Pipes closed before leader exited: stay responsive to `OPT_CANCELLED`.
                        drop(state);
                        thread::sleep(Duration::from_millis(25));
                    }
                }
            }
        }
    }
}

#[cfg(not(any(windows, unix)))]
mod platform_cancel {
    use std::{
        io,
        process::{Child, Command, ExitStatus},
        sync::{Condvar, Mutex, atomic::Ordering},
        thread,
        time::{Duration, Instant},
    };

    use super::OPT_CANCELLED;

    const PIPE_EOF_GRACE_AFTER_EXIT: Duration = Duration::from_millis(250);

    pub struct CancelGuard;

    impl CancelGuard {
        pub fn install() -> io::Result<Self> {
            OPT_CANCELLED.store(false, Ordering::SeqCst);
            Ok(Self)
        }
    }

    impl Drop for CancelGuard {
        fn drop(&mut self) {
            OPT_CANCELLED.store(false, Ordering::SeqCst);
        }
    }

    pub struct ContainedChild {
        pub child: Child,
    }

    impl ContainedChild {
        pub fn spawn(cmd: &mut Command) -> io::Result<Self> {
            Ok(Self {
                child: cmd.spawn()?,
            })
        }

        pub fn terminate_tree(&mut self) {
            let _ = self.child.kill();
        }

        pub fn wait_pipes_or_cancel(
            &mut self,
            wake_pair: &(Mutex<super::PipeDoneState>, Condvar),
        ) -> (Result<Option<ExitStatus>, String>, bool) {
            loop {
                match self.child.try_wait() {
                    Ok(Some(st)) => {
                        let deadline = Instant::now() + PIPE_EOF_GRACE_AFTER_EXIT;
                        loop {
                            let both_done =
                                wake_pair.0.lock().map(|s| s.both_done()).unwrap_or(false);
                            if both_done {
                                return (Ok(Some(st)), false);
                            }
                            if OPT_CANCELLED.load(Ordering::Acquire) {
                                self.terminate_tree();
                                return (Ok(Some(st)), true);
                            }
                            let now = Instant::now();
                            if now >= deadline {
                                self.terminate_tree();
                                return (Ok(Some(st)), false);
                            }
                            let remaining = deadline.saturating_duration_since(now);
                            if let Ok(state) = wake_pair.0.lock()
                                && !state.both_done()
                            {
                                let _ = wake_pair
                                    .1
                                    .wait_timeout(state, remaining.min(Duration::from_millis(25)));
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        self.terminate_tree();
                        let _ = self.child.wait();
                        return (Err(format!("Failed waiting for velo-runner: {err}")), false);
                    }
                }
                if OPT_CANCELLED.load(Ordering::Acquire) {
                    self.terminate_tree();
                    let status = self
                        .child
                        .wait()
                        .map(Some)
                        .map_err(|err| format!("Failed reaping cancelled velo-runner: {err}"));
                    return (status, true);
                }
                if let Ok(state) = wake_pair.0.lock() {
                    if !state.both_done() {
                        let _ = wake_pair.1.wait_timeout(state, Duration::from_millis(25));
                    } else {
                        drop(state);
                        thread::sleep(Duration::from_millis(25));
                    }
                }
            }
        }
    }
}

struct RunnerSpec {
    runner_bin: PathBuf,
    strategy: PathBuf,
    shared: SharedBacktestArgs,
    return_bucket_ms: u64,
}

#[derive(Default)]
struct PipeDoneState {
    stdout_done: bool,
    stderr_done: bool,
}

impl PipeDoneState {
    fn both_done(&self) -> bool {
        self.stdout_done && self.stderr_done
    }
}

fn spawn_and_collect_window(
    spec: &RunnerSpec,
    window: TimeWindow,
    params: &BTreeMap<String, String>,
) -> Result<WindowMetrics, String> {
    if OPT_CANCELLED.load(AtomicOrdering::Acquire) {
        return Err("cancelled".to_owned());
    }

    let mut cmd = Command::new(&spec.runner_bin);
    cmd.args(["run", "--funding", "required"]);
    if let Some(dir) = &spec.shared.data_dir {
        cmd.arg("--data-dir")
            .arg(dir)
            .arg("--seed")
            .arg(spec.shared.seed.to_string())
            .arg("--warmup-ms")
            .arg(spec.shared.warmup_ms.to_string());
        if let Some(v) = &spec.shared.symbols {
            cmd.arg("--symbols").arg(v);
        }
        if let Some(v) = &spec.shared.bind {
            cmd.arg("--bind").arg(v);
        }
    } else {
        cmd.arg("--parquet")
            .arg(spec.shared.parquet.as_ref().unwrap());
        if let Some(dir) = &spec.shared.funding_catalog {
            cmd.arg("--funding-catalog").arg(dir);
        }
    }
    if let Some(chunk) = spec.shared.chunk_frames {
        cmd.arg("--chunk-frames").arg(chunk.to_string());
    }
    cmd.arg("--from")
        .arg(window.from_ms.to_string())
        .arg("--to")
        .arg(window.to_ms.to_string())
        .arg("--balance")
        .arg(spec.shared.balance.to_string())
        .arg("--latency-ms")
        .arg(spec.shared.latency_ms.to_string())
        .arg("--strategy")
        .arg(&spec.strategy)
        .arg("--return-bucket-ms")
        .arg(spec.return_bucket_ms.to_string())
        .arg("--json");

    if let Some(symbol) = &spec.shared.symbol {
        cmd.arg("--symbol").arg(symbol);
    }
    if let Some(indicators) = &spec.shared.indicators {
        cmd.arg("--indicators").arg(indicators);
    }
    if let Some(cap) = spec.shared.max_order_notional {
        cmd.arg("--max-order-notional").arg(cap.to_string());
    }
    if let Some(cap) = spec.shared.max_market_exposure {
        cmd.arg("--max-market-exposure").arg(cap.to_string());
    }
    for (key, value) in params {
        cmd.arg("--param").arg(format!("{key}={value}"));
    }

    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut contained = platform_cancel::ContainedChild::spawn(&mut cmd)
        .map_err(|err| format!("Failed to spawn {}: {err}", spec.runner_bin.display()))?;

    let mut child_stdout = contained
        .child
        .stdout
        .take()
        .ok_or_else(|| "Failed to capture velo-runner stdout".to_owned())?;
    let mut child_stderr = contained
        .child
        .stderr
        .take()
        .ok_or_else(|| "Failed to capture velo-runner stderr".to_owned())?;

    let wake_pair = Arc::new((Mutex::new(PipeDoneState::default()), Condvar::new()));
    let wake_stdout = Arc::clone(&wake_pair);
    let wake_stderr = Arc::clone(&wake_pair);

    let (status, stdout_bytes, stderr_bytes, was_cancelled) = thread::scope(|scope| {
        let out_handle = scope.spawn(move || {
            let mut buf = Vec::new();
            let _ = child_stdout.read_to_end(&mut buf);
            let (lock, cv) = &*wake_stdout;
            if let Ok(mut state) = lock.lock() {
                state.stdout_done = true;
                cv.notify_all();
            }
            buf
        });
        let err_handle = scope.spawn(move || {
            let mut buf = Vec::new();
            let _ = child_stderr.read_to_end(&mut buf);
            let (lock, cv) = &*wake_stderr;
            if let Ok(mut state) = lock.lock() {
                state.stderr_done = true;
                cv.notify_all();
            }
            buf
        });

        let (wait_status, cancelled) = contained.wait_pipes_or_cancel(&wake_pair);

        let stdout_bytes = out_handle.join().unwrap_or_default();
        let stderr_bytes = err_handle.join().unwrap_or_default();
        let final_status = match wait_status {
            Ok(Some(st)) => Ok(st),
            Ok(None) => contained
                .child
                .wait()
                .map_err(|err| format!("Failed reaping velo-runner: {err}")),
            Err(err) => Err(err),
        };
        (final_status, stdout_bytes, stderr_bytes, cancelled)
    });

    if was_cancelled || OPT_CANCELLED.load(AtomicOrdering::Acquire) {
        return Err("cancelled".to_owned());
    }

    let status = status?;
    let stderr_text = String::from_utf8_lossy(&stderr_bytes).trim().to_owned();
    let parsed = serde_json::from_slice::<RunnerJsonOutput>(&stdout_bytes);

    match (status.success(), parsed) {
        (true, Ok(payload)) if payload.status == "completed" => {
            if payload.summary.metrics.frames == 0 {
                return Err("window contained zero market frames".to_owned());
            }
            let accounting = if spec.shared.funding_catalog.is_some() {
                payload
                    .summary
                    .funding_catalog
                    .ok_or("missing funding catalog in runner summary")?
            } else {
                payload.accounting
            };
            if (spec.shared.data_dir.is_some() || spec.shared.funding_catalog.is_some())
                && accounting
                    .manifest
                    .as_ref()
                    .is_none_or(|m| m["funding"] != "required")
            {
                return Err("missing required funding mode in runner manifest".into());
            }
            if spec.shared.funding_catalog.is_some()
                && accounting.manifest.as_ref().is_none_or(|m| {
                    m["funding_catalog_sha256"].as_str().is_none_or(|hash| {
                        hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit())
                    })
                })
            {
                return Err("missing funding catalog digest in runner manifest".into());
            }
            let mut metrics = metrics_from_runner(
                &payload.summary.metrics,
                payload.return_stats.as_ref(),
                spec.shared.balance,
                window,
            )?;
            metrics.manifest = accounting.manifest;
            metrics.ledger = accounting.ledger;
            metrics.attribution = accounting.attribution;
            Ok(metrics)
        }
        (_, Ok(payload)) => {
            let fault_msg = payload
                .strategies
                .iter()
                .find_map(|s| s.last_error.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let detail = match (fault_msg, stderr_text.is_empty()) {
                (Some(fault), true) => fault.to_owned(),
                (Some(fault), false) if stderr_text.contains(fault) => stderr_text,
                (Some(fault), false) => format!("{fault} ({stderr_text})"),
                (None, false) => stderr_text,
                (None, true) => format!("velo-runner failed with status {status}"),
            };
            Err(detail)
        }
        (_, Err(parse_err)) => {
            if !stderr_text.is_empty() {
                Err(stderr_text)
            } else {
                Err(format!(
                    "velo-runner exited with status {status} and invalid JSON output: {parse_err}"
                ))
            }
        }
    }
}

fn run_phase1_pool(
    spec: &RunnerSpec,
    grid: &[BTreeMap<String, String>],
    windows: &SplitWindows,
    jobs: usize,
) -> Vec<TrialReport> {
    let total = grid.len();
    let results: Vec<Mutex<Option<TrialReport>>> = (0..total).map(|_| Mutex::new(None)).collect();
    let next_idx = AtomicUsize::new(0);
    let worker_count = jobs.min(total).max(1);

    thread::scope(|scope| {
        for _ in 0..worker_count {
            let next_idx = &next_idx;
            let results = &results;
            scope.spawn(move || {
                loop {
                    if OPT_CANCELLED.load(AtomicOrdering::Acquire) {
                        break;
                    }
                    let idx = next_idx.fetch_add(1, AtomicOrdering::Relaxed);
                    if idx >= total {
                        break;
                    }
                    let params = &grid[idx];
                    let train_res = spawn_and_collect_window(spec, windows.train, params);
                    if OPT_CANCELLED.load(AtomicOrdering::Acquire) {
                        break;
                    }
                    let report = match train_res {
                        Ok(train_metrics) => {
                            if let Some(val_win) = windows.validate {
                                match spawn_and_collect_window(spec, val_win, params) {
                                    Ok(val_metrics) => TrialReport {
                                        rank: 0,
                                        trial_id: idx + 1,
                                        params: params.clone(),
                                        status: "completed".to_owned(),
                                        error: None,
                                        train: Some(train_metrics),
                                        validate: Some(val_metrics),
                                        holdout: None,
                                        holdout_status: None,
                                        holdout_error: None,
                                    },
                                    Err(err) => TrialReport {
                                        rank: 0,
                                        trial_id: idx + 1,
                                        params: params.clone(),
                                        status: "failed".to_owned(),
                                        error: Some(format!("validate window failed: {err}")),
                                        train: Some(train_metrics),
                                        validate: None,
                                        holdout: None,
                                        holdout_status: None,
                                        holdout_error: None,
                                    },
                                }
                            } else {
                                TrialReport {
                                    rank: 0,
                                    trial_id: idx + 1,
                                    params: params.clone(),
                                    status: "completed".to_owned(),
                                    error: None,
                                    train: Some(train_metrics),
                                    validate: None,
                                    holdout: None,
                                    holdout_status: None,
                                    holdout_error: None,
                                }
                            }
                        }
                        Err(err) => TrialReport {
                            rank: 0,
                            trial_id: idx + 1,
                            params: params.clone(),
                            status: "failed".to_owned(),
                            error: Some(err),
                            train: None,
                            validate: None,
                            holdout: None,
                            holdout_status: None,
                            holdout_error: None,
                        },
                    };
                    *results[idx].lock().unwrap() = Some(report);
                }
            });
        }
    });

    results
        .into_iter()
        .enumerate()
        .map(|(idx, slot)| {
            slot.into_inner().unwrap().unwrap_or_else(|| TrialReport {
                rank: 0,
                trial_id: idx + 1,
                params: grid[idx].clone(),
                status: "failed".to_owned(),
                error: Some("cancelled".to_owned()),
                train: None,
                validate: None,
                holdout: None,
                holdout_status: None,
                holdout_error: None,
            })
        })
        .collect()
}

fn run_phase2_holdout_pool(
    spec: &RunnerSpec,
    trials: &mut [TrialReport],
    top_indices: &[usize],
    holdout_window: TimeWindow,
    jobs: usize,
) {
    if top_indices.is_empty() {
        return;
    }
    let count = top_indices.len();
    let params_list: Vec<BTreeMap<String, String>> = top_indices
        .iter()
        .map(|&idx| trials[idx].params.clone())
        .collect();
    let outcomes: Vec<Mutex<Option<Result<WindowMetrics, String>>>> =
        (0..count).map(|_| Mutex::new(None)).collect();
    let next_idx = AtomicUsize::new(0);
    let worker_count = jobs.min(count).max(1);

    thread::scope(|scope| {
        for _ in 0..worker_count {
            let next_idx = &next_idx;
            let outcomes = &outcomes;
            let params_list = &params_list;
            scope.spawn(move || {
                loop {
                    if OPT_CANCELLED.load(AtomicOrdering::Acquire) {
                        break;
                    }
                    let pos = next_idx.fetch_add(1, AtomicOrdering::Relaxed);
                    if pos >= count {
                        break;
                    }
                    let res = spawn_and_collect_window(spec, holdout_window, &params_list[pos]);
                    if OPT_CANCELLED.load(AtomicOrdering::Acquire) {
                        break;
                    }
                    *outcomes[pos].lock().unwrap() = Some(res);
                }
            });
        }
    });

    for (pos, &trial_idx) in top_indices.iter().enumerate() {
        if let Some(outcome) = outcomes[pos].lock().unwrap().take() {
            match outcome {
                Ok(metrics) => {
                    trials[trial_idx].holdout = Some(metrics);
                    trials[trial_idx].holdout_status = Some("completed".to_owned());
                    trials[trial_idx].holdout_error = None;
                }
                Err(err) => {
                    trials[trial_idx].holdout = None;
                    trials[trial_idx].holdout_status = Some("failed".to_owned());
                    trials[trial_idx].holdout_error = Some(err);
                }
            }
        }
    }
}

fn format_params_inline(params: &BTreeMap<String, String>) -> String {
    params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn fmt_opt_f64(value: Option<f64>) -> String {
    value.map_or_else(|| "-".to_owned(), |v| format!("{v:.4}"))
}

fn write_human_report(report: &OptReport) -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "Parameter Optimization Summary ({})", report.status)?;
    writeln!(out, "  {:<24} {}", "Strategy", report.strategy)?;
    writeln!(out, "  {:<24} {}", "Parquet", report.parquet)?;
    writeln!(
        out,
        "  {:<24} {} (selection window: {})",
        "Metric", report.metric, report.selection_window
    )?;
    writeln!(
        out,
        "  {:<24} total={} completed={} failed={} jobs={}",
        "Trials", report.total_trials, report.completed_trials, report.failed_trials, report.jobs
    )?;
    writeln!(
        out,
        "  {:<24} [{} .. {})",
        "Train Window (ms)", report.windows.train.from_ms, report.windows.train.to_ms
    )?;
    if let Some(v) = report.windows.validate {
        writeln!(
            out,
            "  {:<24} [{} .. {})",
            "Validate Window (ms)", v.from_ms, v.to_ms
        )?;
    }
    if let Some(h) = report.windows.holdout {
        writeln!(
            out,
            "  {:<24} [{} .. {}) (requested={} completed={} failed={})",
            "Holdout Window (ms)",
            h.from_ms,
            h.to_ms,
            report.holdout_trials,
            report.holdout_completed_trials,
            report.holdout_failed_trials
        )?;
    }

    let use_validate = report.windows.validate.is_some();
    let has_holdout = report.windows.holdout.is_some();

    if !report.top_trials.is_empty() {
        writeln!(
            out,
            "\nTop Trials (ranked by {} on {})",
            report.metric, report.selection_window
        )?;
        if has_holdout {
            writeln!(
                out,
                "  {:>4}  {:<28} {:>12} {:>9} {:>10} {:>8} {:>8} {:>6} | {:>12} {:>9} {:>8}",
                "Rank",
                "Params",
                "Sel PnL",
                "Sel Ret%",
                "Sel MaxDD",
                "Sel Shp",
                "Sel Cal",
                "Trades",
                "Hold PnL",
                "Hold Ret%",
                "Hold Shp"
            )?;
        } else {
            writeln!(
                out,
                "  {:>4}  {:<28} {:>12} {:>9} {:>10} {:>8} {:>8} {:>6}",
                "Rank",
                "Params",
                "Sel PnL",
                "Sel Ret%",
                "Sel MaxDD",
                "Sel Shp",
                "Sel Cal",
                "Trades"
            )?;
        }
        for trial in &report.top_trials {
            let sel = if use_validate {
                trial.validate.as_ref()
            } else {
                trial.train.as_ref()
            };
            let params_str = format_params_inline(&trial.params);
            if let Some(m) = sel {
                if has_holdout {
                    let (h_pnl, h_ret, h_shp) = if trial.holdout_status.as_deref() == Some("failed")
                    {
                        (
                            "FAILED".to_owned(),
                            "FAILED".to_owned(),
                            "FAILED".to_owned(),
                        )
                    } else if let Some(hm) = trial.holdout.as_ref() {
                        (
                            hm.net_pnl.to_string(),
                            format!("{:.2}%", hm.return_pct),
                            fmt_opt_f64(hm.sharpe),
                        )
                    } else {
                        ("-".to_owned(), "-".to_owned(), "-".to_owned())
                    };
                    writeln!(
                        out,
                        "  {:>4}  {:<28} {:>12} {:>8.2}% {:>10} {:>8} {:>8} {:>6} | {:>12} {:>9} {:>8}",
                        trial.rank,
                        params_str,
                        m.net_pnl,
                        m.return_pct,
                        m.max_drawdown,
                        fmt_opt_f64(m.sharpe),
                        fmt_opt_f64(m.calmar),
                        m.trades,
                        h_pnl,
                        h_ret,
                        h_shp
                    )?;
                } else {
                    writeln!(
                        out,
                        "  {:>4}  {:<28} {:>12} {:>8.2}% {:>10} {:>8} {:>8} {:>6}",
                        trial.rank,
                        params_str,
                        m.net_pnl,
                        m.return_pct,
                        m.max_drawdown,
                        fmt_opt_f64(m.sharpe),
                        fmt_opt_f64(m.calmar),
                        m.trades
                    )?;
                }
            }
        }
    }

    if report.failed_trials > 0 {
        writeln!(out, "\nFailed Trials ({})", report.failed_trials)?;
        for trial in report.trials.iter().filter(|t| t.status != "completed") {
            writeln!(
                out,
                "  #{:<3} [{}] {}",
                trial.trial_id,
                format_params_inline(&trial.params),
                trial.error.as_deref().unwrap_or("failed")
            )?;
        }
    }

    if report.holdout_failed_trials > 0 {
        writeln!(out, "\nHoldout Failures ({})", report.holdout_failed_trials)?;
        for trial in report
            .top_trials
            .iter()
            .filter(|t| t.holdout_status.as_deref() == Some("failed"))
        {
            writeln!(
                out,
                "  rank={} #{:<3} [{}] {}",
                trial.rank,
                trial.trial_id,
                format_params_inline(&trial.params),
                trial.holdout_error.as_deref().unwrap_or("holdout failed")
            )?;
        }
    }

    writeln!(
        out,
        "\nSharpe methodology: bucket_ms={}, annualization_periods_per_year={:.2}, basis={}, gap_handling={}",
        report.sharpe_methodology.bucket_ms,
        report.sharpe_methodology.annualization_periods_per_year,
        report.sharpe_methodology.basis,
        report.sharpe_methodology.gap_handling
    )?;
    writeln!(
        out,
        "Calmar methodology: annualization_ms_per_year={:.0}, basis={}",
        report.calmar_methodology.annualization_ms_per_year, report.calmar_methodology.basis
    )?;
    out.flush()
}

pub fn run(args: impl Iterator<Item = OsString>) -> Result<i32, Box<dyn Error>> {
    let mut argv = vec![OsString::from("velo backtest opt")];
    argv.extend(args);
    let mut parsed = match OptArgs::try_parse_from(argv) {
        Ok(args) => args,
        Err(err) => {
            let kind = err.kind();
            let _ = err.print();
            return Ok(
                if matches!(kind, ErrorKind::DisplayHelp | ErrorKind::DisplayVersion) {
                    0
                } else {
                    2
                },
            );
        }
    };

    if let Some(path) = &parsed.shared.manifest {
        let run = velo_command::manifest::RunFile::load(path)?;
        parsed.strategies.push(run.strategy);
        parsed.params.extend(run.params);
        let shared = &mut parsed.shared;
        shared.funding = run.funding;
        shared.data_dir = Some(run.data_dir);
        shared.symbols = run.symbols.map(|s| s.join(","));
        shared.bind = run.bind;
        shared.seed = run.seed;
        shared.from = run.from;
        shared.to = run.to;
        shared.warmup_ms = run.warmup_ms;
        shared.latency_ms = run.latency_ms;
        if let Some(balance) = run.balance {
            shared.balance = balance;
        }
        shared.indicators = run.indicators;
        shared.max_order_notional = run.max_order_notional;
        shared.max_market_exposure = run.max_market_exposure;
    }
    if parsed.shared.funding == velo_command::manifest::FundingMode::Disabled {
        return Err("funding=disabled is an unranked experiment, use bt run".into());
    }
    if parsed.strategies.len() > 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "`velo backtest opt` requires a single --strategy file; multiple --strategy arguments were provided",
        )
        .into());
    }
    let strategy = parsed.strategies[0].clone();
    if !strategy.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("Strategy file not found: {}", strategy.display()),
        )
        .into());
    }
    let input = parsed
        .shared
        .data_dir
        .as_ref()
        .or(parsed.shared.parquet.as_ref())
        .ok_or("expected --manifest, --data-dir or --parquet")?;
    if parsed.shared.data_dir.is_some() {
        if let Some(bind) = &parsed.shared.bind {
            if matches!(
                velo_command::binding::BindingSpec::parse(bind)?,
                velo_command::binding::BindingSpec::Roles(_)
            ) {
                return Err("multi-role execution requires P0-3b".into());
            }
        } else if parsed.shared.symbols.is_none() {
            return Err("missing --symbols or --bind".into());
        }
        if !input.join("catalog.json").is_file() {
            return Err("missing catalog.json".into());
        }
    } else if !input.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("Input Parquet file not found: {}", input.display()),
        )
        .into());
    }

    let windows = resolve_windows(
        parsed.shared.from,
        parsed.shared.to,
        parsed.split.as_deref(),
    )
    .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;

    let grid = expand_param_grid(&parsed.params, parsed.max_trials)
        .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;

    let runner_bin = crate::resolve_velo_runner()?;
    let jobs = parsed.jobs.unwrap_or_else(default_jobs);

    let _cancel_guard = platform_cancel::CancelGuard::install()?;

    let spec = RunnerSpec {
        runner_bin,
        strategy: strategy.clone(),
        shared: parsed.shared.clone(),
        return_bucket_ms: parsed.return_bucket_ms,
    };

    // Phase 1: Evaluate all parameter combinations on train (and validate if configured).
    // Holdout is strictly never executed or inspected during Phase 1 selection.
    let mut trials = run_phase1_pool(&spec, &grid, &windows, jobs);

    if OPT_CANCELLED.load(AtomicOrdering::Acquire) {
        eprintln!("velo: optimization cancelled by user");
        return Ok(CANCEL_EXIT_CODE);
    }

    let use_validate = windows.validate.is_some();
    rank_trials(&mut trials, parsed.metric, use_validate);

    // Phase 2: Evaluate ONLY the top min(top, completed_trials) trials once on holdout.
    // Ranking from Phase 1 is finalized and never re-sorted by holdout.
    let top_indices: Vec<usize> = trials
        .iter()
        .enumerate()
        .filter(|(_, t)| t.status == "completed")
        .take(parsed.top)
        .map(|(idx, _)| idx)
        .collect();

    if let Some(holdout_window) = windows.holdout {
        run_phase2_holdout_pool(&spec, &mut trials, &top_indices, holdout_window, jobs);
    }

    if OPT_CANCELLED.load(AtomicOrdering::Acquire) {
        eprintln!("velo: optimization cancelled by user");
        return Ok(CANCEL_EXIT_CODE);
    }

    let completed_trials = trials.iter().filter(|t| t.status == "completed").count();
    let failed_trials = trials.len() - completed_trials;
    let top_trials: Vec<TrialReport> = top_indices
        .into_iter()
        .map(|idx| trials[idx].clone())
        .collect();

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
        strategy: strategy.display().to_string(),
        parquet: input.display().to_string(),
        metric: parsed.metric.as_str().to_owned(),
        selection_window: if use_validate { "validate" } else { "full" }.to_owned(),
        jobs,
        top: parsed.top,
        total_trials: trials.len(),
        completed_trials,
        failed_trials,
        holdout_trials,
        holdout_completed_trials,
        holdout_failed_trials,
        windows,
        sharpe_methodology: SharpeMethodology {
            bucket_ms: parsed.return_bucket_ms,
            annualization_periods_per_year: YEAR_MS / (parsed.return_bucket_ms as f64),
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

    if parsed.json {
        let encoded = serde_json::to_string_pretty(&report)?;
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "{encoded}")?;
        stdout.flush()?;
    } else {
        write_human_report(&report)?;
    }

    Ok(exit_code)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_metrics(
        net_pnl: &str,
        return_pct: &str,
        max_drawdown: &str,
        sharpe: Option<f64>,
        calmar: Option<f64>,
    ) -> WindowMetrics {
        WindowMetrics {
            manifest: None,
            ledger: None,
            attribution: None,
            net_pnl: Decimal::from_str_exact(net_pnl).unwrap(),
            return_pct: Decimal::from_str_exact(return_pct).unwrap(),
            annualized_return_pct: None,
            fees: Decimal::ZERO,
            funding_cashflow: Decimal::ZERO,
            max_drawdown: Decimal::from_str_exact(max_drawdown).unwrap(),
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
        validate: Option<WindowMetrics>,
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
            validate,
            holdout: None,
            holdout_status: None,
            holdout_error: None,
        }
    }

    #[test]
    fn exact_decimal_range_expansion_has_zero_float_drift() {
        let grid = expand_param_grid(&["spread=0.01..0.05:0.01".to_owned()], 100).unwrap();
        let vals: Vec<&str> = grid.iter().map(|m| m["spread"].as_str()).collect();
        assert_eq!(vals, vec!["0.01", "0.02", "0.03", "0.04", "0.05"]);

        let grid_int = expand_param_grid(&["fast=5..30:5".to_owned()], 100).unwrap();
        let vals_int: Vec<&str> = grid_int.iter().map(|m| m["fast"].as_str()).collect();
        assert_eq!(vals_int, vec!["5", "10", "15", "20", "25", "30"]);

        let grid_neg = expand_param_grid(&["bias=-0.02..0.02:0.02".to_owned()], 100).unwrap();
        let vals_neg: Vec<&str> = grid_neg.iter().map(|m| m["bias"].as_str()).collect();
        assert_eq!(vals_neg, vec!["-0.02", "0", "0.02"]);
    }

    #[test]
    fn grid_cartesian_product_is_lexicographical_by_param_name() {
        let grid = expand_param_grid(
            &[
                "z_mode=fast,slow".to_owned(),
                "a_fast=5..10:5".to_owned(),
                "m_fixed=20".to_owned(),
            ],
            100,
        )
        .unwrap();
        assert_eq!(grid.len(), 4);
        let tuples: Vec<(&str, &str, &str)> = grid
            .iter()
            .map(|m| {
                (
                    m["a_fast"].as_str(),
                    m["m_fixed"].as_str(),
                    m["z_mode"].as_str(),
                )
            })
            .collect();
        assert_eq!(
            tuples,
            vec![
                ("5", "20", "fast"),
                ("5", "20", "slow"),
                ("10", "20", "fast"),
                ("10", "20", "slow"),
            ]
        );
    }

    #[test]
    fn grid_expansion_rejects_malformed_duplicate_step_zero_and_max_trials() {
        assert!(expand_param_grid(&[], 10).is_err());
        assert!(expand_param_grid(&["bad_no_eq".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["=5".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=1,,2".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=1,".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=1..5".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=1..5:0".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=1..5:-1".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=10..5:1".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=1".to_owned(), "a=2".to_owned()], 10).is_err());
        assert!(expand_param_grid(&["a=1..5:1".to_owned(), "b=1..5:1".to_owned()], 20).is_err());
        // Huge range should fail cleanly against max_trials without OOM
        assert!(expand_param_grid(&["a=0..1000000:0.0001".to_owned()], 50).is_err());
    }

    #[test]
    fn split_parsing_and_disjoint_window_partitioning() {
        let w3 = resolve_windows(Some(1000), Some(2000), Some("60/20/20")).unwrap();
        assert_eq!(
            w3.train,
            TimeWindow {
                from_ms: 1000,
                to_ms: 1600
            }
        );
        assert_eq!(
            w3.validate,
            Some(TimeWindow {
                from_ms: 1600,
                to_ms: 1800
            })
        );
        assert_eq!(
            w3.holdout,
            Some(TimeWindow {
                from_ms: 1800,
                to_ms: 2000
            })
        );

        let w2 = resolve_windows(Some(1000), Some(2000), Some("70/30")).unwrap();
        assert_eq!(
            w2.train,
            TimeWindow {
                from_ms: 1000,
                to_ms: 1700
            }
        );
        assert_eq!(
            w2.validate,
            Some(TimeWindow {
                from_ms: 1700,
                to_ms: 2000
            })
        );
        assert_eq!(w2.holdout, None);

        // Missing from/to or invalid bounds
        assert!(resolve_windows(None, Some(2000), Some("70/30")).is_err());
        assert!(resolve_windows(Some(1000), None, Some("70/30")).is_err());
        assert!(resolve_windows(Some(2000), Some(2000), Some("70/30")).is_err());
        assert!(resolve_windows(Some(2000), Some(1000), Some("70/30")).is_err());
        // Narrow range cannot produce 3 non-empty intervals
        assert!(resolve_windows(Some(1000), Some(1002), Some("60/20/20")).is_err());
        // Invalid weights
        assert!(resolve_windows(Some(1000), Some(2000), Some("50/40")).is_err());
        assert!(resolve_windows(Some(1000), Some(2000), Some("100/0")).is_err());
        assert!(resolve_windows(Some(1000), Some(2000), Some("25/25/25/25")).is_err());
        assert!(resolve_windows(Some(1000), Some(2000), Some("abc/def")).is_err());
    }

    #[test]
    fn ranking_and_deterministic_tie_breakers_across_all_metrics() {
        // Sharpe ranking: Some(score) > None; tie-breakers net_pnl desc -> max_dd asc -> params asc
        let mut trials = vec![
            mk_trial(1, &[("k", "b")], "failed", None, None),
            mk_trial(
                2,
                &[("k", "c")],
                "completed",
                Some(mk_metrics("50", "5", "10", None, None)),
                None,
            ),
            mk_trial(
                3,
                &[("k", "d")],
                "completed",
                Some(mk_metrics("100", "10", "20", Some(1.5), Some(0.5))),
                None,
            ),
            mk_trial(
                4,
                &[("k", "a")],
                "completed",
                Some(mk_metrics("100", "10", "10", Some(1.5), Some(1.0))),
                None,
            ),
            mk_trial(
                5,
                &[("k", "e")],
                "completed",
                Some(mk_metrics("20", "2", "5", Some(2.0), Some(0.4))),
                None,
            ),
        ];

        rank_trials(&mut trials, OptMetric::Sharpe, false);
        let ids: Vec<usize> = trials.iter().map(|t| t.trial_id).collect();
        // #5 (sharpe 2.0) -> #4 (sharpe 1.5, pnl 100, dd 10) -> #3 (sharpe 1.5, pnl 100, dd 20)
        // -> #2 (sharpe None) -> #1 (failed)
        assert_eq!(ids, vec![5, 4, 3, 2, 1]);
        assert_eq!(trials[0].rank, 1);
        assert_eq!(trials[4].rank, 5);

        // MaxDrawdown: ascending (lower drawdown better), failed last
        rank_trials(&mut trials, OptMetric::MaxDrawdown, false);
        let ids_dd: Vec<usize> = trials.iter().map(|t| t.trial_id).collect();
        // dd=5 (#5), dd=10 pnl=100 (#4), dd=10 pnl=50 (#2), dd=20 (#3), failed (#1)
        assert_eq!(ids_dd, vec![5, 4, 2, 3, 1]);

        // Calmar: Some desc > None, failed last
        rank_trials(&mut trials, OptMetric::Calmar, false);
        let ids_cal: Vec<usize> = trials.iter().map(|t| t.trial_id).collect();
        // calmar=1.0 (#4), 0.5 (#3), 0.4 (#5), None (#2), failed (#1)
        assert_eq!(ids_cal, vec![4, 3, 5, 2, 1]);

        // ReturnPct & NetPnl: desc, tie-break dd asc -> params asc
        let mut tie_trials = vec![
            mk_trial(
                1,
                &[("k", "b")],
                "completed",
                Some(mk_metrics("100", "10", "5", None, None)),
                None,
            ),
            mk_trial(
                2,
                &[("k", "a")],
                "completed",
                Some(mk_metrics("100", "10", "5", None, None)),
                None,
            ),
        ];
        rank_trials(&mut tie_trials, OptMetric::NetPnl, false);
        assert_eq!(tie_trials[0].params["k"], "a");
        assert_eq!(tie_trials[1].params["k"], "b");

        rank_trials(&mut tie_trials, OptMetric::ReturnPct, false);
        assert_eq!(tie_trials[0].params["k"], "a");
        assert_eq!(tie_trials[1].params["k"], "b");
    }

    #[test]
    fn decimal_range_rejects_precision_loss_and_handles_max_min_endpoints() {
        // Reviewer's precision-loss case must return an explicit error instead of silent rounding/duplicates.
        let rounded = expand_param_grid(
            &["p=9..9.000000000000000000000000001:0.0000000000000000000000000001".to_owned()],
            100,
        );
        assert!(
            rounded.is_err(),
            "range requiring >28 sig digits must error instead of silently rounding: {rounded:?}"
        );

        // Single-point Decimal::MAX..Decimal::MAX:1 succeeds without overflow.
        let max_s = Decimal::MAX.to_string();
        let max_grid = expand_param_grid(&[format!("p={max_s}..{max_s}:1")], 10).unwrap();
        assert_eq!(max_grid.len(), 1);
        assert_eq!(max_grid[0]["p"], max_s);

        // Single-point Decimal::MIN..Decimal::MIN:1 succeeds without overflow.
        let min_s = Decimal::MIN.to_string();
        let min_grid = expand_param_grid(&[format!("p={min_s}..{min_s}:1")], 10).unwrap();
        assert_eq!(min_grid.len(), 1);
        assert_eq!(min_grid[0]["p"], min_s);

        // (Decimal::MAX - 1)..Decimal::MAX:2 emits [Decimal::MAX - 1] cleanly without overflow.
        let max_minus_1 = (Decimal::MAX - Decimal::ONE).to_string();
        let step2_grid = expand_param_grid(&[format!("p={max_minus_1}..{max_s}:2")], 10).unwrap();
        assert_eq!(step2_grid.len(), 1);
        assert_eq!(step2_grid[0]["p"], max_minus_1);

        // Reviewer Round-2 representable one-point grids:
        let max_small_step =
            expand_param_grid(&[format!("p={max_s}..{max_s}:0.0000000001")], 10).unwrap();
        assert_eq!(max_small_step.len(), 1);
        assert_eq!(max_small_step[0]["p"], max_s);

        let tiny_span_big_step = expand_param_grid(
            &["p=0..0.0000000000000000000000000001:100000000000".to_owned()],
            10,
        )
        .unwrap();
        assert_eq!(tiny_span_big_step.len(), 1);
        assert_eq!(tiny_span_big_step[0]["p"], "0");
    }

    #[test]
    fn calmar_uses_peak_relative_drawdown_pct_and_linearized_annualized_return() {
        use nautilus_model::types::{Currency, Money};

        // Reviewer's exact equal-duration paths:
        //   Path A: 100 -> 200 -> 160 -> 200 (abs DD $40, peak-relative DD 20%)
        //   Path B: 100 -> 120 -> 90  -> 200 (abs DD $30, peak-relative DD 25%)
        let window = TimeWindow {
            from_ms: 0,
            to_ms: 30 * 86_400_000, // 30 days
        };
        let init = Money::from_decimal_exact(Decimal::from(100), Currency::USDC()).unwrap();
        let final_eq = Money::from_decimal_exact(Decimal::from(200), Currency::USDC()).unwrap();

        let summary_a = BacktestSummary {
            frames: 10,
            initial_balance: Some(init),
            final_balance: Some(final_eq),
            final_equity: Some(final_eq),
            max_drawdown: Decimal::from(40),
            ..BacktestSummary::default()
        };
        let stats_a = RunnerReturnStats {
            bucket_ms: 86_400_000,
            sample_count: 30,
            mean_return: Some(0.02),
            std_dev: Some(0.05),
            annualization_periods_per_year: 365.0,
            sharpe: Some(1.0),
            sharpe_unavailable_reason: None,
            peak_drawdown_pct: Some(Decimal::from(20)),
        };

        let summary_b = BacktestSummary {
            frames: 10,
            initial_balance: Some(init),
            final_balance: Some(final_eq),
            final_equity: Some(final_eq),
            max_drawdown: Decimal::from(30),
            ..BacktestSummary::default()
        };
        let stats_b = RunnerReturnStats {
            bucket_ms: 86_400_000,
            sample_count: 30,
            mean_return: Some(0.02),
            std_dev: Some(0.05),
            annualization_periods_per_year: 365.0,
            sharpe: Some(1.0),
            sharpe_unavailable_reason: None,
            peak_drawdown_pct: Some(Decimal::from(25)),
        };

        let metrics_a =
            metrics_from_runner(&summary_a, Some(&stats_a), Decimal::from(100), window).unwrap();
        let metrics_b =
            metrics_from_runner(&summary_b, Some(&stats_b), Decimal::from(100), window).unwrap();

        // Missing peak_drawdown_pct from an incompatible older runner must error instead of falling back.
        let mut legacy_stats = stats_a.clone();
        legacy_stats.peak_drawdown_pct = None;
        let legacy_err =
            metrics_from_runner(&summary_a, Some(&legacy_stats), Decimal::from(100), window);
        assert!(
            legacy_err
                .as_ref()
                .is_err_and(|e| e.contains("missing peak_drawdown_pct")),
            "expected missing peak_drawdown_pct error, got {legacy_err:?}"
        );
        let no_stats_err = metrics_from_runner(&summary_a, None, Decimal::from(100), window);
        assert!(
            no_stats_err
                .as_ref()
                .is_err_and(|e| e.contains("missing peak_drawdown_pct")),
            "expected missing peak_drawdown_pct error when return_stats is None, got {no_stats_err:?}"
        );

        assert_eq!(metrics_a.max_drawdown_pct, Decimal::from(20));
        assert_eq!(metrics_b.max_drawdown_pct, Decimal::from(25));
        assert!(metrics_a.calmar.unwrap() > metrics_b.calmar.unwrap());

        let mut trials = vec![
            mk_trial(1, &[("path", "b")], "completed", Some(metrics_b), None),
            mk_trial(2, &[("path", "a")], "completed", Some(metrics_a), None),
        ];
        rank_trials(&mut trials, OptMetric::Calmar, false);
        assert_eq!(
            trials[0].params["path"], "a",
            "20% peak-relative DD path must outrank 25% peak-relative DD path under --metric calmar"
        );
    }
}
