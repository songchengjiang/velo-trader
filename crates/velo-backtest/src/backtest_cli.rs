// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stateless headless parallel backtest CLI (`velo strat bt run` / `velo strat bt opt`).

use std::{
    collections::BTreeMap,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::JobError::{self, InvalidInput};
use crate::analytics::{self, Cycle, Point};
use crate::execution::host::{
    BacktestHostHandle, BacktestReturnStats, BacktestRunConfig, MountedBacktestStrategy,
    MountedHandler, validate_historical_instrument,
};
use crate::replay::single_file_streams;
use crate::replay::{BacktestDataSource, BacktestDataStream, MarketStreams};
use crate::replay::{ReplayBacktestSource, hyperliquid_simulated_venue_spec_with_params};
use crate::{
    data::{Catalog, ReplayReader},
    replay::{DEFAULT_CHUNK_FRAMES, Dataset},
};
use clap::{Args, Parser, Subcommand};
use nautilus_model::{
    identifiers::{StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    reports::FillReport,
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::watch;
use velo_command::jobs::StreamKind;
use velo_command::{
    manifest::{BarSource, FundingMode, RunFile},
    protocol::{BacktestState, BacktestSummary},
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine_core::{
    bridge::{BridgeSubscriptions, BridgeTelemetry},
    risk_guard::VeloRiskGuard,
    strategy_staging::stage,
};
use velo_ts_runtime::RuntimeGuardConfig;
use velo_venues_core::funding::{FundingPlan, MarkPriceSource};
use velo_venues_core::{SimExecutionParams, default_decoder_for_venue};

use crate::in_process_ts::SyncDirectDriverFactory;

#[derive(Parser, Debug)]
#[command(
    name = "velo strat bt",
    version,
    about = "Velo TypeScript strategy runtime and headless parallel backtest runner"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run a stateless in-process V8 backtest over historical market data.
    Run(Box<RunArgs>),
    /// Run a shared-memory in-process parallel parameter optimization over historical market data.
    Opt(Box<crate::optimization::OptArgs>),
}

#[derive(Clone, Debug, Args)]
pub struct MarketArgs {
    /// Raw catalog streams (e.g. l2,trades or quotes,bar:1m). Defaults to all available streams.
    #[arg(long = "data", requires = "data_dir", conflicts_with_all = ["manifest", "parquet", "symbol", "funding_catalog"],
          value_name = "STREAMS", value_delimiter = ',', value_parser = clap::builder::NonEmptyStringValueParser::new())]
    pub market_data: Vec<String>,
    /// Bar intervals with optional last, mid, bid or ask prices (e.g. 1m,5m:mid,15m:last).
    #[arg(long, conflicts_with = "manifest", value_name = "INTERVALS", value_delimiter = ',',
          value_parser = clap::builder::NonEmptyStringValueParser::new())]
    pub bars: Vec<String>,
    /// Choose how to resolve requested bars for the entire run.
    #[arg(long, conflicts_with = "manifest", value_enum, default_value_t = BarSource::Auto)]
    pub bar_source: BarSource,
}

impl MarketArgs {
    /// A single-file cache holds only raw L2. Resolve derived inputs per run or
    /// optimization window, independently of any previously cached window.
    pub(crate) fn single_file_plan(
        &self,
        instrument: &InstrumentAny,
        funding: FundingMode,
        from: u64,
        to: u64,
    ) -> Result<(MarketStreams, Option<serde_json::Value>), String> {
        let streams = single_file_streams(instrument, &self.bars, self.bar_source)
            .map_err(|e| e.to_string())?;
        // Keep the original single-file report schema for jobs without bar options.
        let manifest = (!self.bars.is_empty() || self.bar_source != BarSource::Auto).then(|| {
            let id = instrument.id();
            serde_json::json!({
                "version": 1, "instrument": id, "funding": funding, "from": from, "to": to,
                "market_data": { (id.to_string()): ["l2"] },
                "execution_data": { (id.to_string()): ["l2"] },
                "bar_source": self.bar_source,
                "bar_plan": crate::replay::describe_bars(&streams),
            })
        });
        Ok((streams, manifest))
    }
}

/// Merge implicit indicator and role periods after the strategies have
/// been loaded. Never execute a module a second time just to obtain metadata.
pub(crate) fn record_bar_subscriptions(
    manifest: &mut Option<serde_json::Value>,
    subscriptions: &BTreeMap<nautilus_model::identifiers::InstrumentId, Vec<String>>,
    mode: BarSource,
) {
    if subscriptions.is_empty() {
        return;
    }
    let details=manifest.get_or_insert_with(|| serde_json::json!({"version":1,"bar_source":mode,"market_data":{},"execution_data":{},"bar_plan":{}}));
    for (id, sources) in subscriptions {
        let symbol = id.to_string();
        if details["market_data"][&symbol].is_null() {
            // An implicit period in a single-file job (L2 only).
            details["market_data"][&symbol] = serde_json::json!(["l2"]);
            details["execution_data"][&symbol] = serde_json::json!(["l2"]);
        }
        let list = &mut details["bar_plan"][&symbol];
        if let Some(bars) = list.as_array_mut() {
            for name in sources {
                if !bars.iter().any(|v| v == name) {
                    bars.push(serde_json::json!(name));
                }
            }
        } else {
            *list = serde_json::json!(sources);
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct SimArgs {
    #[arg(
        long = "prob-fill-on-limit",
        default_value_t = 1.0,
        value_name = "PROB"
    )]
    pub prob_fill_on_limit: f64,
    #[arg(long = "prob-slippage", default_value_t = 0.0, value_name = "PROB")]
    pub prob_slippage: f64,
    #[arg(
        long = "submit-latency-ms",
        alias = "latency-insert-ms",
        value_name = "MS"
    )]
    pub submit_latency_ms: Option<u64>,
    #[arg(long = "latency-update-ms", value_name = "MS")]
    pub latency_update_ms: Option<u64>,
    #[arg(
        long = "cancel-latency-ms",
        alias = "latency-cancel-ms",
        value_name = "MS"
    )]
    pub cancel_latency_ms: Option<u64>,
    #[arg(long = "maker-fee", allow_hyphen_values = true, value_parser = any_decimal, value_name = "DEC")]
    pub maker_fee: Option<Decimal>,
    #[arg(long = "taker-fee", value_parser = non_negative_decimal, value_name = "DEC")]
    pub taker_fee: Option<Decimal>,
    #[arg(long = "leverage", alias = "default-leverage", value_parser = positive_decimal, value_name = "DEC")]
    pub default_leverage: Option<Decimal>,
    #[arg(long = "trade-execution", default_value_t = true, action = clap::ArgAction::Set)]
    pub trade_execution: bool,
    #[arg(long = "no-trade-execution", default_value_t = false)]
    pub no_trade_execution: bool,
    /// Track volume ahead of resting orders using L2 updates and trade prints.
    #[arg(long, conflicts_with = "no_trade_execution")]
    pub queue_position: bool,
    #[arg(long = "verify-hash", default_value_t = false)]
    pub verify_hash: bool,
}

impl SimArgs {
    pub fn to_sim_params(&self, seed: u64, legacy_ms: u64) -> SimExecutionParams {
        let d = SimExecutionParams::default();
        SimExecutionParams {
            prob_fill_on_limit: self.prob_fill_on_limit,
            prob_slippage: self.prob_slippage,
            random_seed: Some(seed),
            maker_fee: self.maker_fee.unwrap_or(d.maker_fee),
            taker_fee: self.taker_fee.unwrap_or(d.taker_fee),
            default_leverage: self.default_leverage.unwrap_or(d.default_leverage),
            trade_execution: self.trade_execution && !self.no_trade_execution,
            queue_position: self.queue_position,
            ..d
        }
        .with_latencies(
            self.submit_latency_ms.unwrap_or(legacy_ms),
            self.latency_update_ms,
            self.cancel_latency_ms,
        )
    }
}

#[derive(Parser, Debug)]
pub struct RunArgs {
    #[arg(long = "decision-log", value_enum, default_value = "off")]
    decision_log: velo_command::strategy_log::DecisionLogMode,
    #[arg(long="decision-sample",default_value_t=1,value_parser=positive_u64)]
    decision_sample: u64,
    #[arg(long,default_value="info",value_parser=["debug","info","warn","error","off"])]
    log_level: String,
    /// Export the admitted strategy log to a local JSONL file.
    #[arg(long, value_name = "PATH")]
    export_logs: Option<PathBuf>,
    #[arg(long, conflicts_with = "manifest", default_value = "required")]
    funding: FundingMode,
    #[arg(long, value_name = "PATH")]
    parquet: Option<PathBuf>,
    #[arg(long, value_name = "DIR", requires = "parquet", conflicts_with_all = ["data_dir", "manifest"])]
    funding_catalog: Option<PathBuf>,
    #[arg(long, conflicts_with_all = ["parquet", "symbol"])]
    data_dir: Option<PathBuf>,
    #[command(flatten)]
    market: MarketArgs,
    #[arg(long, requires = "data_dir", conflicts_with = "bind")]
    symbols: Option<String>,
    #[arg(long, requires = "data_dir")]
    bind: Option<String>,
    #[arg(long, conflicts_with_all = ["parquet","symbol","data_dir","symbols","bind","from","to","strategies","balance","latency_ms","params","max_order_notional","max_market_exposure","seed","warmup_ms"])]
    manifest: Option<PathBuf>,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    warmup_ms: u64,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    seed: u64,
    #[arg(long, default_value_t = DEFAULT_CHUNK_FRAMES)]
    chunk_frames: usize,
    #[arg(long, value_name = "MS")]
    from: Option<u64>,
    #[arg(long, value_name = "MS")]
    to: Option<u64>,
    #[arg(
        long = "strategy",
        required_unless_present = "manifest",
        value_name = "PROJECT"
    )]
    strategies: Vec<PathBuf>,
    #[arg(long, default_value = "10000", value_parser = positive_decimal, value_name = "USDC")]
    balance: Decimal,
    #[arg(long = "latency-ms", default_value_t = 0, value_name = "MS")]
    latency_ms: u64,
    #[arg(long, value_name = "SYM")]
    symbol: Option<String>,
    #[arg(long = "max-order-notional", value_parser = positive_decimal, value_name = "DECIMAL")]
    max_order_notional: Option<Decimal>,
    #[arg(long = "max-market-exposure", value_parser = positive_decimal, value_name = "DECIMAL")]
    max_market_exposure: Option<Decimal>,
    #[arg(long = "param", value_name = "KEY=VALUE")]
    params: Vec<String>,
    #[arg(long = "return-bucket-ms", value_parser = positive_u64, value_name = "MS")]
    return_bucket_ms: Option<u64>,
    #[arg(long = "export-trades", value_name = "PATH")]
    export_trades: Option<PathBuf>,
    /// Write equity CSV v1 to a client-local file.
    #[arg(long, value_name = "PATH")]
    export_equity: Option<PathBuf>,
    /// Write closed position cycles CSV v1.
    #[arg(long, value_name = "PATH")]
    export_positions: Option<PathBuf>,
    /// Write the complete analytics v1 package.
    #[arg(long, value_name = "PATH")]
    export_json: Option<PathBuf>,
    /// Write the interactive offline report.
    #[arg(long, value_name = "PATH")]
    export_html: Option<PathBuf>,
    /// Atomically publish all five files to a new or empty local directory.
    #[arg(long,value_name="DIR",conflicts_with_all=["export_trades","export_equity","export_positions","export_json","export_html"])]
    report_dir: Option<PathBuf>,
    /// Override adaptive curve sampling (milliseconds).
    #[arg(long,value_parser=clap::value_parser!(u64).range(1..))]
    equity_sample_ms: Option<u64>,
    #[command(flatten)]
    sim: SimArgs,
    #[arg(long)]
    json: bool,
}

pub(crate) fn positive_decimal(s: &str) -> Result<Decimal, &'static str> {
    Decimal::from_str_exact(s)
        .ok()
        .filter(|a| *a > Decimal::ZERO)
        .ok_or("Enter a positive decimal amount")
}
fn non_negative_decimal(s: &str) -> Result<Decimal, &'static str> {
    Decimal::from_str_exact(s)
        .ok()
        .filter(|a| *a >= Decimal::ZERO)
        .ok_or("Enter a non-negative decimal amount")
}
fn any_decimal(s: &str) -> Result<Decimal, &'static str> {
    Decimal::from_str_exact(s).map_err(|_| "Enter a valid decimal number")
}
fn positive_u64(s: &str) -> Result<u64, &'static str> {
    s.parse::<u64>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or("Enter a positive integer")
}

fn parse_raw_params(entries: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut parsed = BTreeMap::new();
    for entry in entries {
        let Some((key, value)) = entry.split_once('=') else {
            return Err(format!("Invalid --param {entry:?}: expected KEY=VALUE"));
        };
        if key.is_empty() {
            return Err(format!(
                "Invalid --param {entry:?}: parameter key cannot be empty"
            ));
        }
        if parsed.contains_key(key) {
            return Err(format!("Duplicate --param key '{key}'"));
        }
        parsed.insert(key.to_owned(), value.to_owned());
    }
    Ok(parsed)
}

/// Observe the plan the host actually loads. A second catalog read would
/// charge the history budget twice and might see different receipts.
struct ManifestSource<S> {
    inner: S,
    mark_source: Arc<OnceLock<MarkPriceSource>>,
}

impl<S: BacktestDataSource> BacktestDataSource for ManifestSource<S> {
    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        let plan = self.inner.funding()?;
        if let Some(source) = plan.as_ref().and_then(FundingPlan::mark_price_source) {
            let _ = self.mark_source.set(source);
        }
        Ok(plan)
    }

    fn market_streams(&self) -> anyhow::Result<Option<MarketStreams>> {
        self.inner.market_streams()
    }
    fn instrument(&self) -> &InstrumentAny {
        self.inner.instrument()
    }
    fn instruments(&self) -> &[InstrumentAny] {
        self.inner.instruments()
    }
    fn binding_ids(&self) -> Vec<String> {
        self.inner.binding_ids()
    }
    fn record_ledger(&self) -> bool {
        self.inner.record_ledger()
    }
    fn validate_subscription(&self, sub: &BridgeSubscriptions) -> anyhow::Result<()> {
        self.inner.validate_subscription(sub)
    }
    fn open_stream(
        self: Box<Self>,
        path: &Path,
        from: u64,
        to: u64,
        chunk: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
        Box::new(self.inner).open_stream(path, from, to, chunk)
    }
}

pub(crate) fn record_simulation_inputs<'a>(
    manifest: &mut Option<serde_json::Value>,
    seed: u64,
    source: Option<MarkPriceSource>,
    bundles: impl Iterator<Item = (&'a str, &'a str, bool)>,
) {
    if let Some(m) = manifest {
        m["bundles"] = serde_json::Value::Array(
            bundles
                .map(|(name, hash, extended)| {
                    serde_json::json!({
                        "name": name,
                        "bundle_sha256": hash,
                        "tier": if extended { "extended" } else { "standard" }
                    })
                })
                .collect(),
        );
        m["seed"] = serde_json::json!(seed);
        if let Some(source) = source {
            m["mark_price_source"] = serde_json::json!(source);
        }
    }
}

#[derive(Debug, Serialize)]
struct AccountingOutput {
    manifest: serde_json::Value,
    ledger: Vec<serde_json::Value>,
    attribution: velo_venues_core::funding::Attribution,
}

#[derive(Debug, Serialize)]
struct JsonSummary {
    #[serde(flatten)]
    metrics: BacktestSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    funding_catalog: Option<AccountingOutput>,
}

#[derive(Debug, Serialize)]
struct BacktestJsonOutput {
    #[serde(flatten)]
    accounting: Option<AccountingOutput>,
    #[serde(rename = "manifest", skip_serializing_if = "Option::is_none")]
    single_file_manifest: Option<serde_json::Value>,
    status: &'static str,
    summary: JsonSummary,
    analytics: Value,
    strategies: Vec<StrategyStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    return_stats: Option<BacktestReturnStats>,
}

#[derive(Default)]
pub struct JobDiagnostics {
    #[cfg(feature = "test-support")]
    pub test_log_sink: Option<velo_ts_runtime::LogSink>,
    /// Anonymous spool. Only the IPC client opens the requested destination.
    pub logs: Option<std::fs::File>,
    pub exports: Vec<(StreamKind, std::fs::File)>,
    pub error: Option<String>,
    pub partial: Option<serde_json::Value>,
}

pub fn execute(
    mut args: Vec<String>,
    cwd: &Path,
    stop_flag: Arc<AtomicBool>,
    out: &mut dyn Write,
    trades: &mut dyn Write,
    workers: &crate::WorkerBudget,
    diagnostics: &mut JobDiagnostics,
) -> Result<u8, JobError> {
    let bundles = velo_command::strategy_bundle::prepare_job(&mut args, cwd).map_err(|e| {
        if e.kind() == io::ErrorKind::InvalidInput {
            InvalidInput(e.to_string())
        } else {
            JobError::Runtime(e.to_string())
        }
    })?;
    execute_prepared(
        args,
        (cwd, &bundles),
        stop_flag,
        out,
        trades,
        workers,
        diagnostics,
    )
}

pub fn execute_prepared(
    args: Vec<String>,
    (cwd, bundles): (&Path, &[velo_command::strategy_bundle::BundleRef]),
    stop_flag: Arc<AtomicBool>,
    out: &mut dyn Write,
    trades: &mut dyn Write,
    workers: &crate::WorkerBudget,
    diagnostics: &mut JobDiagnostics,
) -> Result<u8, JobError> {
    let cli = match Cli::try_parse_from(std::iter::once("velo strat bt".to_owned()).chain(args)) {
        Ok(cli) => cli,
        Err(e) if !e.use_stderr() => {
            write!(out, "{e}").map_err(|e| e.to_string())?;
            return Ok(0);
        }
        Err(e) => {
            // Preserve clap's usage exit code across the job boundary. No report
            // was produced, even though the transport will end both empty streams.
            diagnostics.error = Some(e.to_string().chars().take(8192).collect());
            return Ok(2);
        }
    };
    let resolve = |path: &mut PathBuf| {
        if path.is_relative() {
            *path = cwd.join(&*path);
        }
    };
    macro_rules! resolve_args {
        ($args:expr) => {{
            for path in [
                &mut $args.manifest,
                &mut $args.parquet,
                &mut $args.data_dir,
                &mut $args.funding_catalog,
            ]
            .into_iter()
            .flatten()
            .chain(&mut $args.strategies)
            {
                resolve(path)
            }
        }};
    }
    if stop_flag.load(Ordering::Acquire) {
        return Ok(130);
    }
    match cli.command {
        Commands::Run(mut args) => {
            resolve_args!(args);
            execute_run(*args, bundles, stop_flag, out, trades, diagnostics, workers)
        }
        Commands::Opt(mut args) => {
            resolve_args!(args);
            crate::optimization::run_opt(&mut args, bundles, stop_flag, out, workers, diagnostics)
        }
    }
}
struct LogExport {
    tx: std::sync::mpsc::SyncSender<velo_command::strategy_log::StrategyLogEntry>,
    failed: Arc<AtomicBool>,
    worker: std::thread::JoinHandle<io::Result<std::fs::File>>,
}
impl LogExport {
    fn start() -> io::Result<Self> {
        let file = tempfile::tempfile()?;
        let (tx, rx) =
            std::sync::mpsc::sync_channel::<velo_command::strategy_log::StrategyLogEntry>(4096);
        let worker = std::thread::Builder::new()
            .name("bt-log-export".into())
            .spawn(move || {
                use std::io::Seek;
                let mut writer = BufWriter::new(file);
                for (i, mut row) in rx.into_iter().enumerate() {
                    row.seq = i as u64 + 1;
                    row.bound();
                    serde_json::to_writer(&mut writer, &row)?;
                    writer.write_all(b"\n")?;
                }
                writer.rewind()?;
                Ok(writer.into_inner()?)
            })?;
        Ok(Self {
            tx,
            failed: Arc::default(),
            worker,
        })
    }
    fn emit(
        &self,
        run_id: String,
        strategy: String,
    ) -> impl Fn(velo_command::strategy_log::LogSource, velo_command::strategy_log::LogLine) + use<>
    {
        use velo_command::strategy_log::{StrategyLogEntry, now_ms};
        let tx = self.tx.clone();
        let failed = self.failed.clone();
        move |source, line| {
            if tx
                .try_send(StrategyLogEntry {
                    v: 1,
                    seq: 0,
                    ts_ms: now_ms(),
                    run_id: run_id.clone(),
                    strategy: strategy.clone(),
                    source,
                    line,
                })
                .is_err()
            {
                failed.store(true, Ordering::Relaxed);
            }
        }
    }
    fn runtime_sink(&self, run_id: String, strategy: String) -> velo_strategy_step::DecisionSink {
        let emit = self.emit(run_id, strategy);
        Arc::new(move |line| emit(velo_command::strategy_log::LogSource::Runtime, line))
    }
    fn sink(&self, run_id: String, strategy: String) -> velo_ts_runtime::LogSink {
        use velo_command::strategy_log::LogSource;
        let limiter = std::sync::Mutex::new(velo_ts_runtime::LogLimiter::default());
        let emit = self.emit(run_id, strategy);
        velo_ts_runtime::LogSink(Arc::new(move |line| {
            let (admitted, summary) = limiter
                .lock()
                .unwrap()
                .admit(line.level, std::time::Instant::now());
            if let Some(summary) = summary {
                emit(LogSource::Runtime, summary)
            }
            if admitted {
                emit(LogSource::Strategy, line)
            }
            admitted
        }))
    }
    fn finish(self) -> Result<std::fs::File, String> {
        drop(self.tx);
        let file = self
            .worker
            .join()
            .map_err(|_| "log export worker failed")?
            .map_err(|e| e.to_string())?;
        if self.failed.load(Ordering::Relaxed) {
            return Err("log export queue overflow; raise --log-level".into());
        }
        Ok(file)
    }
}

pub(crate) fn risk_config(
    max_order_notional: Option<Decimal>,
    max_market_exposure: Option<Decimal>,
) -> Result<velo_engine_core::PersistedRiskConfig, JobError> {
    let config = velo_engine_core::PersistedRiskConfig {
        max_order_notional,
        max_market_exposure,
        ..Default::default()
    };
    config
        .validate()
        .map_err(|e| InvalidInput(format!("Invalid risk limit: {e}")))?;
    Ok(config)
}

fn execute_run(
    mut args: RunArgs,
    bundles: &[velo_command::strategy_bundle::BundleRef],
    stop_flag: Arc<AtomicBool>,
    out: &mut dyn Write,
    trades: &mut dyn Write,
    diagnostics: &mut JobDiagnostics,
    workers: &crate::WorkerBudget,
) -> Result<u8, JobError> {
    if args.chunk_frames == 0 {
        return Err(InvalidInput("chunk-frames must be positive".into()));
    }
    let run = if let Some(path) = &args.manifest {
        let mut f = RunFile::load(path).map_err(InvalidInput)?;
        args.sim.queue_position |= f.queue_position;
        f.queue_position = args.sim.queue_position;
        args.funding = f.funding;
        args.strategies = vec![f.strategy.clone()];
        args.balance = f.balance.unwrap_or(Decimal::from(10_000));
        args.latency_ms = f.latency_ms;
        args.params = f.params.clone();
        args.max_order_notional = f.max_order_notional;
        args.max_market_exposure = f.max_market_exposure;
        args.seed = f.seed;
        Some(f)
    } else if let Some(dir) = args.data_dir {
        if args.strategies.len() != 1 {
            return Err(InvalidInput(
                "catalog runs require exactly one --strategy".into(),
            ));
        }
        Some(RunFile {
            funding: args.funding,
            version: 1,
            data_dir: dir,
            market_data: args.market.market_data.clone(),
            bars: args.market.bars.clone(),
            bar_source: args.market.bar_source,
            strategy: args.strategies[0].clone(),
            symbols: args
                .symbols
                .map(|v| v.split(',').map(str::to_owned).collect()),
            bind: args.bind,
            from: args.from,
            to: args.to,
            warmup_ms: args.warmup_ms,
            latency_ms: args.latency_ms,
            queue_position: args.sim.queue_position,
            seed: args.seed,
            balance: Some(args.balance),
            max_order_notional: args.max_order_notional,
            max_market_exposure: args.max_market_exposure,
            indicators: None,
            params: args.params.clone(),
        })
    } else {
        None
    };
    if args.sim.queue_position && run.is_none() {
        return Err(InvalidInput(
            "--queue-position requires a catalog with both L2 and trades".into(),
        ));
    }
    let raw_params = parse_raw_params(&args.params).map_err(InvalidInput)?;
    if !raw_params.is_empty() && args.strategies.len() > 1 {
        return Err(InvalidInput("--param overrides are only supported for single-strategy runs; specify a single --strategy".to_owned()));
    }
    let history = crate::budget::JobHistory::new(workers.memory.reserve(0)?);
    let control = history.decode_control(stop_flag.clone(), args.chunk_frames);
    let dataset = run
        .as_ref()
        .map(|r| {
            Dataset::load_controlled(&r.data_dir, Some(r), args.sim.verify_hash, control.clone())
        })
        .transpose()?;
    let instances = dataset
        .as_ref()
        .map_or(args.strategies.len(), |ds| ds.bindings.len());
    let Some((cpu, mut engine_memory)) = workers.run_engine(
        crate::budget::lane_bytes(
            instances,
            args.chunk_frames,
            bundles.iter().any(|b| b.extended),
        ),
        &stop_flag,
    )?
    else {
        return Ok(130);
    };
    let decoder_memory = workers.memory.decoder(
        args.chunk_frames,
        dataset.as_ref().map_or(1, Dataset::source_count),
    )?;
    let (path, from, to) = if let (Some(ds), Some(r)) = (&dataset, &run) {
        (r.data_dir.clone(), ds.from, ds.to)
    } else {
        let path = args
            .parquet
            .ok_or_else(|| InvalidInput("expected --manifest, --data-dir or --parquet".into()))?;
        if !path.is_file() {
            return Err(InvalidInput(format!(
                "Input Parquet file not found: {}",
                path.display()
            )));
        }
        let (from, to) = (
            args.from
                .ok_or_else(|| InvalidInput("missing --from".into()))?,
            args.to.ok_or_else(|| InvalidInput("missing --to".into()))?,
        );
        if to < from {
            return Err(InvalidInput(
                "End timestamp --to must be at or after --from".into(),
            ));
        }
        ReplayReader::open(&path, from, to).map_err(|e| format!("{}: {e}", path.display()))?;
        (path, from, to)
    };
    let initial_balance = Money::from_decimal_exact(args.balance, Currency::USDC())
        .map_err(|e| InvalidInput(format!("Invalid --balance: {e}")))?;
    let sim_venue = hyperliquid_simulated_venue_spec_with_params(
        initial_balance,
        args.sim.to_sim_params(args.seed, args.latency_ms),
    )
    .map_err(|e| InvalidInput(format!("Failed to configure simulated venue: {e}")))?;
    let all = args.report_dir.is_some();
    let html = all || args.export_html.is_some();
    let package = all || args.export_json.is_some();
    let sample = html || package || args.export_equity.is_some();
    let analysis = crate::execution::host::Analysis {
        sample_ms: sample.then(|| {
            args.equity_sample_ms
                .unwrap_or_else(|| analytics::sample_step(to - from))
        }),
    };
    history.reserve_exports(sample, html)?;
    let simulation = json!({
        "maker_fee": sim_venue.maker_fee,
        "taker_fee": sim_venue.taker_fee,
        "latency_insert_ms": sim_venue.latency_insert_ms,
        "latency_update_ms": sim_venue.latency_update_ms,
        "latency_cancel_ms": sim_venue.latency_cancel_ms,
        "queue_position": sim_venue.queue_position,
        "prob_fill_on_limit": sim_venue.prob_fill_on_limit,
        "prob_slippage": sim_venue.prob_slippage
    });
    let venue = sim_venue.venue;
    let trade_execution = sim_venue.trade_execution;
    let decoder = default_decoder_for_venue(venue)
        .map_err(|e| format!("Failed to initialize historical decoder: {e}"))?;
    let instrument = decoder.instrument().clone();
    if let Some(symbol) = args.symbol.as_deref() {
        validate_historical_instrument(&instrument, symbol)
            .map_err(|e| InvalidInput(e.to_string()))?;
    }

    let mut single_file = ReplayBacktestSource::new(decoder)
        .with_control(control.clone())
        .with_funding(args.funding == FundingMode::Required);
    let mut single_file_manifest = None;
    if dataset.is_none() {
        let (streams, manifest) = args
            .market
            .single_file_plan(&instrument, args.funding, from, to)
            .map_err(InvalidInput)?;
        single_file = single_file.with_market_streams(streams);
        single_file_manifest = manifest;
    }
    let mut funding_manifest = None;
    if let Some(dir) = &args.funding_catalog
        && args.funding == FundingMode::Required
    {
        let catalog = Catalog::load_controlled(&dir.join("catalog.json"), control)
            .map_err(|e| format!("Invalid --funding-catalog: {e}"))?;
        let (plan, hash) = catalog
            .funding_for_instrument(&instrument, from, to)
            .map_err(|e| format!("Invalid --funding-catalog: {e}"))?;
        single_file = single_file.with_settlements(plan);
        funding_manifest = Some(
            serde_json::json!({"version":1, "funding":args.funding, "funding_catalog_sha256":hash, "instrument":instrument.id(), "from":from, "to":to}),
        );
    }

    let risk_gate = VeloRiskGuard::in_memory_with_config(risk_config(
        args.max_order_notional,
        args.max_market_exposure,
    )?)?;

    type StrategyInstance<'a> = (
        &'a PathBuf,
        InstrumentAny,
        Option<Vec<(String, InstrumentAny)>>,
    );
    let instances: Vec<StrategyInstance<'_>> = if let Some(ds) = &dataset {
        ds.bindings
            .iter()
            .map(|(_, targets)| match targets {
                velo_command::binding::Targets::Single(id) => {
                    let primary = ds.resolve(id).map_err(|e| e.to_string())?.clone();
                    Ok((&args.strategies[0], primary, None))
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
                    Ok((&args.strategies[0], primary, Some(pairs)))
                }
            })
            .collect::<Result<Vec<_>, String>>()?
    } else {
        args.strategies
            .iter()
            .map(|p| (p, instrument.clone(), None))
            .collect()
    };
    let catalog_resolver: Option<crate::execution::strategy::MarketResolver> =
        dataset.as_ref().map(|ds| {
            let cat = Arc::clone(ds.catalog());
            Arc::new(move |s: &str| cat.lookup(s)) as _
        });

    let level = if args.log_level == "off" {
        None
    } else {
        Some(
            <velo_command::strategy_log::LogLevel as clap::ValueEnum>::from_str(
                &args.log_level,
                false,
            )
            .map_err(InvalidInput)?,
        )
    };
    let export = args
        .export_logs
        .as_ref()
        .map(|_| LogExport::start())
        .transpose()
        .map_err(|e| e.to_string())?;
    let (mut mounted, mut status_receivers) = (
        Vec::with_capacity(instances.len()),
        Vec::with_capacity(instances.len()),
    );
    let mut identities = Vec::new();
    for (index, (strategy_path, inst, role_bindings)) in instances.into_iter().enumerate() {
        if stop_flag.load(Ordering::Acquire) {
            return Ok(130);
        }
        let root = strategy_path.canonicalize().map_err(|e| e.to_string())?;
        let reference = bundles
            .iter()
            .find(|b| b.root == root)
            .ok_or_else(|| "missing prepared strategy bundle".to_owned())?;
        let staged = stage(reference)?;
        identities.push(json!({
            "strategy": reference.name,
            "instrument": inst.id(),
            "roles": role_bindings.as_ref().map(|pairs|pairs.iter().map(|(role,i)|(role,i.id())).collect::<BTreeMap<_,_>>()),
            "source_tree_sha256": staged.source_tree_sha256,
            "bundle_sha256": reference.expected_sha256
        }));
        let hash = reference.expected_sha256.clone();
        let name = reference.name.clone();
        let ordinal = index + 1;
        let strategy_id = StrategyId::from(format!("VELO-BT-{ordinal}").as_str());
        let (status_tx, status_rx) = watch::channel(StrategyStatus {
            metrics: None,
            name,
            instrument_id: Some(inst.id().to_string()),
            run_id: format!("bt-{ordinal}"),
            version: hash,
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
        let mut guard_config = RuntimeGuardConfig::default().with_stop_flag(Arc::clone(&stop_flag));
        guard_config.historical_seed = Some(args.seed);
        guard_config.log_level = level;
        #[cfg(feature = "test-support")]
        if let Some(sink) = &diagnostics.test_log_sink {
            guard_config.log_sink = Some(sink.clone());
        }
        if let Some(export) = &export {
            guard_config.log_sink =
                Some(export.sink(format!("bt-{ordinal}"), reference.name.clone()));
        }
        let factory = match role_bindings {
            Some(roles) => SyncDirectDriverFactory::new_multi(
                staged,
                strategy_id,
                roles,
                None,
                BTreeMap::new(),
                guard_config,
                status_tx,
            ),
            None => SyncDirectDriverFactory::new(
                staged,
                strategy_id,
                inst,
                None,
                BTreeMap::new(),
                guard_config,
                status_tx,
            ),
        }
        .with_raw_params(raw_params.clone())
        .with_catalog_start(dataset.as_ref().map(|ds| ds.from))
        .with_market_resolver(catalog_resolver.clone());
        let factory = if let Some(export) = &export
            && args.decision_log != velo_command::strategy_log::DecisionLogMode::Off
        {
            factory.with_decision_log(
                args.decision_log,
                args.decision_sample,
                export.runtime_sink(format!("bt-{ordinal}"), reference.name.clone()),
            )
        } else {
            factory
        };
        mounted.push(MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Factory(Box::new(factory)),
            telemetry: BridgeTelemetry::default(),
        });
    }

    let run_cfg = BacktestRunConfig {
        job_id: 1,
        trader_id: TraderId::from("TRADER-BT"),
        venue,
        parquet_path: path,
        from_ms: from,
        to_ms: to,
        initial_balance,
        latency_ms: 0, // Action delays are already resolved in the simulation parameters.
        chunk_frames: args.chunk_frames,
        risk_gate,
        strategies: mounted,
    };
    let mark_source = Arc::new(OnceLock::new());
    let handle = match dataset.clone() {
        Some(ds) => BacktestHostHandle::spawn_configured(
            sim_venue,
            ManifestSource {
                inner: ds,
                mark_source: Arc::clone(&mark_source),
            },
            run_cfg,
            Arc::clone(&stop_flag),
            args.return_bucket_ms,
            Some(history.meter()),
            Some(analysis),
        ),
        None => BacktestHostHandle::spawn_configured(
            sim_venue,
            ManifestSource {
                inner: single_file,
                mark_source: Arc::clone(&mark_source),
            },
            run_cfg,
            Arc::clone(&stop_flag),
            args.return_bucket_ms,
            Some(history.meter()),
            Some(analysis),
        ),
    }
    .map_err(|e| format!("Failed to start backtest engine: {e}"))?;

    let (final_status, snapshot) = handle.finish();
    if let Some(export) = export {
        diagnostics.logs = Some(export.finish()?);
    }
    history.check()?;
    history.retain(snapshot.closed_positions.capacity() * size_of::<Cycle>())?;
    drop(decoder_memory);
    // The engine has joined. Keep only the moved report vectors charged during export.
    engine_memory.resize(
        snapshot.orders.capacity() * size_of::<nautilus_model::reports::OrderStatusReport>()
            + snapshot.fills.capacity() * size_of::<FillReport>()
            + snapshot.positions.capacity()
                * size_of::<nautilus_model::reports::PositionStatusReport>(),
    )?;
    drop(cpu);
    // A cancellation racing normal settlement intentionally has no snapshot.
    let has_partial = final_status.summary.is_some();
    let summary = final_status.summary.unwrap_or(snapshot.summary);
    let return_stats = args.return_bucket_ms.and(snapshot.return_stats);
    let strategies: Vec<StrategyStatus> = status_receivers
        .into_iter()
        .map(|rx| rx.borrow().clone())
        .collect();
    let succeeded = final_status.state == BacktestState::Completed
        && !strategies.iter().any(|s| s.state == StrategyState::Faulted);
    let status_label = if succeeded { "completed" } else { "failed" };

    if args.json {
        diagnostics.error = final_status
            .error
            .as_ref()
            .map(|s| s.chars().take(8192).collect());
    }
    if stop_flag.load(Ordering::Acquire) {
        if args.json && has_partial {
            // No report or CSV may be published after cancellation. Keep the terminal diagnostics bounded.
            let states: Vec<_>=strategies.iter().take(64).map(|s|serde_json::json!({"state":s.state,"last_error":s.last_error.as_deref().map(|e|e.chars().take(256).collect::<String>())})).collect();
            diagnostics.partial =
                Some(serde_json::json!({"status":"failed","summary":summary,"strategies":states}));
        }
        return Ok(130);
    }
    if succeeded {
        let series = Series {
            equity_curve: &snapshot.equity_curve,
            closed_positions: &snapshot.closed_positions,
        };
        if all || args.export_equity.is_some() {
            diagnostics.spool(StreamKind::Equity, |out| series.equity_csv(out))?
        }
        if all || args.export_positions.is_some() {
            diagnostics.spool(StreamKind::Positions, |out| series.positions_csv(out))?
        }
        if package || html {
            for (identity, strategy) in identities.iter_mut().zip(&strategies) {
                identity["params"] = json!(strategy.params);
            }
            let mut provenance = identities.first().cloned().unwrap_or_else(|| json!({}));
            provenance["bindings"] = json!(identities);
            provenance["catalog_sha256"] = json!(dataset.as_ref().map(|ds| &ds.catalog_hash));
            provenance["funding_catalog_sha256"] = json!(
                funding_manifest
                    .as_ref()
                    .map(|m| &m["funding_catalog_sha256"])
            );
            provenance["funding_disabled"] = json!(summary.funding_disabled);
            provenance["seed"] = json!(args.seed);
            provenance["simulation"] = simulation;
            provenance["from_ms"] = json!(from);
            provenance["to_ms"] = json!(to);
            provenance["equity_sample_ms"] = json!(analysis.sample_ms);
            provenance["status"] = json!(status_label);
            let bundle = Package {
                analytics_version: 1,
                summary: &summary,
                analytics: &snapshot.analytics,
                series,
                provenance,
            };
            if package {
                diagnostics.spool(StreamKind::AnalyticsJson, |out| {
                    Ok(serde_json::to_writer(out, &bundle)?)
                })?
            }
            if html {
                diagnostics.spool(StreamKind::HtmlReport, |out| {
                    crate::report_html::write(out, &bundle, &snapshot.fills, &strategies)
                })?
            }
        }
    }
    if all || args.export_trades.is_some() {
        export_fills_csv(trades, &snapshot.fills)
            .map_err(|e| format!("Failed to export trades: {e}"))?;
    }
    if !args.json && bundles.iter().any(|b| b.extended) {
        writeln!(out, "Strategy tier: extended").map_err(|e| e.to_string())?;
    }
    if args.json {
        let mut manifest = dataset.as_ref().map(|ds| {
            let bindings: Vec<_> = ds.bindings.iter().zip(&strategies).map(|((id, targets), s)| {
                let inst_val = match targets {
                    velo_command::binding::Targets::Single(inst) => serde_json::json!(inst),
                    velo_command::binding::Targets::Roles(roles) => serde_json::json!(roles),
                };
                serde_json::json!({"binding_id": id, "instrument": inst_val, "strategy": s.name, "strategy_hash": s.version, "params": s.params})
            }).collect();
            serde_json::json!({
                "version": 1, "catalog_sha256": ds.catalog_hash, "market_data": ds.market_data(),
                "execution_data": ds.execution_data(trade_execution),
                "bar_source": run.as_ref().map(|r| r.bar_source), "bar_plan": ds.bar_plan(),
                "funding": args.funding, "from": from, "to": to, "warmup_ms": ds.warmup_ms,
                "latency_ms": args.latency_ms, "queue_position": args.sim.queue_position,
                "clock": "event/visible-ms", "balance": args.balance.normalize(),
                "max_order_notional": args.max_order_notional, "max_market_exposure": args.max_market_exposure,
                "bindings": bindings
            })
        });
        record_bar_subscriptions(
            if dataset.is_some() {
                &mut manifest
            } else {
                &mut single_file_manifest
            },
            &snapshot.bar_subscriptions,
            args.market.bar_source,
        );
        for details in [
            &mut manifest,
            &mut single_file_manifest,
            &mut funding_manifest,
        ] {
            record_simulation_inputs(
                details,
                args.seed,
                mark_source.get().copied(),
                bundles
                    .iter()
                    .map(|b| (b.name.as_str(), b.expected_sha256.as_str(), b.extended)),
            );
        }
        let mk_acc = |m| AccountingOutput {
            manifest: m,
            ledger: snapshot.ledger,
            attribution: snapshot.attribution,
        };
        let (accounting, funding_catalog) = match manifest {
            Some(m) => (Some(mk_acc(m)), None),
            None => (None, funding_manifest.map(mk_acc)),
        };
        let payload = BacktestJsonOutput {
            accounting,
            single_file_manifest,
            status: status_label,
            analytics: snapshot.analytics,
            summary: JsonSummary {
                metrics: summary,
                funding_catalog,
            },
            strategies,
            return_stats,
        };
        serde_json::to_writer(&mut *out, &payload).map_err(|e| e.to_string())?;
        writeln!(out).map_err(|e| e.to_string())?;
        out.flush().map_err(|e| e.to_string())?;
    } else {
        let a = &snapshot.analytics;
        if a["performance"]["annualized_unreliable"] == true {
            writeln!(out, "Warning: annualized returns unreliable (<24h)")
                .map_err(|e| e.to_string())?;
        }
        let win = a["trading"]["win_rate"]
            .as_str()
            .and_then(|x| x.parse::<f64>().ok())
            .map_or_else(|| "n/a".to_owned(), |x| format!("{:.2}%", 100.0 * x));
        let display = |v: &Value| match v {
            Value::String(s) => s.clone(),
            Value::Null => "n/a".into(),
            _ => v.to_string(),
        };
        writeln!(
            out,
            "Closed cycle win rate: {win}   Sharpe: {}   Sortino: {}   Calmar: {}   Max DD (%): {}",
            display(&a["performance"]["sharpe"]),
            display(&a["performance"]["sortino"]),
            display(&a["performance"]["calmar"]),
            display(&a["drawdown"]["max_drawdown_pct"])
        )
        .map_err(|e| e.to_string())?;
        write_human_summary(
            out,
            status_label,
            final_status.error.as_deref(),
            &summary,
            return_stats.as_ref(),
            &strategies,
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(if succeeded { 0 } else { 1 })
}

fn write_human_summary(
    out: &mut dyn Write,
    status: &str,
    engine_error: Option<&str>,
    s: &BacktestSummary,
    stats: Option<&BacktestReturnStats>,
    strategies: &[StrategyStatus],
) -> io::Result<()> {
    let opt_u = |v: Option<u64>| v.map_or_else(|| "-".to_owned(), |n| n.to_string());
    let opt_m =
        |v: Option<Decimal>| v.map_or_else(|| "-".to_owned(), |m| format!("{m} {}", s.currency));
    writeln!(out, "Backtest Summary ({status})")?;
    writeln!(out, "  {:<28} {}", "Frames", s.frames)?;
    writeln!(
        out,
        "  {:<28} {} .. {}",
        "Window (ms)",
        opt_u(s.start_time_ms),
        opt_u(s.end_time_ms)
    )?;
    writeln!(
        out,
        "  {:<28} {}",
        "Initial Balance",
        opt_m(s.initial_balance)
    )?;
    writeln!(out, "  {:<28} {}", "Final Balance", opt_m(s.final_balance))?;
    writeln!(out, "  {:<28} {}", "Final Equity", opt_m(s.final_equity))?;
    writeln!(out, "  {:<28} {}", "Realized PnL", s.realized_pnl)?;
    writeln!(out, "  {:<28} {}", "Unrealized PnL", s.unrealized_pnl)?;
    writeln!(out, "  {:<28} {}", "Total Fees", s.total_fees)?;
    if s.funding_disabled {
        writeln!(out, "  Funding disabled (unranked experiment)")?;
    } else {
        writeln!(out, "  {:<28} {}", "Funding cashflow", s.funding_cashflow)?;
    }
    writeln!(
        out,
        "  {:<28} {} (maker={}, taker={}, maker_vol_ratio={})",
        "Fills", s.fill_count, s.maker_fills, s.taker_fills, s.maker_volume_ratio
    )?;
    writeln!(
        out,
        "  {:<28} {} (cancels={}, otr={})",
        "Orders", s.order_count, s.cancel_count, s.order_to_trade_ratio
    )?;
    writeln!(out, "  {:<28} {}", "Turnover Notional", s.turnover_notional)?;
    writeln!(out, "  {:<28} {}", "Avg Hold (ms)", s.avg_hold_ms)?;
    writeln!(out, "  {:<28} {}", "Max Drawdown", s.max_drawdown)?;
    writeln!(
        out,
        "  {:<28} {}",
        "Pending Unsubmitted", s.pending_unsubmitted_commands
    )?;
    if let Some(st) = stats {
        let shp = st.sharpe.map_or_else(
            || {
                st.sharpe_unavailable_reason
                    .as_deref()
                    .unwrap_or("unavailable")
                    .to_owned()
            },
            |v| format!("{v:.4}"),
        );
        writeln!(
            out,
            "  {:<28} {} (bucket={}ms, n={})",
            "Sharpe", shp, st.bucket_ms, st.sample_count
        )?;
    }
    if let Some(err) = engine_error {
        writeln!(out, "  {:<28} {}", "Engine Error", err)?;
    }
    if !strategies.is_empty() {
        writeln!(
            out,
            "\nStrategies\n  {:<20} {:<10} {:>8} {:>8} {:>8} {:>8}  Error",
            "Name", "State", "Quotes", "Trades", "Books", "Bars"
        )?;
        for st in strategies {
            writeln!(
                out,
                "  {:<20} {:<10} {:>8} {:>8} {:>8} {:>8}  {}",
                st.name,
                st.state.as_str(),
                st.quotes_processed,
                st.trades_processed,
                st.book_updates_processed,
                st.bars_processed,
                st.last_error.as_deref().unwrap_or("-")
            )?;
        }
    }
    out.flush()
}

impl JobDiagnostics {
    pub(crate) fn spool(
        &mut self,
        kind: StreamKind,
        write: impl FnOnce(&mut dyn Write) -> io::Result<()>,
    ) -> Result<(), String> {
        use std::io::Seek;
        let mut file = tempfile::tempfile().map_err(|e| e.to_string())?;
        let mut out = BufWriter::new(&mut file);
        write(&mut out)
            .and_then(|()| out.rewind())
            .map_err(|e| e.to_string())?;
        drop(out);
        self.exports.push((kind, file));
        Ok(())
    }
}

#[derive(Serialize)]
pub(crate) struct Package<'a> {
    pub analytics_version: u8,
    pub summary: &'a BacktestSummary,
    pub analytics: &'a Value,
    #[serde(flatten)]
    pub series: Series<'a>,
    pub provenance: Value,
}
#[derive(Serialize)]
pub(crate) struct Series<'a> {
    pub equity_curve: &'a [Point],
    pub closed_positions: &'a [Cycle],
}
impl Series<'_> {
    fn equity_csv(&self, w: &mut dyn Write) -> io::Result<()> {
        write!(
            w,
            "ts_ms,equity,balance,unrealized_pnl,realized_pnl,cum_fees,cum_funding,drawdown_abs,drawdown_pct,gross_exposure,open_positions\r\n"
        )?;
        for p in self.equity_curve {
            write!(
                w,
                "{},{},{},{},{},{},{},{},{},{},{}\r\n",
                p.ts_ms,
                p.equity,
                p.balance,
                p.unrealized_pnl,
                p.realized_pnl,
                p.cum_fees,
                p.cum_funding,
                p.drawdown_abs,
                p.drawdown_pct,
                p.gross_exposure,
                p.open_positions
            )?;
        }
        Ok(())
    }
    fn positions_csv(&self, w: &mut dyn Write) -> io::Result<()> {
        write!(
            w,
            "cycle_id,instrument,side,ts_opened_ms,ts_closed_ms,duration_ms,peak_qty,avg_px_open,avg_px_close,gross_pnl,commission,net_pnl,return_bps\r\n"
        )?;
        for c in self.closed_positions {
            write!(
                w,
                "{},{},{},{},{},{},{},{},{},{},{},{},{}\r\n",
                c.cycle_id,
                csv_field(c.instrument),
                c.side,
                c.ts_opened_ms,
                c.ts_closed_ms,
                c.duration_ms,
                c.peak_qty,
                c.avg_px_open,
                c.avg_px_close.map(|x| x.to_string()).unwrap_or_default(),
                c.gross_pnl,
                c.commission,
                c.net_pnl,
                c.return_bps.map(|x| x.to_string()).unwrap_or_default()
            )?;
        }
        Ok(())
    }
}

fn csv_field(value: impl std::fmt::Display) -> String {
    let text = value.to_string();
    if text.contains([',', '"', '\r', '\n']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text
    }
}

fn export_fills_csv(out: &mut dyn Write, fills: &[FillReport]) -> io::Result<()> {
    let mut w = BufWriter::new(out);
    writeln!(
        w,
        "trade_id,ts_event_ms,instrument,side,liquidity_side,qty,price,commission,client_order_id,venue_order_id"
    )?;
    for f in fills {
        writeln!(
            w,
            "{},{},{},{},{},{},{},{},{},{}",
            csv_field(f.trade_id),
            f.ts_event.as_u64() / 1_000_000,
            csv_field(f.instrument_id),
            f.order_side,
            f.liquidity_side,
            f.last_qty,
            f.last_px,
            f.commission.as_decimal(),
            f.client_order_id.map(csv_field).unwrap_or_default(),
            csv_field(f.venue_order_id)
        )?;
    }
    w.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use velo_command::strategy::{StrategyParamSpec, StrategyParamType, coerce_cli_params};

    #[test]
    fn run_and_opt_share_input_and_bar_flags() {
        for mode in ["run", "opt"] {
            let param = if mode == "opt" { "--param qty=1" } else { "" };
            let parse = |flags: &str| {
                let command = format!("velo-bt {mode} {param} {flags}");
                Cli::try_parse_from(command.split_whitespace()).map(|cli| match cli.command {
                    Commands::Run(args) => args.market,
                    Commands::Opt(args) => args.market,
                })
            };
            let catalog = "--data-dir . --strategy alpha --symbols BTC";
            let single = "--strategy alpha --parquet BTC.pq";
            for input in [catalog, single, "--manifest run.json"] {
                let market = parse(input).unwrap();
                assert!(market.market_data.is_empty() && market.bars.is_empty());
                assert_eq!(market.bar_source, BarSource::Auto);
            }
            let market = parse(&format!(
                "{catalog} --data quotes,trades,bar:1m --bars 1m,5m:mid,15m:last"
            ))
            .unwrap();
            assert_eq!(market.market_data, ["quotes", "trades", "bar:1m"]);
            assert_eq!(market.bars, ["1m", "5m:mid", "15m:last"]);
            assert_eq!(
                parse(&format!("{catalog} --data l2")).unwrap().market_data,
                ["l2"]
            );

            let market = parse(&format!(
                "{single} --bars 1m:bid,5m:ask --bar-source internal"
            ))
            .unwrap();
            assert_eq!(market.bar_source, BarSource::Internal);
            assert_eq!(market.bars, ["1m:bid", "5m:ask"]);
            for bad in ["--data l2,,trades", "--bars 1m,", "--bar-source some"] {
                assert!(parse(&format!("{catalog} {bad}")).is_err());
            }
            for flag in ["--data bar:1m", "--bars 1m", "--bar-source external"] {
                assert!(parse(&format!("--manifest run.json {flag}")).is_err());
            }
            assert!(parse(&format!("{single} --data bar:1m")).is_err());
        }
    }

    #[test]
    fn single_l2_file_can_request_quote_bars_without_changing_the_execution_source() {
        let decoder = default_decoder_for_venue("HYPERLIQUID".into()).unwrap();
        let instrument = decoder.instrument();
        let mut market = MarketArgs {
            market_data: vec![],
            bars: vec![],
            bar_source: BarSource::Auto,
        };
        let plan = |market: &MarketArgs| {
            market.single_file_plan(instrument, FundingMode::Required, 0, 120_000)
        };
        assert!(plan(&market).unwrap().1.is_none());
        market.bars.push("1m:mid".into());
        let (streams, manifest) = plan(&market).unwrap();
        let manifest = manifest.unwrap();
        assert_eq!(
            manifest["execution_data"][instrument.id().to_string()],
            json!(["l2"])
        );
        assert_eq!(
            manifest["bar_plan"],
            json!(crate::replay::describe_bars(&streams))
        );
        market.bar_source = BarSource::External;
        assert!(plan(&market).is_err());
        market.bar_source = BarSource::Internal;
        market.bars = vec!["1m:last".into()];
        assert!(plan(&market).is_err());
    }

    #[test]
    fn legacy_latency_and_explicit_zero_use_the_same_venue_model() {
        #[derive(Parser)]
        struct Args {
            #[command(flatten)]
            sim: SimArgs,
        }
        let defaults = Args::try_parse_from(["run"]).unwrap();
        assert_eq!(defaults.sim.to_sim_params(0, 0).random_seed, Some(0));
        let legacy = defaults.sim.to_sim_params(17, 11);
        assert_eq!(
            [
                legacy.latency_insert_ms,
                legacy.latency_update_ms,
                legacy.latency_cancel_ms
            ],
            [11, 11, 11]
        );
        assert!(!legacy.queue_position);
        assert!(Args::try_parse_from(["run", "--queue-position", "--no-trade-execution"]).is_err());
        let split = Args::try_parse_from([
            "opt",
            "--queue-position",
            "--latency-insert-ms",
            "0",
            "--cancel-latency-ms",
            "3",
            "--latency-update-ms",
            "1",
            "--maker-fee",
            "-0.00002",
        ])
        .unwrap()
        .sim
        .to_sim_params(17, 11);
        assert_eq!(
            [
                split.latency_insert_ms,
                split.latency_update_ms,
                split.latency_cancel_ms
            ],
            [0, 1, 3]
        );
        assert!(split.queue_position);
        assert_eq!(split.random_seed, Some(17));
        assert_eq!(split.maker_fee, Decimal::new(-2, 5));
    }

    #[test]
    fn parse_raw_params_validates_syntax_and_duplicates() {
        let p =
            parse_raw_params(&["fast=5".into(), "spread=0.01".into(), "tag=a=b".into()]).unwrap();
        assert_eq!(
            (p["fast"].as_str(), p["spread"].as_str(), p["tag"].as_str()),
            ("5", "0.01", "a=b")
        );
        assert!(parse_raw_params(&["missing_equals".into()]).is_err());
        assert!(parse_raw_params(&["=123".into()]).is_err());
        assert!(parse_raw_params(&["fast=5".into(), "fast=10".into()]).is_err());
    }
    #[test]
    fn positive_u64_rejects_zero_and_non_numeric() {
        assert_eq!(positive_u64("1"), Ok(1));
        assert_eq!(positive_u64("3600000"), Ok(3_600_000));
        assert!(
            positive_u64("0").is_err()
                && positive_u64("-5").is_err()
                && positive_u64("abc").is_err()
        );
    }
    #[test]
    fn coerce_cli_params_handles_all_declared_types_and_rejects_invalid() {
        let spec = |t, d| StrategyParamSpec {
            param_type: t,
            default: d,
            min: None,
            max: None,
            unit: None,
            allowed: None,
            description: None,
        };
        let schema = BTreeMap::from([
            ("num".into(), spec(StrategyParamType::Number, json!(1.5))),
            ("int".into(), spec(StrategyParamType::Integer, json!(5))),
            (
                "dec".into(),
                spec(StrategyParamType::Decimal, json!("0.01")),
            ),
            (
                "flag".into(),
                spec(StrategyParamType::Boolean, json!(false)),
            ),
            (
                "mode".into(),
                spec(StrategyParamType::String, json!("maker")),
            ),
        ]);
        let coerced = coerce_cli_params(
            &schema,
            &BTreeMap::from([
                ("num".into(), "2.25".into()),
                ("int".into(), "-10".into()),
                ("dec".into(), "0.025".into()),
                ("flag".into(), "true".into()),
                ("mode".into(), "taker".into()),
            ]),
        )
        .unwrap();
        assert_eq!(
            (
                &coerced["num"],
                &coerced["int"],
                &coerced["dec"],
                &coerced["flag"],
                &coerced["mode"]
            ),
            (
                &json!(2.25),
                &json!(-10),
                &json!("0.025"),
                &json!(true),
                &json!("taker")
            )
        );
        for (k, v) in [
            ("unknown", "1"),
            ("num", "NaN"),
            ("int", "1.5"),
            ("dec", "1e5"),
            ("flag", "yes"),
        ] {
            assert!(coerce_cli_params(&schema, &BTreeMap::from([(k.into(), v.into())])).is_err());
        }
    }
}
