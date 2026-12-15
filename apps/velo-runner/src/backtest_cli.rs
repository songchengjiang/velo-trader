//! Stateless headless parallel backtest CLI (`velo-runner run ...`).
//!
//! Zero IPC, zero Daemon, exits immediately with exit code 0 on completion or non-zero on
//! error/fault. Supports repeated `--strategy <file.ts>` sharing one `RiskAdmissionGate`,
//! optional `--indicators <dir>`, risk limits, and fixed `--json` output contract.

use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use clap::{Parser, Subcommand};
use nautilus_model::{
    identifiers::{StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use serde::Serialize;
use tokio::sync::watch;
use velo_command::{
    manifest::{FundingMode, RunFile},
    protocol::{BacktestSummary, ReplayState},
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine_core::{
    backtest_host::{
        BacktestHostHandle, BacktestReturnStats, BacktestRunConfig, BacktestRunMode,
        MountedBacktestStrategy, MountedHandler, validate_historical_instrument,
    },
    bridge::BridgeTelemetry,
    risk_gate::RiskAdmissionGate,
    strategy_staging::stage_strategy_file,
};
use velo_replay::{Catalog, DEFAULT_CHUNK_FRAMES, ReplayReader, run::Dataset};
use velo_runner::replay_source::{ReplayBacktestSource, hyperliquid_simulated_venue_spec};
use velo_ts_runtime::RuntimeGuardConfig;
use velo_venues_core::default_decoder_for_venue;

use crate::in_process_ts::InProcessBacktestStepHandlerFactory;

const DEFAULT_BALANCE_USDC: &str = "10000";

#[derive(Parser, Debug)]
#[command(
    name = "velo-runner",
    version,
    about = "Velo TypeScript strategy runtime and headless parallel backtest runner"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run a stateless in-process V8 backtest over historical L2 Parquet data and exit.
    Run(RunArgs),
}

#[derive(Parser, Debug)]
pub struct RunArgs {
    /// Hourly funding: required (default), or disabled for unranked experiments.
    #[arg(long, conflicts_with = "manifest", default_value = "required")]
    funding: FundingMode,
    /// Path to historical L2 Parquet dataset.
    #[arg(long, value_name = "PATH")]
    parquet: Option<PathBuf>,
    /// With --parquet, read only funding evidence from DIR/catalog.json.
    #[arg(long, value_name = "DIR", requires = "parquet", conflicts_with_all = ["data_dir", "manifest"])]
    funding_catalog: Option<PathBuf>,
    /// Historical dataset only. Reads catalog.json in this directory.
    #[arg(long,conflicts_with_all=["parquet","symbol"])]
    data_dir: Option<PathBuf>,
    /// Independent Form A instances sharing one account.
    #[arg(long, requires = "data_dir", conflicts_with = "bind")]
    symbols: Option<String>,
    /// Bind one symbol or multi-instrument roles (`ROLE=SYM,ROLE2=SYM2`).
    #[arg(long, requires = "data_dir")]
    bind: Option<String>,
    /// Strict v1 run file. Structural overrides are forbidden.
    #[arg(long,conflicts_with_all=["parquet","symbol","data_dir","symbols","bind","from","to","strategies","balance","latency_ms","params","indicators","max_order_notional","max_market_exposure","seed","warmup_ms"])]
    manifest: Option<PathBuf>,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    warmup_ms: u64,
    #[arg(long, requires = "data_dir", default_value_t = 0)]
    seed: u64,
    #[arg(long,default_value_t=DEFAULT_CHUNK_FRAMES)]
    chunk_frames: usize,

    /// Inclusive start timestamp in Unix milliseconds.
    #[arg(long, value_name = "MS")]
    from: Option<u64>,

    /// Exclusive end timestamp in Unix milliseconds.
    #[arg(long, value_name = "MS")]
    to: Option<u64>,

    /// Strategy TypeScript file to mount (repeatable for multi-strategy runs).
    #[arg(
        long = "strategy",
        required_unless_present = "manifest",
        value_name = "FILE"
    )]
    strategies: Vec<PathBuf>,

    /// Starting USDC balance (default 10000).
    #[arg(long, default_value = DEFAULT_BALANCE_USDC, value_parser = positive_decimal, value_name = "USDC")]
    balance: Decimal,

    /// Simulated submission latency in milliseconds (default 0).
    #[arg(long = "latency-ms", default_value_t = 0, value_name = "MS")]
    latency_ms: u64,

    /// Optional instrument symbol check against the dataset (e.g. BTC).
    #[arg(long, value_name = "SYM")]
    symbol: Option<String>,

    /// Optional directory containing custom `@velo/indicators/*` `.ts` modules.
    #[arg(long, value_name = "DIR")]
    indicators: Option<PathBuf>,

    /// Optional per-order opening notional cap in USDC.
    #[arg(long = "max-order-notional", value_parser = positive_decimal, value_name = "DECIMAL")]
    max_order_notional: Option<Decimal>,

    /// Optional per-market gross opening exposure cap in USDC.
    #[arg(long = "max-market-exposure", value_parser = positive_decimal, value_name = "DECIMAL")]
    max_market_exposure: Option<Decimal>,

    /// Override a declared strategy parameter (`<KEY=VALUE>`, repeatable, single-strategy only).
    #[arg(long = "param", value_name = "KEY=VALUE")]
    params: Vec<String>,

    /// Optional periodic return bucket size in milliseconds for Sharpe statistics (e.g. 3600000).
    #[arg(long = "return-bucket-ms", value_parser = positive_u64, value_name = "MS")]
    return_bucket_ms: Option<u64>,

    /// Emit fixed top-level JSON schema (`{ status, summary, strategies }`) to stdout.
    #[arg(long)]
    json: bool,
}

fn positive_decimal(input: &str) -> Result<Decimal, &'static str> {
    Decimal::from_str_exact(input)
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

#[derive(Debug, Serialize)]
struct AccountingOutput {
    manifest: serde_json::Value,
    ledger: Vec<serde_json::Value>,
    attribution: velo_engine_core::backtest_host::funding::Attribution,
}

#[derive(Debug, Serialize)]
struct JsonSummary {
    #[serde(flatten)]
    metrics: BacktestSummary,
    // Keep the single-file top-level JSON contract, including multi-strategy runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    funding_catalog: Option<AccountingOutput>,
}

#[derive(Debug, Serialize)]
struct BacktestJsonOutput {
    #[serde(flatten)]
    accounting: Option<AccountingOutput>,
    status: &'static str,
    summary: JsonSummary,
    strategies: Vec<StrategyStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    return_stats: Option<BacktestReturnStats>,
}

pub fn run_cli() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Commands::Run(args) => match execute_run(args) {
            Ok(code) => code,
            Err(error) => {
                eprintln!("velo-runner: {error}");
                ExitCode::FAILURE
            }
        },
    }
}

fn execute_run(mut args: RunArgs) -> Result<ExitCode, String> {
    if args.chunk_frames == 0 {
        return Err("chunk-frames must be positive".into());
    }
    let run = if let Some(path) = &args.manifest {
        let file = RunFile::load(path)?;
        args.funding = file.funding;
        args.strategies = vec![file.strategy.clone()];
        args.balance = file.balance.unwrap_or(Decimal::from(10_000));
        args.latency_ms = file.latency_ms;
        args.params = file.params.clone();
        args.max_order_notional = file.max_order_notional;
        args.max_market_exposure = file.max_market_exposure;
        args.indicators = file.indicators.clone();
        args.seed = file.seed;
        Some(file)
    } else if let Some(dir) = args.data_dir {
        if args.strategies.len() != 1 {
            return Err("catalog runs require exactly one --strategy".into());
        }
        Some(RunFile {
            funding: args.funding,
            version: 1,
            data_dir: dir,
            strategy: args.strategies[0].clone(),
            symbols: args
                .symbols
                .map(|v| v.split(',').map(str::to_owned).collect()),
            bind: args.bind,
            from: args.from,
            to: args.to,
            warmup_ms: args.warmup_ms,
            latency_ms: args.latency_ms,
            seed: args.seed,
            balance: Some(args.balance),
            max_order_notional: args.max_order_notional,
            max_market_exposure: args.max_market_exposure,
            indicators: args.indicators.clone(),
            params: args.params.clone(),
        })
    } else {
        None
    };
    let dataset = run
        .as_ref()
        .map(|r| Dataset::load(&r.data_dir, Some(r)))
        .transpose()
        .map_err(|e| e.to_string())?;

    let raw_params = parse_raw_params(&args.params)?;
    if !raw_params.is_empty() && args.strategies.len() > 1 {
        return Err(
            "--param overrides are only supported for single-strategy runs; specify a single --strategy"
                .to_owned(),
        );
    }
    let (path, from, to) = if let (Some(ds), Some(run)) = (&dataset, &run) {
        (run.data_dir.clone(), ds.from, ds.to)
    } else {
        let path = args
            .parquet
            .ok_or("expected --manifest, --data-dir or --parquet")?;
        if !path.is_file() {
            return Err(format!("Input Parquet file not found: {}", path.display()));
        }
        let from = args.from.ok_or("missing --from")?;
        let to = args.to.ok_or("missing --to")?;
        if to < from {
            return Err("End timestamp --to must be at or after --from".into());
        }
        ReplayReader::open(&path, from, to).map_err(|e| format!("{}: {e}", path.display()))?;
        (path, from, to)
    };
    let initial_balance = Money::from_decimal_exact(args.balance, Currency::USDC())
        .map_err(|err| format!("Invalid --balance: {err}"))?;

    let sim_venue = hyperliquid_simulated_venue_spec(initial_balance)
        .map_err(|err| format!("Failed to configure simulated venue: {err}"))?;
    let venue = sim_venue.venue;
    let decoder = default_decoder_for_venue(venue)
        .map_err(|err| format!("Failed to initialize historical decoder: {err}"))?;
    let instrument = decoder.instrument().clone();

    if let Some(symbol) = args.symbol.as_deref() {
        validate_historical_instrument(&instrument, symbol).map_err(|err| err.to_string())?;
    }

    let mut single_file =
        ReplayBacktestSource::new(decoder).with_funding(args.funding == FundingMode::Required);
    let mut funding_manifest = None;
    if let Some(dir) = &args.funding_catalog
        && args.funding == FundingMode::Required
    {
        let catalog = Catalog::load(&dir.join("catalog.json"))
            .map_err(|err| format!("Invalid --funding-catalog: {err}"))?;
        let (plan, hash) = catalog
            .funding_for_instrument(&instrument, from, to)
            .map_err(|err| format!("Invalid --funding-catalog: {err}"))?;
        single_file = single_file.with_settlements(plan);
        funding_manifest = Some(serde_json::json!({
            "version":1, "funding":args.funding, "funding_catalog_sha256":hash,
            "instrument":instrument.id(), "from":from, "to":to,
        }));
    }

    let risk_gate = RiskAdmissionGate::in_memory_with_config(velo_engine_core::PersistedRiskConfig {
        max_order_notional: args.max_order_notional,
        max_market_exposure: args.max_market_exposure,
        ..velo_engine_core::PersistedRiskConfig::default()
    })
    .map_err(|e| format!("Invalid risk limit: {e}"))?;
    let stop_flag = Arc::new(AtomicBool::new(false));

    let mut mounted = Vec::with_capacity(args.strategies.len());
    let mut status_receivers = Vec::with_capacity(args.strategies.len());

    type StrategyInstance<'a> = (&'a PathBuf, InstrumentAny, Option<Vec<(String, InstrumentAny)>>);
    let instances: Vec<StrategyInstance<'_>> =
        if let Some(ds) = &dataset {
            ds.bindings
                .iter()
                .map(|(binding_id, id)| {
                    let primary = ds
                        .instrument_by_id(*id)
                        .map_err(|e| e.to_string())?
                        .clone();
                    let roles = if let Some(pairs) = ds.role_bindings.get(binding_id) {
                        let resolved = pairs
                            .iter()
                            .map(|(role, role_id)| {
                                ds.instrument_by_id(*role_id)
                                    .map(|inst| (role.clone(), inst.clone()))
                                    .map_err(|e| e.to_string())
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        Some(resolved)
                    } else {
                        None
                    };
                    Ok((&args.strategies[0], primary, roles))
                })
                .collect::<Result<Vec<_>, String>>()?
        } else {
            args.strategies
                .iter()
                .map(|path| (path, instrument.clone(), None))
                .collect()
        };
    for (index, (strategy_path, instrument, role_bindings)) in instances.into_iter().enumerate() {
        let (staged, hash) = stage_strategy_file(strategy_path, args.indicators.as_deref())
            .map_err(|err| format!("Could not load {}: {err}", strategy_path.display()))?;
        let name = strategy_path
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("strategy")
            .to_owned();
        let ordinal = index + 1;
        let run_id = format!("bt-{ordinal}");
        let strategy_id = StrategyId::from(format!("VELO-BT-{ordinal}").as_str());

        let initial_status = StrategyStatus {
            name,
            instrument_id: Some(instrument.id()),
            run_id,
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
        };
        let (status_tx, status_rx) = watch::channel(initial_status);
        status_receivers.push(status_rx);

        let mut guard_config = RuntimeGuardConfig::default().with_stop_flag(Arc::clone(&stop_flag));
        guard_config.historical_seed = Some(args.seed);
        let bars = dataset
            .as_ref()
            .map(|ds| ds.bars(instrument.id()))
            .transpose()
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let factory = if let Some(roles) = role_bindings {
            InProcessBacktestStepHandlerFactory::new_multi(
                staged,
                strategy_id,
                roles,
                None,
                BTreeMap::new(),
                guard_config,
                status_tx,
            )
        } else {
            InProcessBacktestStepHandlerFactory::new(
                staged,
                strategy_id,
                instrument.clone(),
                None,
                BTreeMap::new(),
                guard_config,
                status_tx,
            )
        }
        .with_raw_params(raw_params.clone())
        .with_catalog_start(dataset.as_ref().map(|ds| ds.from))
        .with_catalog_bars(bars);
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
        latency_ms: args.latency_ms,
        mode: BacktestRunMode::Batch {
            chunk_frames: args.chunk_frames,
        },
        risk_gate,
        strategies: mounted,
    };

    let mut handle = if let Some(ds) = dataset.clone() {
        BacktestHostHandle::spawn_with_options(
            sim_venue,
            ds,
            run_cfg,
            Arc::clone(&stop_flag),
            args.return_bucket_ms,
        )
    } else {
        BacktestHostHandle::spawn_with_options(
            sim_venue,
            single_file,
            run_cfg,
            Arc::clone(&stop_flag),
            args.return_bucket_ms,
        )
    }
    .map_err(|err| format!("Failed to start backtest engine: {err}"))?;

    // Wait for engine completion while listening for Ctrl-C to trigger prompt stop_flag cancellation.
    let mut status_rx = handle.subscribe_status();
    let wait_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| format!("Failed to build signal runtime: {err}"))?;
    wait_rt.block_on(async {
        let ctrl_c = tokio::signal::ctrl_c();
        tokio::pin!(ctrl_c);
        loop {
            let state = status_rx.borrow().state;
            if matches!(
                state,
                ReplayState::Completed | ReplayState::Stopped | ReplayState::Failed
            ) {
                break;
            }
            tokio::select! {
                _ = &mut ctrl_c => {
                    stop_flag.store(true, Ordering::SeqCst);
                    break;
                }
                changed = status_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let final_status = handle.wait_blocking();
    let snapshot = handle.snapshot();
    let summary = final_status.summary.unwrap_or(snapshot.summary);
    let return_stats = if args.return_bucket_ms.is_some() {
        snapshot.return_stats
    } else {
        None
    };
    let strategies: Vec<StrategyStatus> = status_receivers
        .into_iter()
        .map(|rx| rx.borrow().clone())
        .collect();

    let any_faulted = strategies.iter().any(|s| s.state == StrategyState::Faulted);
    let succeeded = final_status.state == ReplayState::Completed && !any_faulted;
    let status_label = if succeeded { "completed" } else { "failed" };

    if args.json {
        if let Some(err) = final_status.error.as_deref() {
            eprintln!("velo-runner: {err}");
        }
        let manifest=dataset.as_ref().map(|ds|{
            let bindings:Vec<_>=ds.bindings.iter().zip(&strategies).map(|((id,symbol),s)|serde_json::json!({
                "binding_id":id,"instrument":symbol,"strategy":s.name,"strategy_hash":s.version,"params":s.params
            })).collect();
            serde_json::json!({"version":1,"catalog_sha256":ds.catalog_hash,"funding":args.funding,"from":from,"to":to,"warmup_ms":ds.warmup_ms,"latency_ms":args.latency_ms,"clock":"event/visible-ms","seed":args.seed,"balance":args.balance.normalize(),"max_order_notional":args.max_order_notional,"max_market_exposure":args.max_market_exposure,"bindings":bindings})
        });
        let accounting = |manifest| AccountingOutput {
            manifest,
            ledger: snapshot.ledger,
            attribution: snapshot.attribution,
        };
        let (accounting, funding_catalog) = match manifest {
            Some(m) => (Some(accounting(m)), None),
            None => (None, funding_manifest.map(accounting)),
        };
        let payload = BacktestJsonOutput {
            accounting,
            status: status_label,
            summary: JsonSummary {
                metrics: summary,
                funding_catalog,
            },
            strategies,
            return_stats,
        };
        let encoded = serde_json::to_string_pretty(&payload)
            .map_err(|err| format!("Failed to serialize backtest JSON output: {err}"))?;
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "{encoded}").map_err(|err| err.to_string())?;
        stdout.flush().map_err(|err| err.to_string())?;
    } else {
        write_human_summary(
            status_label,
            final_status.error.as_deref(),
            &summary,
            return_stats.as_ref(),
            &strategies,
        )
        .map_err(|err| err.to_string())?;
    }

    Ok(if succeeded {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn write_human_summary(
    status: &str,
    engine_error: Option<&str>,
    summary: &BacktestSummary,
    return_stats: Option<&BacktestReturnStats>,
    strategies: &[StrategyStatus],
) -> io::Result<()> {
    let mut out = io::stdout().lock();
    let fmt_opt_u64 = |v: Option<u64>| v.map_or_else(|| "-".to_owned(), |n| n.to_string());
    let fmt_opt_money = |v: Option<Money>| v.map_or_else(|| "-".to_owned(), |m| m.to_string());

    writeln!(out, "Backtest Summary ({status})")?;
    writeln!(out, "  {:<28} {}", "Frames", summary.frames)?;
    writeln!(
        out,
        "  {:<28} {} .. {}",
        "Window (ms)",
        fmt_opt_u64(summary.start_time_ms),
        fmt_opt_u64(summary.end_time_ms)
    )?;
    writeln!(
        out,
        "  {:<28} {}",
        "Initial Balance",
        fmt_opt_money(summary.initial_balance)
    )?;
    writeln!(
        out,
        "  {:<28} {}",
        "Final Balance",
        fmt_opt_money(summary.final_balance)
    )?;
    writeln!(
        out,
        "  {:<28} {}",
        "Final Equity",
        fmt_opt_money(summary.final_equity)
    )?;
    writeln!(out, "  {:<28} {}", "Realized PnL", summary.realized_pnl)?;
    writeln!(out, "  {:<28} {}", "Unrealized PnL", summary.unrealized_pnl)?;
    writeln!(out, "  {:<28} {}", "Total Fees", summary.total_fees)?;
    if summary.funding_disabled {
        writeln!(out, "  Funding disabled (unranked experiment)")?;
    } else {
        writeln!(
            out,
            "  {:<28} {}",
            "Funding cashflow", summary.funding_cashflow
        )?;
    }
    writeln!(out, "  {:<28} {}", "Fills", summary.fill_count)?;
    writeln!(out, "  {:<28} {}", "Max Drawdown", summary.max_drawdown)?;
    writeln!(
        out,
        "  {:<28} {}",
        "Pending Unsubmitted", summary.pending_unsubmitted_commands
    )?;
    if let Some(stats) = return_stats {
        let sharpe_str = stats.sharpe.map_or_else(
            || {
                stats
                    .sharpe_unavailable_reason
                    .as_deref()
                    .unwrap_or("unavailable")
                    .to_owned()
            },
            |s| format!("{s:.4}"),
        );
        writeln!(
            out,
            "  {:<28} {} (bucket={}ms, n={})",
            "Sharpe", sharpe_str, stats.bucket_ms, stats.sample_count
        )?;
    }
    if let Some(error) = engine_error {
        writeln!(out, "  {:<28} {}", "Engine Error", error)?;
    }

    if !strategies.is_empty() {
        writeln!(out, "\nStrategies")?;
        writeln!(
            out,
            "  {:<20} {:<10} {:>8} {:>8} {:>8} {:>8}  Error",
            "Name", "State", "Quotes", "Trades", "Books", "Bars"
        )?;
        for s in strategies {
            writeln!(
                out,
                "  {:<20} {:<10} {:>8} {:>8} {:>8} {:>8}  {}",
                s.name,
                s.state.as_str(),
                s.quotes_processed,
                s.trades_processed,
                s.book_updates_processed,
                s.bars_processed,
                s.last_error.as_deref().unwrap_or("-")
            )?;
        }
    }
    out.flush()
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use velo_command::strategy::{StrategyParamSpec, StrategyParamType};

    use super::*;
    use crate::in_process_ts::coerce_cli_params;

    #[test]
    fn parse_raw_params_validates_syntax_and_duplicates() {
        let parsed = parse_raw_params(&[
            "fast=5".to_owned(),
            "spread=0.01".to_owned(),
            "tag=a=b".to_owned(),
        ])
        .unwrap();
        assert_eq!(parsed.get("fast").map(String::as_str), Some("5"));
        assert_eq!(parsed.get("spread").map(String::as_str), Some("0.01"));
        assert_eq!(parsed.get("tag").map(String::as_str), Some("a=b"));

        assert!(parse_raw_params(&["missing_equals".to_owned()]).is_err());
        assert!(parse_raw_params(&["=123".to_owned()]).is_err());
        assert!(parse_raw_params(&["fast=5".to_owned(), "fast=10".to_owned()]).is_err());
    }

    #[test]
    fn positive_u64_rejects_zero_and_non_numeric() {
        assert_eq!(positive_u64("1"), Ok(1));
        assert_eq!(positive_u64("3600000"), Ok(3_600_000));
        assert!(positive_u64("0").is_err());
        assert!(positive_u64("-5").is_err());
        assert!(positive_u64("abc").is_err());
    }

    #[test]
    fn coerce_cli_params_handles_all_declared_types_and_rejects_invalid() {
        let mut schema = BTreeMap::new();
        schema.insert(
            "num".to_owned(),
            StrategyParamSpec {
                param_type: StrategyParamType::Number,
                default: json!(1.5),
                min: None,
                max: None,
                unit: None,
                allowed: None,
                description: None,
            },
        );
        schema.insert(
            "int".to_owned(),
            StrategyParamSpec {
                param_type: StrategyParamType::Integer,
                default: json!(5),
                min: None,
                max: None,
                unit: None,
                allowed: None,
                description: None,
            },
        );
        schema.insert(
            "dec".to_owned(),
            StrategyParamSpec {
                param_type: StrategyParamType::Decimal,
                default: json!("0.01"),
                min: None,
                max: None,
                unit: None,
                allowed: None,
                description: None,
            },
        );
        schema.insert(
            "flag".to_owned(),
            StrategyParamSpec {
                param_type: StrategyParamType::Boolean,
                default: json!(false),
                min: None,
                max: None,
                unit: None,
                allowed: None,
                description: None,
            },
        );
        schema.insert(
            "mode".to_owned(),
            StrategyParamSpec {
                param_type: StrategyParamType::String,
                default: json!("maker"),
                min: None,
                max: None,
                unit: None,
                allowed: None,
                description: None,
            },
        );

        let raw = BTreeMap::from([
            ("num".to_owned(), "2.25".to_owned()),
            ("int".to_owned(), "-10".to_owned()),
            ("dec".to_owned(), "0.025".to_owned()),
            ("flag".to_owned(), "true".to_owned()),
            ("mode".to_owned(), "taker".to_owned()),
        ]);
        let coerced = coerce_cli_params(&schema, &raw).unwrap();
        assert_eq!(coerced["num"], json!(2.25));
        assert_eq!(coerced["int"], json!(-10));
        assert_eq!(coerced["dec"], json!("0.025"));
        assert_eq!(coerced["flag"], json!(true));
        assert_eq!(coerced["mode"], json!("taker"));

        assert!(
            coerce_cli_params(&schema, &BTreeMap::from([("unknown".into(), "1".into())])).is_err()
        );
        assert!(
            coerce_cli_params(&schema, &BTreeMap::from([("num".into(), "NaN".into())])).is_err()
        );
        assert!(
            coerce_cli_params(&schema, &BTreeMap::from([("int".into(), "1.5".into())])).is_err()
        );
        assert!(
            coerce_cli_params(&schema, &BTreeMap::from([("dec".into(), "1e5".into())])).is_err()
        );
        assert!(
            coerce_cli_params(&schema, &BTreeMap::from([("flag".into(), "yes".into())])).is_err()
        );
    }
}
