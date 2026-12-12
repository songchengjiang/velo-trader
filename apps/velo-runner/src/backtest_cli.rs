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
    instruments::Instrument,
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use serde::Serialize;
use tokio::sync::watch;
use velo_command::{
    protocol::{BacktestSummary, ReplayState},
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine::{
    backtest_host::{
        BACKTEST_CHUNK_FRAMES, BacktestHostHandle, BacktestRunConfig, BacktestRunMode,
        MountedBacktestStrategy, MountedHandler, validate_historical_instrument,
    },
    bridge::BridgeTelemetry,
    risk_gate::RiskAdmissionGate,
    strategy_staging::stage_strategy_file,
};
use velo_replay::ReplayReader;
use velo_ts_runtime::RuntimeGuardConfig;
use velo_venues::VenueRegistry;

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
    /// Path to historical L2 Parquet dataset.
    #[arg(long, value_name = "PATH")]
    parquet: PathBuf,

    /// Inclusive start timestamp in Unix milliseconds.
    #[arg(long, value_name = "MS")]
    from: u64,

    /// Exclusive end timestamp in Unix milliseconds.
    #[arg(long, value_name = "MS")]
    to: u64,

    /// Strategy TypeScript file to mount (repeatable for multi-strategy runs).
    #[arg(long = "strategy", required = true, value_name = "FILE")]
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

#[derive(Debug, Serialize)]
struct BacktestJsonOutput {
    status: &'static str,
    summary: BacktestSummary,
    strategies: Vec<StrategyStatus>,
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

fn execute_run(args: RunArgs) -> Result<ExitCode, String> {
    if !args.parquet.is_file() {
        return Err(format!(
            "Input Parquet file not found: {}",
            args.parquet.display()
        ));
    }
    if args.to < args.from {
        return Err("End timestamp `--to` must be at or after `--from`".to_owned());
    }
    // Validate Parquet schema/readability up front before initializing V8 isolates.
    ReplayReader::open(&args.parquet, args.from, args.to)
        .map_err(|err| format!("{}: {err}", args.parquet.display()))?;

    let initial_balance = Money::from_decimal_exact(args.balance, Currency::USDC())
        .map_err(|err| format!("Invalid --balance: {err}"))?;

    let registry = VenueRegistry::with_defaults();
    let venue = registry.default_venue();
    let decoder = velo_replay::default_decoder_for_venue(venue)
        .map_err(|err| format!("Failed to initialize historical decoder: {err}"))?;
    let instrument = decoder.instrument().clone();

    if let Some(symbol) = args.symbol.as_deref() {
        validate_historical_instrument(&instrument, symbol).map_err(|err| err.to_string())?;
    }

    let risk_gate = RiskAdmissionGate::in_memory(args.max_order_notional, args.max_market_exposure);
    let stop_flag = Arc::new(AtomicBool::new(false));
    let pid = std::process::id();

    let mut mounted = Vec::with_capacity(args.strategies.len());
    let mut status_receivers = Vec::with_capacity(args.strategies.len());

    for (index, strategy_path) in args.strategies.iter().enumerate() {
        let (staged, hash) = stage_strategy_file(strategy_path, args.indicators.as_deref())
            .map_err(|err| format!("Could not load {}: {err}", strategy_path.display()))?;
        let name = strategy_path
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("strategy")
            .to_owned();
        let ordinal = index + 1;
        let run_id = format!("bt-{pid}-{ordinal}");
        let strategy_id = StrategyId::from(format!("VELO-BT-{pid}-{ordinal}").as_str());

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
            candle_interval: None,
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
            run_epoch: 1,
        };
        let (status_tx, status_rx) = watch::channel(initial_status);
        status_receivers.push(status_rx);

        let guard_config = RuntimeGuardConfig::default().with_stop_flag(Arc::clone(&stop_flag));
        let factory = InProcessBacktestStepHandlerFactory::new(
            staged,
            strategy_id,
            instrument.clone(),
            None,
            BTreeMap::new(),
            guard_config,
            status_tx,
        );
        mounted.push(MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Factory(Box::new(factory)),
            telemetry: BridgeTelemetry::default(),
            activation_gate: velo_engine::bridge::MountActivationGate::committed(),
        });
    }

    let run_cfg = BacktestRunConfig {
        job_id: 1,
        trader_id: TraderId::from("TRADER-BT"),
        venue,
        parquet_path: args.parquet,
        from_ms: args.from,
        to_ms: args.to,
        initial_balance,
        latency_ms: args.latency_ms,
        mode: BacktestRunMode::Batch {
            chunk_frames: BACKTEST_CHUNK_FRAMES,
        },
        risk_gate,
        strategies: mounted,
    };

    let mut handle = BacktestHostHandle::spawn_with_stop_flag(
        &registry,
        decoder,
        run_cfg,
        Arc::clone(&stop_flag),
    )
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
        let payload = BacktestJsonOutput {
            status: status_label,
            summary,
            strategies,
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
    writeln!(out, "  {:<28} {}", "Fills", summary.fill_count)?;
    writeln!(out, "  {:<28} {}", "Max Drawdown", summary.max_drawdown)?;
    writeln!(
        out,
        "  {:<28} {}",
        "Pending Unsubmitted", summary.pending_unsubmitted_commands
    )?;
    if let Some(error) = engine_error {
        writeln!(out, "  {:<28} {}", "Engine Error", error)?;
    }

    if !strategies.is_empty() {
        writeln!(out, "\nStrategies")?;
        writeln!(
            out,
            "  {:<20} {:<10} {:>8} {:>8} {:>8} {:>8}  {}",
            "Name", "State", "Quotes", "Trades", "Books", "Bars", "Error"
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
