//! Integration tests for PR 3 headless parallel backtest (`velo-runner run` & `velo backtest run`),
//! multi-strategy risk sharing, `--json` contract, OOM/Watchdog/stop_flag isolation, 4-way
//! concurrent parallel execution, and unified `&Cache` `on_quote`/`on_trade`/`on_bar` parity.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use nautilus_backtest::{
    config::{BacktestEngineConfig, SimulatedVenueConfig as NautilusSimulatedVenueConfig},
    engine::BacktestEngine,
};
use nautilus_execution::models::fee::{FeeModelHandle, MakerTakerFeeModel};
use nautilus_model::{
    data::{Bar, BarType, Data, QuoteTick, TradeTick},
    enums::{AggressorSide, BookType},
    identifiers::{StrategyId, TradeId, TraderId},
    instruments::Instrument,
    types::{Currency, Money, Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::watch;
use velo_command::{
    protocol::ReplayState,
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine::{
    backtest_host::{
        BACKTEST_CHUNK_FRAMES, BacktestHostHandle, BacktestRunConfig, BacktestRunMode,
        MountedBacktestStrategy, MountedHandler,
    },
    bridge::{BacktestStepHandlerFactory, BridgeTelemetry, VeloStrategyBridge},
    risk_gate::RiskAdmissionGate,
    strategy_staging::stage_strategy_file,
};
use velo_replay::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder};
use velo_runner::in_process_ts::InProcessBacktestStepHandlerFactory;
use velo_ts_runtime::RuntimeGuardConfig;
use velo_venues::{SimulatedVenueOptions, VenueRegistry};

fn runner_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velo-runner"))
}

fn cli_bin() -> PathBuf {
    let bin = runner_bin().with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
    assert!(
        bin.is_file(),
        "Expected {} next to velo-runner; run `cargo build --locked --workspace --bins`",
        bin.display()
    );
    bin
}

fn write_l2_parquet(path: &Path, rows: &[(i64, &str, &str)]) {
    let times: Vec<i64> = rows.iter().map(|(t, _, _)| *t).collect();
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        rows.len() * 2,
    )));
    for &(_, bid, ask) in rows {
        for px in [bid, ask] {
            let sides = levels.values();
            let level = sides.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(px);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("2.00000");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(1);
            level.append(true);
            sides.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(times)) as _),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn multi_strategy_risk_json_contract_and_cli_passthrough() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("multi.parquet");
    write_l2_parquet(
        &parquet,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 100, "100.0", "101.0"),
            (T0 + 200, "101.5", "102.0"),
            (T0 + 300, "102.0", "102.5"),
        ],
    );

    let indicators_dir = dir.path().join("indicators");
    fs::create_dir(&indicators_dir).unwrap();
    fs::write(
        indicators_dir.join("spread_flag.ts"),
        r#"
import { VeloIndicator } from "@velo/strategy-sdk";
export default VeloIndicator({
  input: "quote",
  create() {
    let n = 0;
    return { update(_input, q) { return ++n; } };
  },
});
"#,
    )
    .unwrap();

    // Strategy A opens 0.02 BTC (~$2.01 notional) on Frame 0 (fits within max-market-exposure 2.50).
    let strat_a = dir.path().join("alpha.ts");
    fs::write(
        &strat_a,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
import spreadFlag from "@velo/indicators/spread_flag";

let sent = false;
export default VeloStrategy({
  indicators: { tick: spreadFlag() },
  on_quote(ctx, _q) {
    if (sent) return;
    sent = true;
    ctx.log(`alpha_tick=${ctx.indicators.tick.read()}`);
    ctx.trade
      .market({ side: "BUY", amount: "0.02000" })
      .then(() => ctx.log("alpha_buy_ok"))
      .catch((e) => ctx.log(`alpha_buy_err=${e?.code}`));
  },
});
"#,
    )
    .unwrap();

    // Strategy B attempts 0.02 BTC (~$2.02 notional) on Frame 1 -> shared RiskAdmissionGate
    // (`--max-market-exposure 2.50`) MUST deny Strategy B because Strategy A already holds 0.02 BTC!
    let strat_b = dir.path().join("beta.ts");
    fs::write(
        &strat_b,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seen = 0;
export default VeloStrategy({
  on_quote(ctx, _q) {
    seen += 1;
    if (seen !== 2) return;
    ctx.trade
      .market({ side: "BUY", amount: "0.02000" })
      .then(() => ctx.log("beta_buy_unexpected_ok"))
      .catch((e) => ctx.log(`beta_buy_denied=${e?.code}`));
  },
});
"#,
    )
    .unwrap();

    let from_s = T0.to_string();
    let to_s = (T0 + 1000).to_string();
    let base_args = [
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--symbol",
        "BTC",
        "--indicators",
        indicators_dir.to_str().unwrap(),
        "--max-order-notional",
        "5",
        "--max-market-exposure",
        "2.5",
        "--strategy",
        strat_a.to_str().unwrap(),
        "--strategy",
        strat_b.to_str().unwrap(),
    ];

    // 1. Direct `velo-runner run --json`
    let direct = Command::new(runner_bin())
        .arg("run")
        .args(base_args)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        direct.status.success(),
        "direct failed: stderr={}",
        String::from_utf8_lossy(&direct.stderr)
    );
    let direct_json: Value = serde_json::from_slice(&direct.stdout).unwrap();
    let obj = direct_json.as_object().unwrap();
    assert_eq!(obj.len(), 3, "fixed top-level JSON schema keys: {obj:?}");
    assert_eq!(direct_json["status"], "completed");
    assert_eq!(direct_json["summary"]["frames"], 4);
    assert_eq!(direct_json["summary"]["fill_count"], 1);
    assert_eq!(direct_json["strategies"].as_array().unwrap().len(), 2);

    let a_logs: Vec<&str> = direct_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let b_logs: Vec<&str> = direct_json["strategies"][1]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(a_logs.contains(&"alpha_tick=1"), "{a_logs:?}");
    assert!(a_logs.contains(&"alpha_buy_ok"), "{a_logs:?}");
    assert!(
        b_logs.iter().any(|l| l.starts_with("beta_buy_denied=")),
        "shared RiskAdmissionGate must block Strategy B: {b_logs:?}"
    );
    assert!(!b_logs.contains(&"beta_buy_unexpected_ok"), "{b_logs:?}");

    // 2. Human-readable output (non-`--json`)
    let human = Command::new(runner_bin())
        .arg("run")
        .args(base_args)
        .output()
        .unwrap();
    assert!(human.status.success());
    let human_stdout = String::from_utf8(human.stdout).unwrap();
    assert!(
        human_stdout.contains("Backtest Summary (completed)"),
        "{human_stdout}"
    );
    assert!(
        human_stdout.contains("alpha") && human_stdout.contains("beta"),
        "{human_stdout}"
    );

    // 3. `velo backtest run` and `velo bt run` CLI passthrough produce identical summary & logs
    for prefix in ["backtest", "bt"] {
        let cli_out = Command::new(cli_bin())
            .env("VELO_RUNNER", runner_bin())
            .args([prefix, "run"])
            .args(base_args)
            .arg("--json")
            .output()
            .unwrap();
        assert!(
            cli_out.status.success(),
            "velo {prefix} run failed: stderr={}",
            String::from_utf8_lossy(&cli_out.stderr)
        );
        let cli_json: Value = serde_json::from_slice(&cli_out.stdout).unwrap();
        assert_eq!(cli_json["status"], direct_json["status"]);
        assert_eq!(cli_json["summary"], direct_json["summary"]);
        assert_eq!(
            cli_json["strategies"][0]["recent_logs"],
            direct_json["strategies"][0]["recent_logs"]
        );
        assert_eq!(
            cli_json["strategies"][1]["recent_logs"],
            direct_json["strategies"][1]["recent_logs"]
        );
    }
}

#[test]
fn oom_strategy_faults_cleanly_and_skips_on_stop() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("oom.parquet");
    write_l2_parquet(
        &parquet,
        &[(T0, "100.0", "101.0"), (T0 + 100, "100.0", "101.0")],
    );
    let strat = dir.path().join("oom_bomb.ts");
    fs::write(
        &strat,
        r#"
const sink: any[] = [];
export default {
  on_quote(ctx) {
    ctx.log("before_oom");
    while (true) {
      sink.push(new Array(262144).fill("velo-oom-test-payload"));
    }
  },
  on_stop(ctx) {
    ctx.log("on_stop_must_be_skipped");
  },
};
"#,
    )
    .unwrap();

    let out = Command::new(runner_bin())
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 500).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();

    assert!(
        !out.status.success(),
        "OOM run must exit non-zero without aborting the process"
    );
    let json: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "expected valid JSON on OOM fault ({e}): stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    assert_eq!(json["status"], "failed", "{json}");
    let st = &json["strategies"][0];
    assert_eq!(st["state"], "faulted", "{st}");
    let err = st["last_error"].as_str().unwrap_or("");
    assert!(
        err.contains("OOM") || err.contains("heap"),
        "expected OOM diagnostic in last_error: {st}"
    );
    let logs: Vec<&str> = st["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        !logs.contains(&"on_stop_must_be_skipped"),
        "on_stop MUST be skipped after OOM: {logs:?}"
    );
}

#[test]
fn infinite_loop_strategy_triggers_watchdog_timeout_and_faults_cleanly() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("loop.parquet");
    write_l2_parquet(
        &parquet,
        &[(T0, "100.0", "101.0"), (T0 + 100, "100.0", "101.0")],
    );
    let strat = dir.path().join("infinite_loop.ts");
    fs::write(
        &strat,
        r#"
export default {
  on_quote() {
    while (true) {}
  },
  on_stop(ctx) {
    ctx.log("on_stop_must_be_skipped");
  },
};
"#,
    )
    .unwrap();

    let started = Instant::now();
    let out = Command::new(runner_bin())
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 500).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    let elapsed = started.elapsed();

    assert!(!out.status.success(), "infinite loop must exit non-zero");
    assert!(
        elapsed < Duration::from_secs(6),
        "watchdog took too long to terminate infinite loop: {elapsed:?}"
    );
    let json: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["status"], "failed", "{json}");
    let st = &json["strategies"][0];
    assert_eq!(st["state"], "faulted", "{st}");
    assert!(
        st["last_error"]
            .as_str()
            .is_some_and(|m| m.contains("time limit")),
        "{st}"
    );
}

#[test]
fn on_start_error_records_faulted_status_and_exits_nonzero() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("start_err.parquet");
    write_l2_parquet(&parquet, &[(T0, "100.0", "101.0")]);
    let strat = dir.path().join("bad_start.ts");
    fs::write(
        &strat,
        r#"
export default {
  on_start() {
    throw new Error("boom_in_on_start");
  },
};
"#,
    )
    .unwrap();

    let out = Command::new(runner_bin())
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 500).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();

    assert!(!out.status.success());
    let json: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["status"], "failed", "{json}");
    let st = &json["strategies"][0];
    assert_eq!(st["state"], "faulted", "{st}");
    assert!(
        st["last_error"]
            .as_str()
            .is_some_and(|m| m.contains("boom_in_on_start")),
        "{st}"
    );
}

#[test]
fn stop_flag_cancels_in_process_strategy_loop_within_200ms() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("cancel.parquet");
    write_l2_parquet(&parquet, &[(T0, "100.0", "101.0")]);
    let strat = dir.path().join("slow_loop.ts");
    fs::write(
        &strat,
        r#"
export default {
  on_quote() {
    while (true) {}
  },
};
"#,
    )
    .unwrap();

    let (staged, hash) = stage_strategy_file(&strat, None).unwrap();
    let registry = VenueRegistry::with_defaults();
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let stop_flag = Arc::new(AtomicBool::new(false));

    let (status_tx, status_rx) = watch::channel(StrategyStatus {
        name: "slow_loop".into(),
        instrument_id: Some(instrument.id()),
        run_id: "bt-cancel-1".into(),
        version: hash,
        state: StrategyState::Starting,
        quotes_processed: 0,
        trades_processed: 0,
        book_updates_processed: 0,
        bars_processed: 0,
        candle_interval: None,
        recent_logs: Vec::new(),
        last_error: None,
    });

    let guard_cfg = RuntimeGuardConfig {
        callback_timeout: Duration::from_secs(30),
        poll_interval: Duration::from_millis(25),
        stop_flag: Some(Arc::clone(&stop_flag)),
        ..RuntimeGuardConfig::default()
    };
    let factory = InProcessBacktestStepHandlerFactory::new(
        staged,
        StrategyId::from("VELO-BT-CANCEL"),
        instrument,
        None,
        BTreeMap::new(),
        guard_cfg,
        status_tx,
    );

    let mut handle = BacktestHostHandle::spawn_with_stop_flag(
        &registry,
        decoder,
        BacktestRunConfig {
            job_id: 1,
            trader_id: TraderId::from("TRADER-BT"),
            venue: registry.default_venue(),
            parquet_path: parquet,
            from_ms: T0 as u64,
            to_ms: (T0 + 500) as u64,
            initial_balance: Money::new(10_000.0, Currency::USDC()),
            latency_ms: 0,
            mode: BacktestRunMode::Batch {
                chunk_frames: BACKTEST_CHUNK_FRAMES,
            },
            risk_gate: RiskAdmissionGate::in_memory(None, None),
            strategies: vec![MountedBacktestStrategy {
                strategy_id: StrategyId::from("VELO-BT-CANCEL"),
                handler: MountedHandler::Factory(Box::new(factory)),
                telemetry: BridgeTelemetry::default(),
            }],
        },
        Arc::clone(&stop_flag),
    )
    .unwrap();

    // Wait until `on_start` has completed so `on_quote`'s infinite loop is running, then cancel.
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    while status_rx.borrow().state == StrategyState::Starting && Instant::now() < wait_deadline {
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(40));
    let cancel_at = Instant::now();
    stop_flag.store(true, Ordering::SeqCst);

    let final_status = handle.wait_blocking();
    let cancel_elapsed = cancel_at.elapsed();
    assert!(
        cancel_elapsed < Duration::from_millis(600),
        "stop_flag cancellation took too long: {cancel_elapsed:?}"
    );
    assert!(
        matches!(
            final_status.state,
            ReplayState::Completed | ReplayState::Stopped | ReplayState::Failed
        ),
        "{final_status:?}"
    );
    let st = status_rx.borrow().clone();
    assert_eq!(st.state, StrategyState::Faulted, "{st:?}");
    assert!(
        st.last_error
            .as_deref()
            .is_some_and(|m| m.contains("cancelled")),
        "{st:?}"
    );
}

#[test]
fn four_way_parallel_headless_backtests_are_isolated_and_deterministic() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("parallel.parquet");
    write_l2_parquet(
        &parquet,
        &[
            (T0, "100.0", "101.0"),
            (T0 + 100, "102.0", "103.0"),
            (T0 + 200, "104.0", "105.0"),
            (T0 + 300, "106.0", "107.0"),
            (T0 + 400, "108.0", "109.0"),
        ],
    );

    let strat_buy = dir.path().join("buy_hold.ts");
    fs::write(
        &strat_buy,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
let n = 0;
export default VeloStrategy({
  on_quote(ctx, _q) {
    n++;
    if (n === 1) void ctx.trade.market({ side: "BUY", amount: "0.01000" });
    if (n === 3) void ctx.trade.market({ side: "SELL", amount: "0.01000", reduce_only: true });
  },
});
"#,
    )
    .unwrap();

    let strat_short = dir.path().join("short_scalp.ts");
    fs::write(
        &strat_short,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
let n = 0;
export default VeloStrategy({
  on_quote(ctx, _q) {
    n++;
    if (n === 1) void ctx.trade.market({ side: "SELL", amount: "0.02000" });
    if (n === 2) void ctx.trade.market({ side: "BUY", amount: "0.02000", reduce_only: true });
  },
});
"#,
    )
    .unwrap();

    // Launch 4 concurrent processes: 2 via `velo backtest run`, 2 via `velo-runner run`
    let configs = [
        (true, T0, T0 + 500, strat_buy.clone(), "10000"),
        (false, T0, T0 + 500, strat_buy.clone(), "10000"),
        (true, T0 + 100, T0 + 500, strat_short.clone(), "20000"),
        (false, T0 + 100, T0 + 500, strat_short.clone(), "20000"),
    ];

    let handles: Vec<_> = configs
        .into_iter()
        .map(|(via_cli, from, to, strat, balance)| {
            let parquet = parquet.clone();
            thread::spawn(move || {
                let from_s = from.to_string();
                let to_s = to.to_string();
                let mut cmd = if via_cli {
                    let mut c = Command::new(cli_bin());
                    c.env("VELO_RUNNER", runner_bin());
                    c.args(["backtest", "run"]);
                    c
                } else {
                    let mut c = Command::new(runner_bin());
                    c.arg("run");
                    c
                };
                let out = cmd
                    .args([
                        "--parquet",
                        parquet.to_str().unwrap(),
                        "--from",
                        &from_s,
                        "--to",
                        &to_s,
                        "--balance",
                        balance,
                        "--strategy",
                        strat.to_str().unwrap(),
                        "--json",
                    ])
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "parallel run failed: stderr={}",
                    String::from_utf8_lossy(&out.stderr)
                );
                serde_json::from_slice::<Value>(&out.stdout).unwrap()
            })
        })
        .collect();

    let results: Vec<Value> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    for r in &results {
        assert_eq!(r["status"], "completed", "{r}");
        assert_eq!(r["summary"]["fill_count"], 2, "{r}");
    }
    // Identical pairs must produce 100% deterministic identical summaries!
    assert_eq!(results[0]["summary"], results[1]["summary"]);
    assert_eq!(results[2]["summary"], results[3]["summary"]);
    // Different strategies/windows must not cross-contaminate!
    assert_ne!(results[0]["summary"], results[2]["summary"]);
    assert_eq!(results[0]["summary"]["frames"], 5);
    assert_eq!(results[2]["summary"]["frames"], 4);
}

#[test]
fn in_process_bridge_provides_cache_queries_in_on_quote_on_trade_and_on_bar() {
    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("all_callbacks_query.ts");
    fs::write(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_quote(ctx, q) {
    const cq = ctx.query.quote();
    const bal = ctx.query.balance();
    ctx.log(`quote:${q.bid_price}/${cq.ask_price}/${bal.base_currency}`);
  },
  on_trade(ctx, t) {
    const cq = ctx.query.quote();
    ctx.log(`trade:${t.price}/qbid=${cq.bid_price}`);
  },
  on_bar(ctx, b) {
    const cq = ctx.query.quote();
    const bal = ctx.query.balance();
    ctx.log(`bar:${b.close}/qask=${cq.ask_price}/${bal.base_currency}`);
  },
});
"#,
    )
    .unwrap();

    let (staged, hash) = stage_strategy_file(&strat, None).unwrap();
    let registry = VenueRegistry::with_defaults();
    let venue = registry.default_venue();
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();
    let bar_type: BarType = format!("{inst_id}-1-MINUTE-LAST-EXTERNAL").into();

    let sim_cfg = registry
        .get(&venue)
        .unwrap()
        .build_simulated_venue(&SimulatedVenueOptions {
            starting_balances: vec![Money::new(10_000.0, Currency::USDC())],
            default_leverage: Decimal::ONE,
            book_type: BookType::L1_MBP,
        })
        .unwrap();

    let engine_cfg = BacktestEngineConfig::builder()
        .trader_id(TraderId::from("TRADER-BT"))
        .load_state(false)
        .save_state(false)
        .bypass_logging(true)
        .build();
    let mut engine = BacktestEngine::new(engine_cfg).unwrap();
    let fee_model = FeeModelHandle::new(MakerTakerFeeModel::new(
        sim_cfg.maker_fee,
        sim_cfg.taker_fee,
    ));
    let nautilus_venue = NautilusSimulatedVenueConfig::builder()
        .venue(sim_cfg.venue)
        .oms_type(sim_cfg.oms_type)
        .account_type(sim_cfg.account_type)
        .book_type(sim_cfg.book_type)
        .starting_balances(sim_cfg.starting_balances)
        .maybe_base_currency(sim_cfg.base_currency)
        .default_leverage(sim_cfg.default_leverage)
        .fee_model(fee_model)
        .build()
        .unwrap();
    engine.add_venue(nautilus_venue).unwrap();
    engine.add_instrument(&instrument).unwrap();

    let (status_tx, status_rx) = watch::channel(StrategyStatus {
        name: "all_callbacks_query".into(),
        instrument_id: Some(inst_id),
        run_id: "bt-all-cb".into(),
        version: hash,
        state: StrategyState::Starting,
        quotes_processed: 0,
        trades_processed: 0,
        book_updates_processed: 0,
        bars_processed: 0,
        candle_interval: None,
        recent_logs: Vec::new(),
        last_error: None,
    });
    let factory = Box::new(InProcessBacktestStepHandlerFactory::new(
        staged,
        StrategyId::from("VELO-BT-ALLCB"),
        instrument,
        Some(bar_type),
        BTreeMap::new(),
        RuntimeGuardConfig::default(),
        status_tx,
    ));
    let (handler, subscriptions) = factory
        .build_on_engine_thread(engine.kernel().cache.clone())
        .unwrap();
    assert!(subscriptions.quotes);
    assert!(subscriptions.trades);
    assert_eq!(subscriptions.bar_types, vec![bar_type]);

    let bridge = VeloStrategyBridge::new_backtest(
        StrategyId::from("VELO-BT-ALLCB"),
        subscriptions,
        handler,
        0,
        RiskAdmissionGate::in_memory(None, None),
        BridgeTelemetry::default(),
    );
    engine.add_strategy(bridge).unwrap();

    let quote = QuoteTick::new(
        inst_id,
        Price::from("50000.0"),
        Price::from("50001.0"),
        Quantity::from("1.00000"),
        Quantity::from("1.00000"),
        1_000_000_000u64.into(),
        1_000_000_000u64.into(),
    );
    let trade = TradeTick::new(
        inst_id,
        Price::from("50000.5"),
        Quantity::from("0.50000"),
        AggressorSide::Buy,
        TradeId::new("T-1"),
        2_000_000_000u64.into(),
        2_000_000_000u64.into(),
    );
    let bar = Bar::new(
        bar_type,
        Price::from("50000.0"),
        Price::from("50010.0"),
        Price::from("49990.0"),
        Price::from("50005.0"),
        Quantity::from("10.00000"),
        3_000_000_000u64.into(),
        3_000_000_000u64.into(),
    );
    engine
        .add_data(
            vec![Data::Quote(quote), Data::Trade(trade), Data::Bar(bar)],
            None,
            false,
            true,
        )
        .unwrap();
    engine.run(None, None, None, false).unwrap();
    engine.dispose();

    let st = status_rx.borrow().clone();
    assert_eq!(st.state, StrategyState::Stopped, "{st:?}");
    assert_eq!(st.quotes_processed, 1);
    assert_eq!(st.trades_processed, 1);
    assert_eq!(st.bars_processed, 1);
    assert_eq!(
        st.recent_logs,
        vec![
            "quote:50000.0/50001.0/USDC",
            "trade:50000.5/qbid=50000.0",
            "bar:50005.0/qask=50001.0/USDC",
        ]
    );
}
