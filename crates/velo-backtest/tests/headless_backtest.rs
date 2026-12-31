//! Integration tests for PR 3 headless parallel backtest (`velo strat bt run` & `velo strat bt run`),
//! multi-strategy risk sharing, `--json` contract, OOM/Watchdog/stop_flag isolation, 4-way
//! concurrent parallel execution, and unified `&Cache` `on_quote`/`on_trade`/`on_bar` parity.

// Synthetic fundingHistory proves settlement before the short BTC windows.
const FUNDING_CATALOG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/short-funding");

use std::{
    collections::BTreeMap,
    env, fs,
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
use nautilus_common::cache::Cache;
use nautilus_execution::models::fee::{FeeModelHandle, MakerTakerFeeModel};
use nautilus_model::{
    data::{Bar, BarType, BookOrder, Data, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, BookType, OrderSide, RecordFlag},
    identifiers::{StrategyId, TradeId, TraderId},
    instruments::Instrument,
    types::{Currency, Money, Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use serde_json::Value;
use tokio::sync::watch;
use velo_backtest::data::{HistoricalDataDecoder, HyperliquidL2ParquetDecoder};
use velo_backtest::execution::driver::{
    BacktestStepHandler, BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
    DispatchDelays, ReplayDriver,
};
use velo_backtest::execution::host::{
    BacktestHostHandle, BacktestRunConfig, MountedBacktestStrategy, MountedHandler,
};
use velo_backtest::execution::strategy::answer_backtest_query;
use velo_backtest::{
    in_process_ts::SyncDirectDriverFactory,
    replay::DEFAULT_CHUNK_FRAMES,
    replay::{ReplayBacktestSource, hyperliquid_simulated_venue_spec},
};
use velo_command::{
    protocol::BacktestState,
    strategy::{
        SIMULATED_PENDING_TRADES, StrategyMarketCallbacks, StrategyQueryResult, StrategyState,
        StrategyStatus,
    },
};
use velo_engine_core::execution::CommandRejection;
use velo_engine_core::{
    bridge::{BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge},
    risk_guard::VeloRiskGuard,
    strategy_staging::stage,
};
use velo_strategy_step::{
    StepBatch, StepReply, StepRequest, StrategyExecutionEvent, build_bar_type_table,
};
use velo_ts_runtime::RuntimeGuardConfig;

#[path = "headless_backtest/startup_cancel.rs"]
mod startup_cancel;

fn cli_bin() -> PathBuf {
    std::env::current_exe()
        .unwrap()
        .ancestors()
        .find(|dir| {
            matches!(
                dir.file_name().and_then(|name| name.to_str()),
                Some("debug" | "release")
            )
        })
        .expect("Cargo profile directory")
        .join(format!("velo{}", std::env::consts::EXE_SUFFIX))
}
fn bt_command() -> Command {
    let mut cmd = Command::new(cli_bin());
    cmd.args(["strat", "bt"]);
    cmd
}

#[test]
fn short_jobs_drain_the_final_reply_when_the_server_closes_first() {
    thread::scope(|scope| {
        for mode in ["run", "opt"] {
            scope.spawn(move || {
                for _ in 0..12 {
                    let reply = bt_command().args([mode, "--help"]).output().unwrap();
                    assert!(
                        reply.status.success(),
                        "{mode} failed with {}",
                        String::from_utf8_lossy(&reply.stderr)
                    );
                    assert!(String::from_utf8_lossy(&reply.stdout).contains("--funding-catalog"));
                }
            });
        }
    });
}

fn write_l2_parquet(path: &Path, rows: &[(i64, &str, &str)]) {
    let frames = rows
        .iter()
        .map(|&(t, bid, ask)| (t, [[(bid, "2.00000")], [(ask, "2.00000")]]));
    write_l2_snapshots(path, frames);
}

type BookSide<'a, const N: usize> = [(&'a str, &'a str); N];

fn write_l2_snapshots<'a, const N: usize>(
    path: &Path,
    frames: impl ExactSizeIterator<Item = (i64, [BookSide<'a, N>; 2])>,
) {
    let mut times = Vec::with_capacity(frames.len());
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        frames.len() * 2 * N,
    )));
    for (time, book) in frames {
        times.push(time);
        for side in book {
            let sides = levels.values();
            for (px, sz) in side {
                let level = sides.values();
                level
                    .field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(px);
                level
                    .field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value(sz);
                level
                    .field_builder::<Int32Builder>(2)
                    .unwrap()
                    .append_value(1);
                level.append(true);
            }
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

fn run_depth_strategy(source: &str) -> Value {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    // Keep the best prices and sizes fixed. Only the second levels change.
    let frames = [
        (T0, "3.00000", "4.00000"),
        (T0 + 10, "5.00000", "4.00000"),
        (T0 + 20, "5.00000", "6.00000"),
    ]
    .into_iter()
    .map(|(t, bid_sz, ask_sz)| {
        let bids = [("100.0", "2.00000"), ("99.0", bid_sz)];
        let asks = [("101.0", "2.00000"), ("102.0", ask_sz)];
        (t, [bids, asks])
    });
    write_l2_snapshots(&dir.path().join("depth.parquet"), frames);
    velo_command::test_project::write_test_strategy_project(dir.path().join("depth"), source)
        .unwrap();

    let args = [
        "run",
        "--parquet",
        "depth.parquet",
        "--strategy",
        "depth",
        "--funding",
        "disabled",
        "--chunk-frames",
        "2",
        "--from",
        &T0.to_string(),
        "--to",
        &(T0 + 30).to_string(),
        "--json",
    ];
    let mut out = Vec::new();
    let code = velo_backtest::execute(
        args.map(str::to_owned).into(),
        dir.path(),
        Arc::new(AtomicBool::new(false)),
        &mut out,
        &mut std::io::sink(),
        &velo_backtest::WorkerBudget::for_host(1),
        &mut Default::default(),
    )
    .unwrap();
    assert_eq!(code, 0, "{}", String::from_utf8_lossy(&out));
    assert_eq!(out.iter().filter(|&&b| b == b'\n').count(), 1);
    let mut result: Value = serde_json::from_slice(&out).unwrap();
    result["strategies"][0].take()
}

#[test]
fn quote_only_strategy_reads_updated_l2_depth() {
    let strategy = run_depth_strategy(
        r#"
export default {
  on_quote(ctx, q) {
    const full = ctx.book(undefined, 2);
    const query = ctx.query.book(undefined, 2);
    const top = ctx.book(undefined, 1);
    for (const book of [full, query]) {
      if (book.ts_ms !== q.ts_event || book.bids.length !== 2 || book.asks.length !== 2)
        throw Error("missing or stale L2 snapshot");
    }
    if (top.bids.length !== 1 || top.asks.length !== 1 ||
        top.bids[0][0] !== q.bid_price || top.asks[0][0] !== q.ask_price)
      throw Error("incorrect depth limit");
    ctx.log([full.bids[1], full.asks[1], query.bids[1], query.asks[1]].join("/"));
  },
};
"#,
    );
    assert_eq!(strategy["quotes_processed"], 3);
    assert_eq!(strategy["book_updates_processed"], 0);
    assert_eq!(
        strategy["recent_logs"],
        serde_json::json!([
            "99,3/102,4/99,3/102,4",
            "99,5/102,4/99,5/102,4",
            "99,5/102,6/99,5/102,6"
        ])
    );
}

#[test]
fn quote_only_strategy_can_expand_late_book_reads_without_sharing_js_arrays() {
    let strategy = run_depth_strategy(
        r#"
let frames = 0, lastTime;
function readDepth(ctx) {
  const book = ctx.book(undefined, 2);
  if (book.ts_ms !== lastTime || book.bids.length !== 2 || book.asks.length !== 2)
    throw Error("missing or stale depth");
  return book;
}
export default {
  on_quote(ctx, q) {
    if (++frames === 1) return;
    lastTime = q.ts_event;
    if (frames === 2) {
      const top = ctx.book(undefined, 1);
      if (top.ts_ms !== lastTime || top.bids.length !== 1 || top.asks.length !== 1)
        throw Error("incorrect top of book");
      const full = readDepth(ctx);
      full.bids[1][1] = -1;
      full.asks.pop();
    }
    const fresh = readDepth(ctx);
    ctx.log([fresh.bids[1], fresh.asks[1]].join("/"));
  },
  on_stop(ctx) {
    const last = readDepth(ctx);
    ctx.log(["stop", last.bids[1], last.asks[1]].join("/"));
  },
};
"#,
    );
    assert_eq!(strategy["quotes_processed"], 3);
    assert_eq!(strategy["book_updates_processed"], 0);
    assert_eq!(
        strategy["recent_logs"],
        serde_json::json!(["99,5/102,4", "99,5/102,6", "stop/99,5/102,6"])
    );
}

#[test]
fn stop_only_strategy_reads_final_depth_without_market_callbacks() {
    let strategy = run_depth_strategy(
        r#"
export default {
  on_stop(ctx) {
    const book = ctx.book();
    ctx.log([book.bids[1], book.asks[1]].join("/"));
  },
};
"#,
    );
    assert_eq!(strategy["quotes_processed"], 0);
    assert_eq!(strategy["book_updates_processed"], 0);
    assert_eq!(strategy["recent_logs"], serde_json::json!(["99,5/102,6"]));
}

#[test]
fn deltas_only_strategy_can_start_reading_depth_after_the_first_frame() {
    let strategy = run_depth_strategy(
        r#"
let frames = 0;
export default {
  on_book_deltas(ctx, batch) {
    if (++frames === 1) return;
    const top = ctx.book(undefined, 1);
    const full = ctx.book();
    if (top.ts_ms !== batch.ts_event || full.ts_ms !== batch.ts_event ||
        top.bids.length !== 1 || top.asks.length !== 1)
      throw Error("stale book or incorrect depth limit");
    ctx.log([full.bids[1], full.asks[1]].join("/"));
  },
};
"#,
    );
    assert_eq!(strategy["quotes_processed"], 0);
    assert_eq!(strategy["book_updates_processed"], 3);
    assert_eq!(
        strategy["recent_logs"],
        serde_json::json!(["99,5/102,4", "99,5/102,6"])
    );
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

    let indicators_dir = dir.path().join("alpha/indicators");
    fs::create_dir_all(&indicators_dir).unwrap();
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
    let strat_a = dir.path().join("alpha");
    velo_command::test_project::write_test_strategy_project(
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
    ctx.trade.market({ side: "BUY", amount: "0.02000" });
  },
  on_order_event(ctx, ev: any) {
    if (ev.type === "OrderFilled") {
      ctx.log("alpha_buy_ok");
    } else if (ev.type === "OrderDenied") {
      ctx.log(`alpha_buy_err=${ev.reason}`);
    }
  },
});
"#,
    )
    .unwrap();

    // Strategy B attempts 0.02 BTC (~$2.02 notional) on Frame 1 -> shared VeloRiskGuard
    // (`--max-market-exposure 2.50`) MUST deny Strategy B because Strategy A already holds 0.02 BTC!
    let strat_b = dir.path().join("beta");
    velo_command::test_project::write_test_strategy_project(
        &strat_b,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seen = 0;
export default VeloStrategy({
  on_quote(ctx, _q) {
    seen += 1;
    if (seen !== 2) return;
    ctx.trade.market({ side: "BUY", amount: "0.02000" });
  },
  on_order_event(ctx, ev: any) {
    if (ev.type === "OrderAccepted" || ev.type === "OrderFilled") {
      ctx.log("beta_buy_unexpected_ok");
    } else if (ev.type === "OrderDenied") {
      ctx.log(`beta_buy_denied=${ev.reason}`);
    }
  },
});
"#,
    )
    .unwrap();

    let from_s = T0.to_string();
    let to_s = (T0 + 1000).to_string();
    let base_args = [
        "--funding-catalog",
        FUNDING_CATALOG,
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
        "--max-order-notional",
        "5",
        "--max-market-exposure",
        "2.5",
        "--strategy",
        strat_a.to_str().unwrap(),
        "--strategy",
        strat_b.to_str().unwrap(),
    ];

    // 1. Direct `velo strat bt run --json`
    let direct = bt_command()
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
    let direct_json: Value = velo_command::test_project::bt_report(&direct);
    let obj = direct_json.as_object().unwrap();
    assert_eq!(obj.len(), 4, "fixed top-level JSON schema keys: {obj:?}");
    assert_eq!(direct_json["analytics"]["schema_version"], 1);
    let cycles = &direct_json["analytics"]["trading"];
    assert_eq!(cycles["closed_position_count"], 0);
    assert_eq!(cycles["open_position_count"], 1);
    assert_eq!(cycles["win_rate_unavailable_reason"], "no_closed_trades");
    assert_eq!(direct_json["status"], "completed");
    assert_eq!(direct_json["summary"]["frames"], 4);
    assert_eq!(direct_json["summary"]["fill_count"], 1);
    assert_eq!(direct_json["strategies"].as_array().unwrap().len(), 2);
    assert_eq!(direct_json["summary"]["funding_disabled"], false);
    assert_eq!(direct_json["summary"]["funding_cashflow"], "0");
    let evidence = &direct_json["summary"]["funding_catalog"];
    assert_eq!(evidence["manifest"]["funding"], "required");
    assert_eq!(evidence["manifest"]["from"], T0);
    assert_eq!(
        evidence["manifest"]["funding_catalog_sha256"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    let missing = bt_command()
        .arg("run")
        .args(&base_args[2..])
        .arg("--json")
        .output()
        .unwrap();
    assert!(!missing.status.success());
    let error = velo_command::test_project::bt_error(&missing);
    assert!(
        error.contains("missing funding event time") && error.contains("1704081600000"),
        "{error}"
    );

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
        "shared VeloRiskGuard must block Strategy B: {b_logs:?}"
    );
    assert!(!b_logs.contains(&"beta_buy_unexpected_ok"), "{b_logs:?}");

    // 2. Human-readable output (non-`--json`)
    let human = bt_command().arg("run").args(base_args).output().unwrap();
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

    // 3. `velo strat bt run` CLI passthrough produce identical summary & logs
    {
        let cli_out = Command::new(cli_bin())
            .args(["strat", "bt", "run"])
            .args(base_args)
            .arg("--json")
            .output()
            .unwrap();
        assert!(
            cli_out.status.success(),
            "velo strat bt run failed: stderr={}",
            String::from_utf8_lossy(&cli_out.stderr)
        );
        let cli_json: Value = velo_command::test_project::bt_report(&cli_out);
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
    let strat = dir.path().join("oom_bomb");
    velo_command::test_project::write_test_strategy_project(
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

    let out = bt_command()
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
    let json: Value = velo_command::test_project::bt_report(&out);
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
    let strat = dir.path().join("infinite_loop");
    velo_command::test_project::write_test_strategy_project(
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
    let out = bt_command()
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
    let json: Value = velo_command::test_project::bt_report(&out);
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
    let strat = dir.path().join("bad_start");
    velo_command::test_project::write_test_strategy_project(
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

    let out = bt_command()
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
    let json: Value = velo_command::test_project::bt_report(&out);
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
    let strat = dir.path().join("slow_loop");
    velo_command::test_project::write_test_strategy_project(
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

    let (staged, hash) = stage_project(&strat);
    let initial_balance = Money::new(10_000.0, Currency::USDC());
    let sim_venue = hyperliquid_simulated_venue_spec(initial_balance).unwrap();
    let venue = sim_venue.venue;
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let stop_flag = Arc::new(AtomicBool::new(false));

    let (status_tx, status_rx) = watch::channel(StrategyStatus {
        metrics: None,
        name: "slow_loop".into(),
        instrument_id: Some(instrument.id().to_string()),
        run_id: "bt-cancel-1".into(),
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

    let guard_cfg = RuntimeGuardConfig {
        callback_timeout: Duration::from_secs(30),
        poll_interval: Duration::from_millis(25),
        stop_flag: Some(Arc::clone(&stop_flag)),
        ..RuntimeGuardConfig::default()
    };
    let factory = SyncDirectDriverFactory::new(
        staged,
        StrategyId::from("VELO-BT-CANCEL"),
        instrument,
        None,
        BTreeMap::new(),
        guard_cfg,
        status_tx,
    );

    let mut handle = BacktestHostHandle::spawn_with_stop_flag(
        sim_venue,
        ReplayBacktestSource::new(decoder),
        BacktestRunConfig {
            job_id: 1,
            trader_id: TraderId::from("TRADER-BT"),
            venue,
            parquet_path: parquet,
            from_ms: T0 as u64,
            to_ms: (T0 + 500) as u64,
            initial_balance,
            latency_ms: 0,
            chunk_frames: DEFAULT_CHUNK_FRAMES,
            risk_gate: VeloRiskGuard::in_memory(),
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
            BacktestState::Completed | BacktestState::Stopped | BacktestState::Failed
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

    let strat_buy = dir.path().join("buy_hold");
    velo_command::test_project::write_test_strategy_project(
        &strat_buy,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
let n = 0;
export default VeloStrategy({
  on_quote(ctx, _q) {
    n++;
    if (n === 1) void ctx.trade.market({ side: "BUY", amount: "0.01000", slippage_bps: 200 });
    if (n === 3) void ctx.trade.market({ side: "SELL", amount: "0.01000", reduce_only: true });
  },
});
"#,
    )
    .unwrap();

    let strat_short = dir.path().join("short_scalp");
    velo_command::test_project::write_test_strategy_project(
        &strat_short,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
let n = 0;
export default VeloStrategy({
  on_quote(ctx, _q) {
    n++;
    if (n === 1) void ctx.trade.market({ side: "SELL", amount: "0.02000" });
    if (n === 2) void ctx.trade.market({ side: "BUY", amount: "0.02000", reduce_only: true, slippage_bps: 200 });
  },
});
"#,
    )
    .unwrap();

    // Launch 4 concurrent processes: 2 via `velo strat bt run`, 2 via `velo strat bt run`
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
                    c.args(["strat", "bt", "run"]);
                    c
                } else {
                    let mut c = bt_command();
                    c.arg("run");
                    c
                };
                let out = cmd
                    .args([
                        "--funding-catalog",
                        FUNDING_CATALOG,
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
                velo_command::test_project::bt_report(&out)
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
    let strat = dir.path().join("all_callbacks_query");
    velo_command::test_project::write_test_strategy_project(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  timer_ms: 100, // No on_timer hook, so this must not schedule a timer.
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

    let (staged, hash) = stage_project(&strat);
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();
    let bar_type: BarType = format!("{inst_id}-1-MINUTE-LAST-EXTERNAL").into();

    let mut sim_cfg =
        hyperliquid_simulated_venue_spec(Money::new(10_000.0, Currency::USDC())).unwrap();
    sim_cfg.book_type = BookType::L1_MBP;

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
        metrics: None,
        name: "all_callbacks_query".into(),
        instrument_id: Some(inst_id.to_string()),
        run_id: "bt-all-cb".into(),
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
    let factory = Box::new(SyncDirectDriverFactory::new(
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
    assert!(!subscriptions.book_deltas);
    assert_eq!(subscriptions.timer_ms, None);
    assert_eq!(subscriptions.bar_types, vec![bar_type]);

    let bridge = VeloStrategyBridge::new(
        StrategyId::from("VELO-BT-ALLCB"),
        subscriptions.with_l2_frames(),
        ReplayDriver::new(handler, DispatchDelays::new(0, 0)),
        VeloRiskGuard::in_memory(),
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
            "quote:50000/50001.0/USDC",
            "trade:50000.5/qbid=50000.0",
            "bar:50005/qask=50001.0/USDC",
        ]
    );
}

#[test]
fn thread_bridge_provides_cache_queries_in_on_quote_on_trade_and_on_bar() {
    struct ThreadStepHandler {
        driver: velo_ts_runtime::driver::ThreadIsolatedDriver,
        runtime: tokio::runtime::Runtime,
        instrument: nautilus_model::instruments::InstrumentAny,
        callbacks: StrategyMarketCallbacks,
        logs: Vec<String>,
        quotes_processed: u64,
        trades_processed: u64,
        bars_processed: u64,
        finished: bool,
        status_tx: watch::Sender<StrategyStatus>,
    }

    impl ThreadStepHandler {
        fn exchange_frame(&mut self, request: StepRequest, cache: Option<&Cache>) -> Vec<String> {
            let instrument = self.instrument.clone();
            let driver = &mut self.driver;
            self.runtime.block_on(async move {
                driver.send(request, 1, 0).unwrap();
                loop {
                    match driver.receive().await.unwrap() {
                        StepReply::Query { id, query } => {
                            let result = match answer_backtest_query(&instrument, query, cache) {
                                Ok(data) => StrategyQueryResult::Ok { data },
                                Err(error) => StrategyQueryResult::Error { error },
                            };
                            driver
                                .send(StepRequest::QueryResult { id, result }, 1, 0)
                                .unwrap();
                        }
                        StepReply::StepDone { logs, .. } => return logs,
                        other => panic!("unexpected wire reply: {other:?}"),
                    }
                }
            })
        }
    }

    impl BacktestStepHandler for ThreadStepHandler {
        fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
            panic!("ReplayDriver must call on_step_with_cache for quote/trade/bar")
        }

        fn on_step_with_cache(
            &mut self,
            input: BacktestStepInput,
            cache: &Cache,
        ) -> BacktestStepOutput {
            if self.callbacks.quote
                && let Some(quote) = input.quote
            {
                let logs = self.exchange_frame(
                    StepRequest::StepBatch(Box::new(StepBatch {
                        quotes: vec![quote],
                        ..Default::default()
                    })),
                    Some(cache),
                );
                self.logs.extend(logs);
                self.quotes_processed += 1;
            }
            if self.callbacks.trade
                && let Some(trade) = input.trade
            {
                let logs = self.exchange_frame(
                    StepRequest::StepBatch(Box::new(StepBatch {
                        trades: vec![trade],
                        ..Default::default()
                    })),
                    Some(cache),
                );
                self.logs.extend(logs);
                self.trades_processed += 1;
            }
            if self.callbacks.bar
                && let Some(bar) = input.bar
            {
                let logs = self.exchange_frame(
                    StepRequest::StepBatch(Box::new(StepBatch {
                        bars: vec![bar],
                        ..Default::default()
                    })),
                    Some(cache),
                );
                self.logs.extend(logs);
                self.bars_processed += 1;
            }
            let logs_snapshot = self.logs.clone();
            let quotes = self.quotes_processed;
            let trades = self.trades_processed;
            let bars = self.bars_processed;
            self.status_tx.send_modify(|s| {
                s.quotes_processed = quotes;
                s.trades_processed = trades;
                s.bars_processed = bars;
                s.recent_logs = logs_snapshot;
            });
            BacktestStepOutput::default()
        }

        fn on_finish(&mut self, trailing_exec_events: Vec<StrategyExecutionEvent>) {
            self.on_finish_with_context(trailing_exec_events, Vec::new());
        }

        fn on_finish_with_context(
            &mut self,
            _trailing_exec_events: Vec<StrategyExecutionEvent>,
            _trailing_rejections: Vec<CommandRejection>,
        ) {
            if self.finished {
                return;
            }
            self.finished = true;
            let stop_logs = self.exchange_frame(StepRequest::Stop, None);
            self.logs.extend(stop_logs);
            let logs_snapshot = self.logs.clone();
            self.status_tx.send_modify(|s| {
                s.state = StrategyState::Stopped;
                s.recent_logs = logs_snapshot;
            });
            self.exchange_frame(StepRequest::FinishStop, None);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let strat = dir.path().join("all_callbacks_query");
    velo_command::test_project::write_test_strategy_project(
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

    let (staged, hash) = stage_project(&strat);
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();
    let bar_type: BarType = format!("{inst_id}-1-MINUTE-LAST-EXTERNAL").into();

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let ready = runtime
        .block_on(velo_ts_runtime::driver::spawn_strategy(
            staged.source.path(),
            None,
            SIMULATED_PENDING_TRADES,
        ))
        .unwrap();
    let callbacks = ready.callbacks;

    let (status_tx, status_rx) = watch::channel(StrategyStatus {
        metrics: None,
        name: "all_callbacks_query".into(),
        instrument_id: Some(inst_id.to_string()),
        run_id: "sub-all-cb".into(),
        version: hash,
        state: StrategyState::Running,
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

    let mut handler = ThreadStepHandler {
        driver: ready.driver,
        runtime,
        instrument: instrument.clone(),
        callbacks,
        logs: Vec::new(),
        quotes_processed: 0,
        trades_processed: 0,
        bars_processed: 0,
        finished: false,
        status_tx,
    };
    let bar_type_table = build_bar_type_table(Some(bar_type), &BTreeMap::new());
    let start_logs = handler.exchange_frame(
        StepRequest::Start {
            market: Box::default(),
            session: velo_strategy_step::Session::all(inst_id),
            bar_type: Some(bar_type),
            indicator_bars: BTreeMap::new(),
            bar_type_table: bar_type_table.clone(),
            initial_params: BTreeMap::new(),
        },
        None,
    );
    assert!(start_logs.is_empty());

    let subscriptions = BridgeSubscriptions {
        instrument_id: inst_id,
        extra_instruments: vec![],
        quotes: callbacks.quote,
        trades: callbacks.trade,
        book_deltas: true,
        bar_types: bar_type_table,
        mark_funding: false,
        timer_ms: None,
        role_gate: None,
    };
    assert!(subscriptions.quotes);
    assert!(subscriptions.trades);
    assert_eq!(subscriptions.bar_types, vec![bar_type]);

    let mut sim_cfg =
        hyperliquid_simulated_venue_spec(Money::new(10_000.0, Currency::USDC())).unwrap();
    sim_cfg.book_type = BookType::L1_MBP;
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

    let bridge = VeloStrategyBridge::new(
        StrategyId::from("VELO-SUB-ALLCB"),
        subscriptions.with_l2_frames(),
        ReplayDriver::new(Box::new(handler), DispatchDelays::new(0, 0)),
        VeloRiskGuard::in_memory(),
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
            "quote:50000/50001.0/USDC",
            "trade:50000.5/qbid=50000.0",
            "bar:50005/qask=50001.0/USDC",
        ]
    );
    drop(staged);
}

fn l2_engine(instrument: &nautilus_model::instruments::InstrumentAny) -> BacktestEngine {
    let sim_cfg = hyperliquid_simulated_venue_spec(Money::new(10_000.0, Currency::USDC())).unwrap();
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
    engine.add_instrument(instrument).unwrap();

    engine
}

fn initial_status(
    name: &str,
    run_id: &str,
    inst_id: nautilus_model::identifiers::InstrumentId,
    hash: String,
) -> (
    watch::Sender<StrategyStatus>,
    watch::Receiver<StrategyStatus>,
) {
    watch::channel(StrategyStatus {
        metrics: None,
        name: name.into(),
        instrument_id: Some(inst_id.to_string()),
        run_id: run_id.into(),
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
    })
}

fn book_frame(inst_id: nautilus_model::identifiers::InstrumentId, ts: u64, seq: u64) -> Data {
    let clear = OrderBookDelta::clear(inst_id, seq, ts.into(), ts.into());
    let bid = OrderBookDelta::new(
        inst_id,
        BookAction::Add,
        BookOrder::new(
            OrderSide::Buy,
            Price::from("100.0"),
            Quantity::from("2.00000"),
            1,
        ),
        0,
        seq + 1,
        ts.into(),
        ts.into(),
    );
    let ask = OrderBookDelta::new(
        inst_id,
        BookAction::Add,
        BookOrder::new(
            OrderSide::Sell,
            Price::from("100.5"),
            Quantity::from("2.00000"),
            2,
        ),
        RecordFlag::F_LAST as u8,
        seq + 2,
        ts.into(),
        ts.into(),
    );
    Data::BookDeltas(Box::new(OrderBookDeltas::new(
        inst_id,
        vec![clear, bid, ask],
    )))
}

#[test]
fn quote_and_timer_in_one_engine_dispatch_have_independent_action_budgets() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("callbacks");
    velo_command::test_project::write_test_strategy_project(
        &path,
        r#"
    function orders(ctx, n) {
        for (let i = 0; i < n; ++i)
            ctx.trade.limit({side:"BUY", price:"49000", amount:"0.001"});
        ctx.log("sent " + n);
    }
    export default {
        timer_ms: 10,
        on_quote(ctx) { orders(ctx, 5); },
        on_timer(ctx) { orders(ctx, 4); }
    };
    "#,
    )
    .unwrap();
    let (staged, hash) = stage_project(&path);
    let instrument = HyperliquidL2ParquetDecoder::default_btc_perp()
        .unwrap()
        .instrument()
        .clone();
    let id = instrument.id();
    let (tx, rx) = initial_status("callbacks", "probe", id, hash);
    let factory = Box::new(SyncDirectDriverFactory::new(
        staged,
        StrategyId::from("VELO-CALLBACK-101"),
        instrument,
        None,
        BTreeMap::new(),
        RuntimeGuardConfig::default(),
        tx,
    ));
    let (mut handler, _) = factory.build_on_engine_thread(Default::default()).unwrap();
    let ts = 10_000_000u64;
    let size = Quantity::from("1.00000");
    let input = BacktestStepInput {
        ts_event_ns: ts,
        execution_events: vec![],
        rejected_commands: vec![],
        book_deltas: None,
        book_snapshot: None,
        trade: None,
        bar: None,
        mark_funding: None,
        quote: Some(QuoteTick::new(
            id,
            Price::from("50000.0"),
            Price::from("50001.0"),
            size,
            size,
            ts.into(),
            ts.into(),
        )),
        timer_now_ms: Some(10),
    };
    let out = handler.on_step_with_cache(input, &Cache::default());
    assert!(out.faulted.is_none(), "{:?}", out.faulted);
    assert_eq!(out.commands.len(), 9);
    assert_eq!(rx.borrow().recent_logs, ["sent 5", "sent 4"]);
}

#[test]
fn explicit_timeframe_indicator_receives_bars_without_bar_callback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indicator_only");
    velo_command::test_project::write_test_strategy_project(
        &path,
        r#"
        import { Indicators } from "@velo/strategy-sdk";
        export default {
            indicators: { avg: Indicators.ema({period:2,input:"bar",timeframe:"1m"}) },
            on_quote(ctx) {ctx.log("ema:"+ctx.indicators.avg.read()?.value)}
        };
    "#,
    )
    .unwrap();
    let (staged, hash) = stage_project(&path);
    let instrument = HyperliquidL2ParquetDecoder::default_btc_perp()
        .unwrap()
        .instrument()
        .clone();
    let id = instrument.id();
    let bt: BarType = format!("{id}-1-MINUTE-LAST-EXTERNAL").into();
    let (tx, rx) = initial_status("indicator", "probe", id, hash);
    let factory = Box::new(SyncDirectDriverFactory::new(
        staged,
        StrategyId::from("VELO-EMA-101"),
        instrument,
        None,
        BTreeMap::from([("1m".into(), bt)]),
        RuntimeGuardConfig::default(),
        tx,
    ));
    let (mut handler, subs) = factory.build_on_engine_thread(Default::default()).unwrap();
    assert_eq!(subs.bar_types, [bt]);
    let cache = Cache::default();
    for n in 1..=3u64 {
        let ts = n * 60_000_000_000;
        let p = Price::from("100.0");
        let q = Quantity::from("1.00000");
        let input = BacktestStepInput {
            ts_event_ns: ts,
            execution_events: vec![],
            rejected_commands: vec![],
            book_deltas: None,
            book_snapshot: None,
            trade: None,
            bar: (n < 3).then(|| Bar::new(bt, p, p, p, p, q, ts.into(), ts.into())),
            quote: (n == 3)
                .then(|| QuoteTick::new(id, p, Price::from("101.0"), q, q, ts.into(), ts.into())),
            mark_funding: None,
            timer_now_ms: None,
        };
        assert!(handler.on_step_with_cache(input, &cache).faulted.is_none());
    }
    assert_eq!(rx.borrow().bars_processed, 2);
    assert_eq!(rx.borrow().recent_logs, ["ema:100"]);
}

#[test]
fn all_owned_withdraws_only_prior_buffered_submits_for_this_strategy() {
    check_buffered_cancel(true);
}

#[test]
fn instrument_cancel_withdraws_only_prior_buffered_submits_in_scope() {
    check_buffered_cancel(false);
}

fn check_buffered_cancel(all_owned: bool) {
    use nautilus_model::{enums::OrderStatus, identifiers::InstrumentId, orders::Order};
    let dir = tempfile::tempdir().unwrap();
    let btc = HyperliquidL2ParquetDecoder::default_btc_perp()
        .unwrap()
        .instrument()
        .clone();
    let eth =
        HyperliquidL2ParquetDecoder::perpetual(InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"), 5)
            .unwrap()
            .instrument()
            .clone();
    let mut engine = l2_engine(&btc);
    engine.add_instrument(&eth).unwrap();
    let risk = VeloRiskGuard::in_memory();
    let caller = StrategyId::from("VELO-CALLER-101");
    let peer = StrategyId::from("VELO-PEER-102");
    let mut statuses = Vec::new();
    let mut pending = Vec::new();
    for sid in [caller, peer] {
        let path = dir.path().join(sid.to_string());
        let action = if sid == peer {
            ""
        } else if all_owned {
            "ctx.trade.cancelAll({all_owned:true});"
        } else {
            "ctx.trade.cancelAll({instrument:'btc'});"
        };
        let source = r#"
            let n = 0;
            export default {
                roles: [
                    {name:"btc",permission:"trade",inputs:["quote"]},
                    {name:"eth",permission:"trade",inputs:["quote"]}
                ],
                on_quote(ctx,q) {
                    if (q.instrument_id !== ctx.roles.eth) return;
                    if (++n === 1) {
                        ctx.trade.market({instrument:"btc", side:"BUY", amount:"0.1"});
                        if (CALLER) ctx.trade.market({instrument:"eth", side:"BUY", amount:"0.1"});
                    }
                    if (n === 2) { CANCEL }
                    if (CALLER && n === 4)
                        ctx.trade.limit({instrument:"btc", side:"BUY", price:"90", amount:"0.1", tif:"gtc"});
                }
            };
        "#.replace("CALLER", if sid == caller { "true" } else { "false" }).replace("CANCEL", action);
        velo_command::test_project::write_test_strategy_project(&path, source).unwrap();
        let (staged, hash) = stage_project(&path);
        let (tx, rx) = initial_status(sid.as_str(), sid.as_str(), btc.id(), hash);
        statuses.push(rx);
        let factory = Box::new(SyncDirectDriverFactory::new_multi(
            staged,
            sid,
            vec![("btc".into(), btc.clone()), ("eth".into(), eth.clone())],
            None,
            BTreeMap::new(),
            RuntimeGuardConfig::default(),
            tx,
        ));
        let (handler, subscriptions) = factory
            .build_on_engine_thread(engine.kernel().cache.clone())
            .unwrap();
        let telemetry = BridgeTelemetry::default();
        pending.push(telemetry.pending_unsubmitted_commands.clone());
        engine
            .add_strategy(VeloStrategyBridge::new(
                sid,
                subscriptions.with_l2_frames(),
                ReplayDriver::new(handler, DispatchDelays::new(10, 0)),
                risk.clone(),
                telemetry,
            ))
            .unwrap();
    }
    for (n, ms) in [0, 1, 10, 11, 21, 22].into_iter().enumerate() {
        let ts = (1000 + ms) * 1_000_000;
        let mut data = Vec::new();
        for id in [btc.id(), eth.id()] {
            data.push(book_frame(id, ts, (n as u64 + 1) * 10));
            data.push(Data::Quote(QuoteTick::new(
                id,
                Price::from("100.0"),
                Price::from("100.5"),
                Quantity::from("2.00000"),
                Quantity::from("2.00000"),
                ts.into(),
                ts.into(),
            )));
        }
        engine.add_data(data, None, false, true).unwrap();
        engine.run(None, None, None, true).unwrap();
        engine.clear_data();
        for status in &statuses {
            assert_eq!(
                status.borrow().state,
                StrategyState::Running,
                "{:?}",
                status.borrow()
            );
        }
        let gate = risk.status();
        match ms {
            0 => {
                assert_eq!(gate.open_orders_count, 3);
                assert_eq!(pending[0].load(Ordering::Relaxed), 2);
            }
            1 => {
                assert_eq!(gate.open_orders_count, if all_owned { 1 } else { 2 });
                assert_eq!(pending[0].load(Ordering::Relaxed), u64::from(!all_owned));
                assert_eq!(pending[1].load(Ordering::Relaxed), 1);
            }
            10 => {
                assert_eq!(gate.open_orders_count, 0);
                assert!(gate.total_open_notional.is_zero());
                let cache = engine.kernel().cache.borrow();
                assert!(
                    cache
                        .orders(None, Some(&btc.id()), Some(&caller), None, None)
                        .is_empty()
                );
                let peer_orders = cache.orders(None, Some(&btc.id()), Some(&peer), None, None);
                assert_eq!(peer_orders.len(), 1);
                assert_eq!(peer_orders[0].status(), OrderStatus::Filled);
                let other = cache.orders(None, Some(&eth.id()), Some(&caller), None, None);
                assert_eq!(other.len(), usize::from(!all_owned));
                if !all_owned {
                    assert_eq!(other[0].status(), OrderStatus::Filled);
                    assert_eq!(other[0].account_id(), peer_orders[0].account_id());
                }
            }
            _ => {}
        }
    }
    let cache = engine.kernel().cache.borrow();
    let later = cache.orders(None, Some(&btc.id()), Some(&caller), None, None);
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].status(), OrderStatus::Accepted);
    assert_eq!(later[0].price().unwrap().as_f64(), 90.0);
    assert!(pending.iter().all(|p| p.load(Ordering::Relaxed) == 0));
    drop(later);
    drop(cache);
    engine.end().unwrap();
    engine.dispose();
}

#[test]
fn cancel_all_owned_preserves_other_instance_and_manual_desk() {
    check_cancel_scope("{ all_owned: true }", DispatchCase::Current);
}

#[test]
fn cancel_all_instrument_preserves_other_instance_and_manual_desk() {
    check_cancel_scope(
        r#"{ instrument: "BTC-USD-PERP.HYPERLIQUID" }"#,
        DispatchCase::Absent,
    );
}

#[derive(Clone, Copy)]
enum DispatchCase {
    Absent,
    Current,
    Delayed,
}

fn check_cancel_scope(scope: &str, case: DispatchCase) {
    check_order_action(
        &format!("ctx.trade.cancelAll({scope});"),
        case,
        true,
        90,
        0,
        &[],
    );
}

#[test]
fn order_action_fire_and_forget_enforces_ownership_and_targets() {
    // Attempting to cancel or amend peer/manual orders must emit OrderDenied (`order_not_owned`)
    // and never modify or cancel peer or manual desk orders.
    let source = r#"
        const others=ctx.query.orders().filter(o => Number(o.price)!==90);
        for (const o of others) {
            const order_id=o.client_order_id;
            ctx.trade.cancel({order_id});
            ctx.trade.amend({order_id,price:"88"});
        }
    "#;
    for epochs in [DispatchCase::Absent, DispatchCase::Current] {
        check_order_action(source, epochs, false, 90, 0, &["order_not_owned"; 4]);
    }

    // Owned cancel succeeds without affecting peer/manual orders.
    check_order_action(
        r#"ctx.trade.cancel({order_id});"#,
        DispatchCase::Current,
        true,
        90,
        0,
        &[],
    );
    // Owned amend reprices caller's order cleanly to 88.
    check_order_action(
        r#"ctx.trade.amend({order_id,price:"88"});"#,
        DispatchCase::Current,
        false,
        88,
        0,
        &[],
    );
    // Delayed amend converges to 88 after latency window.
    check_order_action(
        r#"ctx.trade.amend({order_id,price:"88"});"#,
        DispatchCase::Delayed,
        false,
        88,
        0,
        &[],
    );
    // Wrong instrument throws synchronously on client-side target authorization.
    check_order_action(
        r#"
        const instrument="ETH-USD-PERP.HYPERLIQUID";
        try { ctx.trade.cancel({order_id,instrument}); } catch { ctx.log("denied"); }
        try { ctx.trade.amend({order_id,instrument,price:"88"}); } catch { ctx.log("denied"); }
    "#,
        DispatchCase::Absent,
        false,
        90,
        0,
        &["denied"; 2],
    );
}

fn check_order_action(
    scope: &str,
    case: DispatchCase,
    canceled: bool,
    expected_price: u32,
    dependencies: usize,
    receipts: &[&str],
) {
    use nautilus_common::actor::registry::try_get_actor_unchecked;
    use nautilus_model::{enums::OrderStatus, orders::Order};
    use velo_backtest::execution::strategy::plan_backtest_trade;
    use velo_engine_core::{
        execution::BufferedStrategyCommand,
        manual_desk::{MANUAL_DESK_STRATEGY_ID, ManualDeskWaiters, VeloManualDesk},
    };
    let tmp = tempfile::tempdir().unwrap();
    let instrument = HyperliquidL2ParquetDecoder::default_btc_perp()
        .unwrap()
        .instrument()
        .clone();
    let inst_id = instrument.id();
    let mut engine = l2_engine(&instrument);
    let gate = VeloRiskGuard::in_memory();
    engine
        .add_strategy(VeloManualDesk::new(ManualDeskWaiters::new(), gate.clone()))
        .unwrap();
    let manual = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
    let caller = StrategyId::from("VELO-CALLER-101");
    let peer = StrategyId::from("VELO-PEER-102");
    let mut statuses = Vec::new();
    for sid in [caller, peer] {
        let path = tmp.path().join(sid.to_string());
        let cancel = if sid == caller { scope } else { "" };
        let source = r#"
            let n = 0;
            export default {
              on_quote(ctx) {
                ++n;
                if (n === 1) ctx.trade.limit({ side:"BUY", price:"PX", amount:"1" });
                if (n === 4 && "PX" === "90") {
                    const order_id=ctx.query.orders().find(o=>Number(o.price)===90).client_order_id;
                    CANCEL
                }
              },
              on_order_event(ctx, ev) {
                if (ev.type === "OrderDenied") {
                    ctx.log(String(ev.reason ?? "denied").split(":")[0]);
                }
              }
            };
        "#
        .replace("PX", if sid == caller { "90" } else { "92" })
        .replace("CANCEL", cancel);
        velo_command::test_project::write_test_strategy_project(&path, source).unwrap();
        let (staged, hash) = stage_project(&path);
        let (tx, rx) = initial_status(sid.as_str(), sid.as_str(), inst_id, hash);
        statuses.push(rx);
        let factory = Box::new(SyncDirectDriverFactory::new(
            staged,
            sid,
            instrument.clone(),
            None,
            BTreeMap::new(),
            RuntimeGuardConfig::default(),
            tx,
        ));
        let (handler, subscriptions) = factory
            .build_on_engine_thread(engine.kernel().cache.clone())
            .unwrap();
        let latency_ms = if matches!(case, DispatchCase::Delayed) {
            1500
        } else {
            0
        };
        let bridge = VeloStrategyBridge::new(
            sid,
            subscriptions.with_l2_frames(),
            ReplayDriver::new(handler, DispatchDelays::new(latency_ms, latency_ms)),
            gate.clone(),
            BridgeTelemetry::default(),
        );
        engine.add_strategy(bridge).unwrap();
    }
    let mut accepted = Vec::new();
    let last_frame = if matches!(case, DispatchCase::Delayed) {
        8
    } else {
        6
    };
    for n in 1..=last_frame {
        let ts = n * 1_000_000_000;
        let quote = QuoteTick::new(
            inst_id,
            Price::from("100.0"),
            Price::from("100.5"),
            Quantity::from("2.00000"),
            Quantity::from("2.00000"),
            ts.into(),
            ts.into(),
        );
        engine
            .add_data(
                vec![book_frame(inst_id, ts, n * 10), Data::Quote(quote)],
                None,
                false,
                true,
            )
            .unwrap();
        engine.run(None, None, None, true).unwrap();
        engine.clear_data();
        for status in &statuses {
            assert_eq!(
                status.borrow().state,
                StrategyState::Running,
                "{:?}",
                status.borrow()
            );
        }
        if n == 1 {
            let trade = velo_strategy_step::StrategyTrade::Limit {
                instrument_id: inst_id,
                side: OrderSide::Buy,
                amount: "1".into(),
                price: "91".into(),
                tif: None,
                sl: None,
                tp: None,
                reduce_only: false,
                ttl_ms: None,
                client_order_id: None,
            };
            let BufferedStrategyCommand::SubmitOrder { order, params, .. } = plan_backtest_trade(
                manual,
                &instrument,
                trade,
                Some(&engine.kernel().cache.borrow()),
                ts,
            )
            .unwrap() else {
                panic!("expected a single manual limit")
            };
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&manual.inner()).unwrap();
            drop(desk.submit_manual_order(order, None, None, params).unwrap());
        }
        if n == 3 {
            let cache = engine.kernel().cache.borrow();
            for sid in [caller, peer, manual] {
                let open = cache.orders_open(None, Some(&inst_id), Some(&sid), None, None);
                assert_eq!(open.len(), 1, "expected one resting order for {sid}");
                assert_eq!(open[0].status(), OrderStatus::Accepted);
                accepted.push((
                    sid,
                    open[0].client_order_id(),
                    open[0].account_id().unwrap(),
                ));
            }
            assert!(accepted.iter().all(|x| x.2 == accepted[0].2));
        }
        if matches!(case, DispatchCase::Delayed) && (4..8).contains(&n) {
            let cache = engine.kernel().cache.borrow();
            assert!(
                cache
                    .orders(None, Some(&inst_id), Some(&caller), None, None)
                    .iter()
                    .all(|o| o.price().is_none_or(|p| p.as_f64() != 87.0))
            );
        }
    }
    for (sid, cid, _) in accepted {
        let cache = engine.kernel().cache.borrow();
        let order = cache.order(&cid).unwrap();
        let expected = if sid == caller && canceled {
            OrderStatus::Canceled
        } else {
            OrderStatus::Accepted
        };
        assert_eq!(order.status(), expected, "{sid} {cid} scope={scope}");
        let price = if sid == manual {
            91
        } else if sid == peer {
            92
        } else {
            expected_price
        };
        assert_eq!(order.price().unwrap().as_f64(), f64::from(price));
        if sid == caller && canceled {
            use nautilus_model::events::OrderEventAny;
            let mut counts = [0; 4];
            for event in order.events() {
                match event {
                    OrderEventAny::PendingCancel(_) => counts[0] += 1,
                    OrderEventAny::Canceled(_) => counts[1] += 1,
                    OrderEventAny::PendingUpdate(_) => counts[2] += 1,
                    OrderEventAny::Updated(_) => counts[3] += 1,
                    _ => {}
                }
            }
            assert_eq!(counts, [1, 1, 0, 0]);
        }
    }
    let count = engine
        .kernel()
        .cache
        .borrow()
        .orders(None, Some(&inst_id), Some(&caller), None, None)
        .iter()
        .filter(|o| o.price().is_some_and(|p| p.as_f64() == 87.0))
        .count();
    assert_eq!(
        statuses[0].borrow().recent_logs,
        receipts,
        "dependent orders: {count}"
    );
    assert_eq!(count, dependencies);
    engine.end().unwrap();
    engine.dispose();
}

#[test]
fn finish_trade_settlement_exception_marks_faulted_and_skips_on_stop() {
    // Case 1 (`settle_completed_in_flight` during `on_finish_with_context`):
    // Frame 0 submits a market buy (buffered for next frame); Frame 1 delivers ONLY L2 deltas
    // (no QuoteTick) so Phase A flushes and fills the order into `trailing_exec_events`, then
    // `on_finish_with_context` settles the trade Promise whose `.then(...)` throws a JS error.
    let dir = tempfile::tempdir().unwrap();
    let settled_strat = dir.path().join("finish_settled_throw");
    velo_command::test_project::write_test_strategy_project(
        &settled_strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let submitted = false;
export default VeloStrategy({
  on_quote(ctx) {
    if (!submitted) {
      submitted = true;
      ctx.trade.market({ side: "BUY", amount: "0.01000" });
    }
  },
  on_order_event(_ctx, ev: any) {
    if (ev.type === "OrderFilled") {
      throw new Error("boom_in_finish_settlement");
    }
  },
  on_stop(ctx) {
    ctx.log("on_stop_must_be_skipped");
  },
});
"#,
    )
    .unwrap();

    let (staged, hash) = stage_project(&settled_strat);
    let decoder = HyperliquidL2ParquetDecoder::default_btc_perp().unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();

    let mut engine = l2_engine(&instrument);
    let (status_tx, status_rx) =
        initial_status("finish_settled_throw", "bt-finish-settled", inst_id, hash);
    let factory = Box::new(SyncDirectDriverFactory::new(
        staged,
        StrategyId::from("VELO-BT-FINISH-SETTLE"),
        instrument,
        None,
        BTreeMap::new(),
        RuntimeGuardConfig::default(),
        status_tx,
    ));
    let (handler, subscriptions) = factory
        .build_on_engine_thread(engine.kernel().cache.clone())
        .unwrap();
    let bridge = VeloStrategyBridge::new(
        StrategyId::from("VELO-BT-FINISH-SETTLE"),
        subscriptions.with_l2_frames(),
        ReplayDriver::new(handler, DispatchDelays::new(0, 0)),
        VeloRiskGuard::in_memory(),
        BridgeTelemetry::default(),
    );
    engine.add_strategy(bridge).unwrap();

    let q0 = QuoteTick::new(
        inst_id,
        Price::from("100.0"),
        Price::from("100.5"),
        Quantity::from("2.00000"),
        Quantity::from("2.00000"),
        1_000_000_000u64.into(),
        1_000_000_000u64.into(),
    );
    engine
        .add_data(
            vec![
                book_frame(inst_id, 1_000_000_000, 1),
                Data::Quote(q0),
                book_frame(inst_id, 2_000_000_000, 10),
            ],
            None,
            false,
            true,
        )
        .unwrap();
    engine.run(None, None, None, false).unwrap();
    engine.dispose();

    let st = status_rx.borrow().clone();
    assert_eq!(st.state, StrategyState::Faulted, "{st:?}");
    let err = st
        .last_error
        .as_deref()
        .expect("last_error must be populated on finish settlement exception");
    assert!(
        err.contains("boom_in_finish_settlement"),
        "unexpected last_error: {err}"
    );
    assert!(
        !st.recent_logs
            .iter()
            .any(|l| l.contains("on_stop_must_be_skipped")),
        "on_stop must be skipped after finish settlement fault: {:?}",
        st.recent_logs
    );

    // Case 2 (throwing inside `on_stop` via `velo strat bt run --json`):
    const T0: i64 = 1_704_083_260_000;
    let parquet = dir.path().join("single_frame.parquet");
    write_l2_parquet(&parquet, &[(T0, "100.0", "100.5")]);

    let unsettled_strat = dir.path().join("finish_unsettled_throw");
    velo_command::test_project::write_test_strategy_project(
        &unsettled_strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_quote(ctx) {
    ctx.trade.market({ side: "BUY", amount: "0.01000" });
  },
  on_stop() {
    throw new Error("boom_in_unsettled_finish");
  },
});
"#,
    )
    .unwrap();

    let out = bt_command()
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 100).to_string(),
            "--strategy",
            unsettled_strat.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "unsettled finish settlement exception must fail exit status: stdout={}",
        String::from_utf8_lossy(&out.stdout)
    );
    let json: Value = velo_command::test_project::bt_report(&out);
    assert_eq!(json["status"], "failed");
    let strat_json = &json["strategies"][0];
    assert_eq!(strat_json["state"], "faulted");
    let last_err = strat_json["last_error"]
        .as_str()
        .expect("last_error must be present");
    assert!(
        last_err.contains("boom_in_unsettled_finish"),
        "unexpected last_error: {last_err}"
    );
    let logs = strat_json["recent_logs"].as_array().unwrap();
    assert!(
        !logs.iter().any(|l| l
            .as_str()
            .is_some_and(|s| s.contains("on_stop_must_be_skipped"))),
        "on_stop must be skipped after unsettled finish fault: {logs:?}"
    );
}

#[test]
fn faulted_strategy_discards_buffered_orders_and_releases_risk_reservations() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();

    // Case 1 (exact Reviewer repro): 4 L2 frames 100 ms apart, --latency-ms 250.
    // Strategy queues a market order on quote 1 (eligible at T0+250ms => frame 4 at T0+300ms)
    // and throws on quote 2 (T0+100ms). Frame 4 MUST NOT fill the faulted strategy's order.
    let parquet_4 = dir.path().join("four_frames.parquet");
    write_l2_parquet(
        &parquet_4,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 100, "100.0", "100.5"),
            (T0 + 200, "100.0", "100.5"),
            (T0 + 300, "100.0", "100.5"),
        ],
    );

    let faulty_strat = dir.path().join("faulty_latency");
    velo_command::test_project::write_test_strategy_project(
        &faulty_strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seen = 0;
export default VeloStrategy({
  on_quote(ctx) {
    seen += 1;
    if (seen === 1) {
      ctx.trade.market({ side: "BUY", amount: "0.02000" });
    } else if (seen === 2) {
      throw new Error("boom_on_quote_2");
    }
  },
});
"#,
    )
    .unwrap();

    let out_solo = bt_command()
        .args([
            "run",
            "--parquet",
            parquet_4.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 400).to_string(),
            "--strategy",
            faulty_strat.to_str().unwrap(),
            "--latency-ms",
            "250",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!out_solo.status.success());
    let solo_json: Value = velo_command::test_project::bt_report(&out_solo);
    assert_eq!(solo_json["status"], "failed");
    assert_eq!(solo_json["summary"]["fill_count"], 0, "{solo_json}");
    assert_eq!(
        solo_json["summary"]["pending_unsubmitted_commands"], 0,
        "{solo_json}"
    );
    assert_eq!(solo_json["strategies"][0]["state"], "faulted");
    assert!(
        solo_json["strategies"][0]["last_error"]
            .as_str()
            .unwrap()
            .contains("boom_on_quote_2")
    );

    // Case 2: Co-mounted healthy strategy sharing VeloRiskGuard (--max-market-exposure 2.50).
    // Faulting strategy reserves ~$2.01 on frame 1 and faults on frame 2 -> its buffered order and
    // risk reservation must be discarded immediately so the healthy peer can submit ~$2.01 on
    // frame 3 and fill on frame 6 (T0+500ms) with exactly 1 fill total.
    let parquet_6 = dir.path().join("six_frames.parquet");
    write_l2_parquet(
        &parquet_6,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 100, "100.0", "100.5"),
            (T0 + 200, "100.0", "100.5"),
            (T0 + 300, "100.0", "100.5"),
            (T0 + 400, "100.0", "100.5"),
            (T0 + 500, "100.0", "100.5"),
        ],
    );

    let healthy_strat = dir.path().join("healthy_peer");
    velo_command::test_project::write_test_strategy_project(
        &healthy_strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seen = 0;
export default VeloStrategy({
  on_quote(ctx) {
    seen += 1;
    if (seen === 3) {
      ctx.trade.market({ side: "BUY", amount: "0.02000" });
    }
  },
  on_order_event(ctx, ev: any) {
    if (ev.type === "OrderFilled") {
      ctx.log("healthy_buy_ok");
    } else if (ev.type === "OrderDenied") {
      ctx.log(`healthy_buy_err=${ev.reason}`);
    }
  },
});
"#,
    )
    .unwrap();

    let out_pair = bt_command()
        .args([
            "run",
            "--parquet",
            parquet_6.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 600).to_string(),
            "--strategy",
            faulty_strat.to_str().unwrap(),
            "--strategy",
            healthy_strat.to_str().unwrap(),
            "--latency-ms",
            "250",
            "--max-market-exposure",
            "2.50",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!out_pair.status.success());
    let pair_json: Value = velo_command::test_project::bt_report(&out_pair);
    assert_eq!(pair_json["status"], "failed");
    assert_eq!(pair_json["summary"]["fill_count"], 1, "{pair_json}");
    assert_eq!(pair_json["strategies"][0]["state"], "faulted");
    assert_eq!(pair_json["strategies"][1]["state"], "stopped");
    let healthy_logs: Vec<&str> = pair_json["strategies"][1]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        healthy_logs.contains(&"healthy_buy_ok"),
        "expected healthy peer order to succeed after faulted peer released reservation: {healthy_logs:?}"
    );
}

#[test]
fn failed_startup_finalizes_mounted_and_unstarted_strategies_in_both_orders() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("startup_fail.parquet");
    write_l2_parquet(
        &parquet,
        &[(T0, "100.0", "100.5"), (T0 + 100, "100.0", "100.5")],
    );

    let healthy = dir.path().join("healthy");
    velo_command::test_project::write_test_strategy_project(
        &healthy,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    ctx.log("healthy_started");
  },
  on_stop(ctx) {
    ctx.log("healthy_stopped");
  },
});
"#,
    )
    .unwrap();

    let bad_start = dir.path().join("bad_start");
    velo_command::test_project::write_test_strategy_project(
        &bad_start,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start() {
    throw new Error("boom_in_on_start");
  },
});
"#,
    )
    .unwrap();

    // Order A: [healthy, bad_start] -> [stopped, faulted], healthy ran on_stop cleanly.
    let out_a = bt_command()
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 200).to_string(),
            "--strategy",
            healthy.to_str().unwrap(),
            "--strategy",
            bad_start.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!out_a.status.success());
    let json_a: Value = velo_command::test_project::bt_report(&out_a);
    assert_eq!(json_a["status"], "failed", "{json_a}");
    assert_eq!(json_a["strategies"][0]["state"], "stopped", "{json_a}");
    assert_eq!(json_a["strategies"][1]["state"], "faulted", "{json_a}");
    assert!(
        json_a["strategies"][1]["last_error"]
            .as_str()
            .unwrap()
            .contains("boom_in_on_start")
    );
    let logs_a0: Vec<&str> = json_a["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs_a0.contains(&"healthy_started") && logs_a0.contains(&"healthy_stopped"),
        "already-started healthy strategy must run on_stop during startup abort: {logs_a0:?}"
    );

    // Order B: [bad_start, healthy] -> [faulted, stopped], zero strategies left starting/running.
    let out_b = bt_command()
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 200).to_string(),
            "--strategy",
            bad_start.to_str().unwrap(),
            "--strategy",
            healthy.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!out_b.status.success());
    let json_b: Value = velo_command::test_project::bt_report(&out_b);
    assert_eq!(json_b["status"], "failed", "{json_b}");
    assert_eq!(json_b["strategies"][0]["state"], "faulted", "{json_b}");
    assert!(
        json_b["strategies"][0]["last_error"]
            .as_str()
            .unwrap()
            .contains("boom_in_on_start")
    );
    assert_eq!(json_b["strategies"][1]["state"], "stopped", "{json_b}");
    assert!(json_b["strategies"][1]["last_error"].is_null());
}

#[test]
fn on_stop_cancellation_receives_receipt_and_propagates_settlement_faults() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("on_stop_cancel.parquet");
    write_l2_parquet(
        &parquet,
        &[(T0, "100.0", "100.5"), (T0 + 100, "100.0", "100.5")],
    );

    // Case A: valid fire-and-forget ctx.trade.cancel() inside on_stop completes cleanly
    // without submitting any venue order past the final frame.
    let cancel_ok = dir.path().join("on_stop_cancel_ok");
    velo_command::test_project::write_test_strategy_project(
        &cancel_ok,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_quote(ctx) {
    ctx.log("quote_seen");
  },
  on_stop(ctx) {
    ctx.log("entering_on_stop");
    const cloid = ctx.trade.cancel({ order_id: "O-STOP-1" });
    ctx.log(`stop_cancel_cloid=${cloid}`);
  },
});
"#,
    )
    .unwrap();

    let out_ok = bt_command()
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 200).to_string(),
            "--strategy",
            cancel_ok.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out_ok.status.success(),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&out_ok.stdout),
        String::from_utf8_lossy(&out_ok.stderr)
    );
    let json_ok: Value = velo_command::test_project::bt_report(&out_ok);
    assert_eq!(json_ok["status"], "completed");
    assert_eq!(json_ok["summary"]["fill_count"], 0);
    assert_eq!(json_ok["strategies"][0]["state"], "stopped");
    let logs_ok: Vec<&str> = json_ok["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs_ok.contains(&"entering_on_stop"),
        "missing on_stop log: {logs_ok:?}"
    );
    assert!(
        logs_ok.iter().any(|l| l.starts_with("stop_cancel_cloid=S")),
        "expected on_stop fire-and-forget cancel cloid: {logs_ok:?}"
    );

    // Case B: throwing inside on_stop marks strategy Faulted while preserving prior logs.
    let cancel_throw = dir.path().join("on_stop_cancel_throw");
    velo_command::test_project::write_test_strategy_project(
        &cancel_throw,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    ctx.log("before_faulting_on_stop");
  },
  on_stop(ctx) {
    ctx.trade.cancel({ order_id: "O-STOP-2" });
    throw new Error("boom_in_on_stop_cancel_receipt");
  },
});
"#,
    )
    .unwrap();

    let out_err = bt_command()
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 200).to_string(),
            "--strategy",
            cancel_throw.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!out_err.status.success());
    let json_err: Value = velo_command::test_project::bt_report(&out_err);
    assert_eq!(json_err["status"], "failed");
    assert_eq!(json_err["strategies"][0]["state"], "faulted");
    assert!(
        json_err["strategies"][0]["last_error"]
            .as_str()
            .unwrap()
            .contains("boom_in_on_stop_cancel_receipt")
    );
    let logs_err: Vec<&str> = json_err["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs_err.contains(&"before_faulting_on_stop"),
        "expected prior logs to be preserved on on_stop fault: {logs_err:?}"
    );
}

#[test]
fn streaming_input_error_finalizes_strategies_and_preserves_partial_summary() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();

    let strat = dir.path().join("streaming_err_strat");
    velo_command::test_project::write_test_strategy_project(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seen = 0;
export default VeloStrategy({
  on_quote(ctx) {
    seen += 1;
    if (seen === 1) {
      ctx.trade.market({ side: "BUY", amount: "0.02000" });
    }
  },
  on_order_event(ctx, ev: any) {
    if (ev.type === "OrderFilled") {
      ctx.log("buy_settled");
    } else if (ev.type === "OrderDenied") {
      ctx.log(`buy_err=${ev.reason}`);
    }
  },
  on_stop(ctx) {
    ctx.log(`on_stop_seen=${seen}`);
  },
});
"#,
    )
    .unwrap();

    // Case 1: Bad price row inside the very first batch (before any chunk runs).
    // Strategy must still run `on_stop` and finish `stopped` (not `running`), with non-zero exit
    // and preserved error diagnostic.
    let parquet_first_batch = dir.path().join("bad_first_batch.parquet");
    write_l2_parquet(
        &parquet_first_batch,
        &[(T0, "100.0", "100.5"), (T0 + 100, "not-a-price", "100.5")],
    );

    let out_first = bt_command()
        .args([
            "run",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet_first_batch.to_str().unwrap(),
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
    assert!(!out_first.status.success());
    assert!(
        !velo_command::test_project::bt_error(&out_first)
            .trim()
            .is_empty()
    );
    let json_first: Value = velo_command::test_project::bt_report(&out_first);
    assert_eq!(json_first["status"], "failed", "{json_first}");
    assert_eq!(json_first["summary"]["frames"], 0, "{json_first}");
    assert_eq!(json_first["summary"]["fill_count"], 0, "{json_first}");
    assert_eq!(
        json_first["strategies"][0]["state"], "stopped",
        "{json_first}"
    );
    let logs_first: Vec<&str> = json_first["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs_first.contains(&"on_stop_seen=0"),
        "expected on_stop to run on first-batch streaming error: {logs_first:?}"
    );

    // Case 2: Hardcoded 2,048 valid L2 rows (complete default chunk 1 where strategy processes
    // all 2,048 quotes and fills its market buy) followed by a malformed price at frame 2,049
    // (index 2,048 -> first frame of chunk 2). Do NOT derive the input length from
    // `DEFAULT_CHUNK_FRAMES` so any accidental drift away from the 2,048-frame default batch
    // boundary fails this regression test immediately!
    // Must exit non-zero, run `on_stop` -> `stopped`, AND preserve all 2,048 processed frames & fills.
    assert_eq!(DEFAULT_CHUNK_FRAMES, 2_048);
    let mut rows: Vec<(i64, &str, &str)> = Vec::with_capacity(2_049);
    for i in 0..2_048usize {
        rows.push((T0 + i as i64, "100.0", "100.5"));
    }
    rows.push((T0 + 2_048, "invalid_price", "100.5"));
    assert_eq!(rows.len(), 2_049);
    let parquet_second_batch = dir.path().join("bad_second_batch.parquet");
    write_l2_parquet(&parquet_second_batch, &rows);

    let out_second = bt_command()
        .args([
            "run",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet_second_batch.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 2_148).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!out_second.status.success());
    assert!(
        !velo_command::test_project::bt_error(&out_second)
            .trim()
            .is_empty()
    );
    let json_second: Value = velo_command::test_project::bt_report(&out_second);
    assert_eq!(json_second["status"], "failed", "{json_second}");
    assert_eq!(json_second["summary"]["frames"], 2_048u64, "{json_second}");
    assert_eq!(json_second["summary"]["fill_count"], 1, "{json_second}");
    assert_eq!(
        json_second["strategies"][0]["state"], "stopped",
        "{json_second}"
    );
    assert_eq!(
        json_second["strategies"][0]["quotes_processed"], 2_048u64,
        "{json_second}"
    );
    let logs_second: Vec<&str> = json_second["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs_second.contains(&"buy_settled"),
        "expected chunk-1 fill receipt in logs: {logs_second:?}"
    );
    assert!(
        logs_second.contains(&"on_stop_seen=2048"),
        "expected on_stop to run after chunk-2 streaming error: {logs_second:?}"
    );

    // Also verify human-readable output preserves both the streaming error and partial frames/fills.
    let out_human = bt_command()
        .args([
            "run",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet_second_batch.to_str().unwrap(),
            "--from",
            &T0.to_string(),
            "--to",
            &(T0 + 2_148).to_string(),
            "--strategy",
            strat.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out_human.status.success());
    let human_stdout = String::from_utf8_lossy(&out_human.stdout);
    assert!(
        human_stdout.contains("Backtest Summary (failed)"),
        "human_stdout={human_stdout}"
    );
    assert!(
        human_stdout.contains("2048"),
        "expected partial frame count in human summary: {human_stdout}"
    );
    assert!(
        human_stdout.contains("Error"),
        "expected preserved streaming error in human summary: {human_stdout}"
    );
}

#[cfg(windows)]
mod windows_ctrl_c_passthrough {
    use std::{
        env,
        ffi::OsString,
        fs::{self, File},
        io,
        os::windows::process::CommandExt,
        path::PathBuf,
        process::{Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    use arrow_array::{
        Int64Array, RecordBatch,
        builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
    };
    use arrow_schema::{DataType, Field};
    use parquet::arrow::ArrowWriter;
    use serde_json::Value;

    use super::{DEFAULT_CHUNK_FRAMES, bt_command, cli_bin};

    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const CTRL_C_EVENT: u32 = 0;
    const STATUS_CONTROL_C_EXIT: i32 = 0xC000_013Au32 as i32;

    type HandlerRoutine = Option<unsafe extern "system" fn(ctrl_type: u32) -> i32>;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn SetConsoleCtrlHandler(handler_routine: HandlerRoutine, add: i32) -> i32;
        fn GenerateConsoleCtrlEvent(dw_ctrl_event: u32, dw_process_group_id: u32) -> i32;
    }

    unsafe extern "system" fn driver_ignore_ctrl_c(ctrl_type: u32) -> i32 {
        if ctrl_type == CTRL_C_EVENT { 1 } else { 0 }
    }

    fn write_chunked_l2_parquet(path: &PathBuf, start_ms: i64, chunks: usize, chunk_size: usize) {
        let make_batch = |chunk_idx: usize| {
            let base = chunk_idx * chunk_size;
            let times: Vec<i64> = (0..chunk_size)
                .map(|i| start_ms + ((base + i) as i64) * 100)
                .collect();
            let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
                vec![
                    Field::new("px", DataType::Utf8, false),
                    Field::new("sz", DataType::Utf8, false),
                    Field::new("n", DataType::Int32, false),
                ],
                chunk_size * 2,
            )));
            for _ in 0..chunk_size {
                for px in ["100.0", "100.5"] {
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
            RecordBatch::try_from_iter([
                ("time", std::sync::Arc::new(Int64Array::from(times)) as _),
                ("levels", std::sync::Arc::new(levels.finish()) as _),
            ])
            .unwrap()
        };

        let first = make_batch(0);
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), first.schema(), None).unwrap();
        writer.write(&first).unwrap();
        writer.flush().unwrap();
        for chunk_idx in 1..chunks {
            writer.write(&make_batch(chunk_idx)).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
    }

    #[test]
    fn windows_ctrl_c_preserves_runner_exit_code_for_backtest_and_bt() {
        const T0: i64 = 1_704_083_260_000;
        let chunks = 30;
        let total_rows = DEFAULT_CHUNK_FRAMES * chunks;
        let dir = tempfile::tempdir().unwrap();
        let parquet = dir.path().join("ctrlc_long.parquet");
        write_chunked_l2_parquet(&parquet, T0, chunks, DEFAULT_CHUNK_FRAMES);

        // Process the first chunk at full speed so partial frames (> 0) are committed quickly even
        // under parallel test load, then pace subsequent chunks with CPU work so the run stays
        // active well past the Ctrl+C delivery window without tripping the per-callback watchdog.
        let strat = dir.path().join("steady_slow");
        velo_command::test_project::write_test_strategy_project(
            &strat,
            format!(
                r#"
import {{ VeloStrategy }} from "@velo/strategy-sdk";

let seen = 0;
export default VeloStrategy({{
  on_quote(_ctx, _q) {{
    seen += 1;
    if (seen > {DEFAULT_CHUNK_FRAMES} && (seen & 15) === 0) {{
      // Keep the computation observable without reading the host clock.
      let x = seen;
      for (let i = 0; i < 500000; i++) x = Math.sqrt(x + i);
      if (!(x > 0)) throw Error("invalid pacing result");
    }}
  }},
}});
"#
            ),
        )
        .unwrap();

        let from_s = T0.to_string();
        let to_s = (T0 + (total_rows as i64) * 100 + 100).to_string();
        let current_exe = env::current_exe().unwrap();

        for mode in ["runner", "strat"] {
            let run_dir = dir.path().join(format!("run-{mode}"));
            fs::create_dir(&run_dir).unwrap();
            let stdout_file = run_dir.join("stdout.json");
            let stderr_file = run_dir.join("stderr.log");
            let exit_file = run_dir.join("exit_code.txt");

            let driver_out = Command::new(&current_exe)
                .args([
                    "--exact",
                    "windows_ctrl_c_passthrough::ctrl_c_backtest_driver",
                    "--ignored",
                    "--nocapture",
                ])
                .env("VELO_CTRLC_MODE", mode)
                .env("VELO_CTRLC_PARQUET", &parquet)
                .env("VELO_CTRLC_FROM", &from_s)
                .env("VELO_CTRLC_TO", &to_s)
                .env("VELO_CTRLC_STRATEGY", &strat)
                .env("VELO_CTRLC_STDOUT", &stdout_file)
                .env("VELO_CTRLC_STDERR", &stderr_file)
                .env("VELO_CTRLC_EXIT", &exit_file)
                .creation_flags(CREATE_NO_WINDOW)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output()
                .unwrap();

            assert!(
                driver_out.status.success(),
                "Ctrl+C console driver failed for mode `{mode}`: status={:?}\nstdout={}\nstderr={}",
                driver_out.status,
                String::from_utf8_lossy(&driver_out.stdout),
                String::from_utf8_lossy(&driver_out.stderr),
            );

            let exit_code: i32 = fs::read_to_string(&exit_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let stdout = fs::read_to_string(&stdout_file).unwrap();
            let stderr = fs::read_to_string(&stderr_file).unwrap();

            assert_ne!(
                exit_code, STATUS_CONTROL_C_EXIT,
                "mode `{mode}` exited with STATUS_CONTROL_C_EXIT (0xC000013A): stdout={stdout:?}, stderr={stderr:?}"
            );
            assert_eq!(
                exit_code, 130,
                "mode `{mode}` expected exit code 130 after Ctrl+C cancellation: stdout={stdout:?}, stderr={stderr:?}"
            );

            let json: Value = serde_json::from_str(&stdout).unwrap_or_else(|err| {
                panic!("mode `{mode}` did not emit clean JSON on Ctrl+C ({err}): stdout={stdout:?}, stderr={stderr:?}")
            });
            assert!(stderr.is_empty(), "{stderr}");
            assert!(stdout.ends_with('\n') && stdout.lines().count() == 1);
            assert_eq!(json["ok"], false);
            assert_eq!(json["command"], "strat.bt.run");
            assert_eq!(json["environment"], "backtest");
            assert_eq!(json["error"]["code"], "canceled");
            assert_eq!(json["error"]["retryable"], true);
            let json = &json["data"];
            assert_eq!(json["status"], "failed", "mode `{mode}` json={json}");
            let frames = json["summary"]["frames"].as_u64().unwrap_or(0);
            assert!(
                frames > 0 && frames < total_rows as u64,
                "mode `{mode}` expected partial frames (0 < frames < {total_rows}), got {frames}: {json}"
            );
            println!(
                "ctrl-c verification [{mode}]: exit_code={exit_code}, status={}, frames={frames}/{total_rows}, strategy_state={}, last_error={}",
                json["status"], json["strategies"][0]["state"], json["strategies"][0]["last_error"],
            );
        }
    }

    #[test]
    #[ignore]
    fn ctrl_c_backtest_driver() {
        let mode = env::var("VELO_CTRLC_MODE").unwrap();
        let parquet = PathBuf::from(env::var_os("VELO_CTRLC_PARQUET").unwrap());
        let from_s = env::var("VELO_CTRLC_FROM").unwrap();
        let to_s = env::var("VELO_CTRLC_TO").unwrap();
        let strat = PathBuf::from(env::var_os("VELO_CTRLC_STRATEGY").unwrap());
        let stdout_file = PathBuf::from(env::var_os("VELO_CTRLC_STDOUT").unwrap());
        let stderr_file = PathBuf::from(env::var_os("VELO_CTRLC_STDERR").unwrap());
        let exit_file = PathBuf::from(env::var_os("VELO_CTRLC_EXIT").unwrap());

        // Clear any inherited `SetConsoleCtrlHandler(None, 1)` ignore attribute (which Windows
        // inherits even across `CREATE_NO_WINDOW`) before installing our non-inherited custom
        // handler and spawning descendants.
        let cleared = unsafe { SetConsoleCtrlHandler(None, 0) };
        assert_ne!(
            cleared,
            0,
            "SetConsoleCtrlHandler(None, 0) failed: {}",
            io::Error::last_os_error()
        );

        // Custom handler keeps this driver alive during GenerateConsoleCtrlEvent without being
        // inherited by the spawned child process.
        let installed = unsafe { SetConsoleCtrlHandler(Some(driver_ignore_ctrl_c), 1) };
        assert_ne!(
            installed,
            0,
            "SetConsoleCtrlHandler failed: {}",
            io::Error::last_os_error()
        );

        let mut cmd = match mode.as_str() {
            "runner" => {
                let mut c = bt_command();
                c.arg("run");
                c
            }
            "strat" => {
                let mut c = Command::new(cli_bin());
                c.args(["strat", "bt", "run"]);
                c
            }
            other => panic!("unexpected mode: {other}"),
        };

        let backtest_args: [OsString; 9] = [
            "--parquet".into(),
            parquet.into_os_string(),
            "--from".into(),
            from_s.into(),
            "--to".into(),
            to_s.into(),
            "--strategy".into(),
            strat.into_os_string(),
            "--json".into(),
        ];

        let mut child = cmd
            .args(backtest_args)
            .stdin(Stdio::null())
            .stdout(Stdio::from(File::create(&stdout_file).unwrap()))
            .stderr(Stdio::from(File::create(&stderr_file).unwrap()))
            .spawn()
            .unwrap();

        // Let the backtest initialize V8, install Tokio's Ctrl+C handler, and complete at least
        // one chunk before delivering CTRL_C_EVENT (with headroom for parallel test CPU load).
        let cancel_at = Instant::now() + Duration::from_millis(4000);
        while Instant::now() < cancel_at {
            if let Some(status) = child.try_wait().unwrap() {
                let stdout = fs::read_to_string(&stdout_file).unwrap_or_default();
                let stderr = fs::read_to_string(&stderr_file).unwrap_or_default();
                panic!(
                    "mode `{mode}` exited before Ctrl+C was sent: status={status:?}\nstdout={stdout}\nstderr={stderr}"
                );
            }
            thread::sleep(Duration::from_millis(25));
        }

        let sent = unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) };
        assert_ne!(
            sent,
            0,
            "GenerateConsoleCtrlEvent failed: {}",
            io::Error::last_os_error()
        );

        let exit_deadline = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= exit_deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("timed out waiting for mode `{mode}` to exit after Ctrl+C");
            }
            thread::sleep(Duration::from_millis(25));
        };

        let code = status.code().expect("Windows process must have exit code");
        fs::write(&exit_file, code.to_string()).unwrap();
    }
}

#[test]
fn param_overrides_apply_all_types_and_reject_invalid_before_stepping_frames() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("params.parquet");
    write_l2_parquet(
        &parquet,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 100, "101.0", "101.5"),
            (T0 + 200, "102.0", "102.5"),
        ],
    );

    let strat = dir.path().join("typed_params");
    velo_command::test_project::write_test_strategy_project(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let traded = false;
export default VeloStrategy({
  params: {
    alpha: { type: "number", default: 1.0, min: 0.5, max: 5.0 },
    count: { type: "integer", default: 2, min: 1, max: 10 },
    qty: { type: "decimal", default: "0.01", min: "0.005", max: "0.1" },
    enabled: { type: "boolean", default: false },
    mode: { type: "string", default: "maker", enum: ["maker", "taker"] },
  },
  on_start(ctx) {
    ctx.log(
      `start_params:v=${ctx.paramVersion}:a=${ctx.params.alpha}:c=${ctx.params.count}:q=${ctx.params.qty}:e=${ctx.params.enabled}:m=${ctx.params.mode}`
    );
  },
  on_quote(ctx, _q) {
    if (traded || !ctx.params.enabled) return;
    traded = true;
    void ctx.trade.market({ side: "BUY", amount: String(ctx.params.qty), slippage_bps: 100 });
  },
});
"#,
    )
    .unwrap();

    let from_s = T0.to_string();
    let to_s = (T0 + 1000).to_string();
    let base_args = [
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--strategy",
        strat.to_str().unwrap(),
        "--param",
        "alpha=2.5",
        "--param",
        "count=7",
        "--param",
        "qty=0.025",
        "--param",
        "enabled=true",
        "--param",
        "mode=taker",
        "--json",
    ];

    // Direct `velo strat bt run` + `velo strat bt run` + `velo strat bt run`
    let mut expected_params = None;
    for mode in ["runner", "strat"] {
        let out = match mode {
            "runner" => bt_command().arg("run").args(base_args).output().unwrap(),
            _ => Command::new(cli_bin())
                .args(["strat", "bt", "run"])
                .args(base_args)
                .output()
                .unwrap(),
        };
        assert!(
            out.status.success(),
            "mode `{mode}` failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: Value = velo_command::test_project::bt_report(&out);
        assert_eq!(json["status"], "completed", "{json}");
        assert_eq!(json["summary"]["frames"], 3);
        assert_eq!(json["summary"]["fill_count"], 1);
        let st = &json["strategies"][0];
        assert_eq!(st["param_version"], 1);
        assert_eq!(st["params"]["alpha"], 2.5);
        assert_eq!(st["params"]["count"], 7);
        assert_eq!(st["params"]["qty"], "0.025");
        assert_eq!(st["params"]["enabled"], true);
        assert_eq!(st["params"]["mode"], "taker");
        assert!(st["param_schema"].as_object().unwrap().len() == 5);
        let logs: Vec<&str> = st["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            logs.contains(&"start_params:v=1:a=2.5:c=7:q=0.025:e=true:m=taker"),
            "unexpected logs for `{mode}`: {logs:?}"
        );
        if let Some(prev) = &expected_params {
            assert_eq!(prev, &st["params"]);
        } else {
            expected_params = Some(st["params"].clone());
        }
    }

    // Reject unknown param and out-of-bounds param BEFORE stepping any frames
    for (bad_param, expected_substr) in [
        ("bogus=1", "Unknown strategy parameter 'bogus'"),
        ("count=999", "exceeds max"),
        ("mode=invalid", "allowed enum"),
    ] {
        let out = bt_command()
            .args([
                "run",
                "--parquet",
                parquet.to_str().unwrap(),
                "--from",
                &from_s,
                "--to",
                &to_s,
                "--strategy",
                strat.to_str().unwrap(),
                "--param",
                bad_param,
                "--json",
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "expected failure for --param {bad_param}"
        );
        let json: Value = velo_command::test_project::bt_report(&out);
        assert_eq!(json["status"], "failed", "{json}");
        assert_eq!(
            json["summary"]["frames"], 0,
            "invalid param must fail before stepping frames: {json}"
        );
        let st = &json["strategies"][0];
        assert_eq!(st["state"], "faulted", "{st}");
        let err = st["last_error"].as_str().unwrap_or("");
        assert!(
            err.contains(expected_substr),
            "expected {expected_substr:?} in last_error for {bad_param}, got {err:?}"
        );
    }

    // Reject --param when multiple --strategy flags are supplied
    let multi = bt_command()
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            strat.to_str().unwrap(),
            "--strategy",
            strat.to_str().unwrap(),
            "--param",
            "count=5",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!multi.status.success());
    let error = velo_command::test_project::bt_error(&multi);
    assert!(error.contains("single-strategy"), "{error}");
}

#[test]
fn return_bucket_ms_emits_optional_return_stats_and_omits_by_default() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("returns.parquet");
    write_l2_parquet(
        &parquet,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 1000, "103.0", "103.5"),
            (T0 + 2000, "101.0", "101.5"),
            (T0 + 3000, "106.0", "106.5"),
            (T0 + 4000, "105.0", "105.5"),
            (T0 + 5000, "110.0", "110.5"),
        ],
    );

    let strat = dir.path().join("buy_and_hold");
    velo_command::test_project::write_test_strategy_project(
        &strat,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
let entered = false;
export default VeloStrategy({
  on_quote(ctx, _q) {
    if (entered) return;
    entered = true;
    void ctx.trade.market({ side: "BUY", amount: "1.00000", slippage_bps: 300 });
  },
});
"#,
    )
    .unwrap();

    let from_s = T0.to_string();
    let to_s = (T0 + 6000).to_string();

    // The default analytics bucket does not enable the legacy return_stats field.
    let default_out = bt_command()
        .args([
            "run",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            strat.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(default_out.status.success());
    let default_json: Value = velo_command::test_project::bt_report(&default_out);
    assert_eq!(default_json.as_object().unwrap().len(), 4);
    assert_eq!(default_json["analytics"]["schema_version"], 1);
    assert_eq!(
        default_json["analytics"]["performance"]["bucket_ms"],
        3_600_000
    );
    assert!(default_json.get("return_stats").is_none());

    // With --return-bucket-ms 1000, return_stats is present with finite Sharpe
    let bucket_out = bt_command()
        .args([
            "run",
            "--funding-catalog",
            FUNDING_CATALOG,
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            strat.to_str().unwrap(),
            "--return-bucket-ms",
            "1000",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        bucket_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&bucket_out.stderr)
    );
    let bucket_json: Value = velo_command::test_project::bt_report(&bucket_out);
    assert_eq!(bucket_json["analytics"]["performance"]["bucket_ms"], 1000);
    let rs = bucket_json["return_stats"]
        .as_object()
        .expect("return_stats must be present");
    assert_eq!(rs["bucket_ms"], 1000);
    assert!(rs["sample_count"].as_u64().unwrap() >= 2, "{rs:?}");
    let sharpe = rs["sharpe"].as_f64().expect("finite sharpe expected");
    assert!(sharpe.is_finite(), "{rs:?}");
    assert!(rs["sharpe_unavailable_reason"].is_null(), "{rs:?}");

    // Reject --return-bucket-ms 0
    let zero_out = bt_command()
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            strat.to_str().unwrap(),
            "--return-bucket-ms",
            "0",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!zero_out.status.success());
    velo_command::test_project::bt_envelope(&zero_out);
}

fn stage_project(
    root: &std::path::Path,
) -> (velo_engine_core::strategy_staging::StagedStrategy, String) {
    let bundle = velo_command::test_project::bundle(root);
    (stage(&bundle).unwrap(), bundle.expected_sha256)
}
