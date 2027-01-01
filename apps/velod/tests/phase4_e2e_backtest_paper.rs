//! Real end-to-end tests exercising `velod` + `velo` CLI + `velo-backtest` child processes
//! across headless backtest (`velo strat bt run` / `velo strat bt run`),
//! and `--environment paper` (`LiveNode` + `add_simulated_exec_client`).

// Synthetic fundingHistory proves settlement before the short BTC windows.
const FUNDING_CATALOG: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../crates/velo-backtest/tests/fixtures/short-funding"
);

#[path = "support/cli_session.rs"]
mod cli_session;

use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver},
    },
    time::{Duration, Instant},
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;
use serde_json::Value;
use velo_command::protocol::{
    FillRecord, OrderReport, QuoteSnapshot, VeloOrderStatus, VeloTimeInForce,
};
use velo_command::{
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{Environment, ExchangeResult, Reply, Request},
};

const WAIT: Duration = Duration::from_secs(20);
static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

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

fn velo_cli_bin() -> PathBuf {
    let cli_bin = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
    assert!(
        cli_bin.is_file(),
        "build velo-cli before running phase4 e2e tests"
    );
    cli_bin
}

fn background_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let mut command = Command::new(program);
        command.creation_flags(CREATE_NO_WINDOW);
        command
    }
    #[cfg(not(windows))]
    Command::new(program)
}

fn backtest_command() -> Command {
    let mut cmd = background_command(velo_cli_bin());
    cmd.args(["strat", "bt"]);
    cmd
}
fn run_headless_backtest_json(args: &[&str]) -> Value {
    let out = background_command(velo_cli_bin())
        .args(["strat", "bt"])
        .arg("run")
        .args(args)
        .arg("--json")
        .output()
        .expect("spawn velo strat bt run");
    assert!(
        out.status.success(),
        "velo strat bt run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    velo_command::test_project::bt_report(&out)
}

fn run_cli_bt_json(args: &[&str]) -> Value {
    let out = background_command(velo_cli_bin())
        .args(["strat", "bt", "run"])
        .args(args)
        .arg("--json")
        .output()
        .expect("spawn velo strat bt run");
    assert!(
        out.status.success(),
        "velo strat bt run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    velo_command::test_project::bt_report(&out)
}

struct E2eDaemon {
    projects: Option<PathBuf>,
    child: Child,
    namespace: String,
    environment: Environment,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
    tempdir: tempfile::TempDir,
}

impl E2eDaemon {
    fn spawn(
        environment: Environment,
        extra_args: &[&str],
        strategy_dir: Option<&Path>,
        extra_env: &[(&str, &str)],
    ) -> Self {
        let namespace = format!(
            "p4e2e-{}-{}",
            std::process::id(),
            NEXT_NS.fetch_add(1, Ordering::Relaxed)
        );
        let tempdir = tempfile::tempdir().expect("daemon temp directory");
        let mut cmd = background_command(env!("CARGO_BIN_EXE_velod"));
        cmd.env("VELO_IPC_NAMESPACE", &namespace)
            .env("VELO_DATA_DIR", tempdir.path())
            .args([
                "--environment",
                environment.as_str(),
                "--shutdown-on-stdin-eof",
            ])
            .args(extra_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for &(k, v) in extra_env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn velod");
        let stdout = spawn_reader(child.stdout.take().unwrap());
        let stderr = spawn_reader(child.stderr.take().unwrap());
        let daemon = Self {
            projects: strategy_dir.map(Path::to_owned),
            child,
            namespace,
            environment,
            stdout,
            stderr,
            tempdir,
        };
        let ready = daemon.event("process_ready");
        assert_eq!(ready["environment"], environment.as_str());
        assert_eq!(ready["kernel_initialized"], true);
        daemon
    }

    fn cli_command(&self, arguments: &[&str]) -> Command {
        let cli_bin = Path::new(env!("CARGO_BIN_EXE_velod"))
            .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
        assert!(
            cli_bin.is_file(),
            "build velo-cli before running phase4 e2e tests"
        );
        let mut command = background_command(cli_bin);
        if let Some(dir) = &self.projects {
            command.current_dir(dir);
        }
        command
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("VELO_DATA_DIR", self.tempdir.path())
            .env(
                "VELO_ALIASES_FILE",
                self.tempdir.path().join("aliases.json"),
            )
            .args(["--environment", self.environment.as_str()])
            .args(arguments);
        command
    }

    fn run_cli(&self, expression: &str) -> Output {
        if expression.starts_with("strat ") {
            return cli_session::run(&mut self.cli_command(&[]), expression);
        }
        self.cli_command(&[expression])
            .output()
            .expect("run velo cli")
    }

    fn cli(&self, expression: &str) -> (Output, Value) {
        let output = self.run_cli(expression);
        assert!(
            output.status.success(),
            "CLI `{expression}` failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let event = self.event("command_result");
        (output, event)
    }

    fn event(&self, expected: &str) -> Value {
        let deadline = Instant::now() + WAIT;
        let mut seen = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.stdout.recv_timeout(remaining) {
                Ok(line) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&line)
                        && v["event"] == expected
                    {
                        return v;
                    }
                    seen.push(line);
                }
                Err(err) => {
                    let stderr: Vec<_> = self.stderr.try_iter().collect();
                    panic!(
                        "timed out waiting for `{expected}` ({err}); stdout={seen:?}; stderr={stderr:?}"
                    );
                }
            }
        }
    }

    fn strategy_until(&self, run_id: &str, pred: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + WAIT;
        loop {
            let (_, ev) = self.cli(&format!("strat status {run_id}"));
            let run = ev["result"]["exchange"]["data"][0].clone();
            if pred(&run) {
                return run;
            }
            assert!(
                run["state"] != "faulted" && Instant::now() < deadline,
                "strategy {run_id} failed or timed out: {run}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        self.event("process_stopped");
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(st) = self.child.try_wait().unwrap() {
                assert!(st.success(), "velod exited with {st}");
                return;
            }
            assert!(Instant::now() < deadline, "velod did not exit cleanly");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for E2eDaemon {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn spawn_reader(stream: impl std::io::Read + Send + 'static) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stream).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    rx
}

#[test]
fn e2e_historical_input_rejects_invalid_parquet_then_accepts_valid_input() {
    let dir = tempfile::tempdir().unwrap();
    let valid = dir.path().join("l2.parquet");
    write_l2_parquet(&valid, &[(1000, "50000.0", "50001.0")]);
    let invalid = dir.path().join("invalid.parquet");
    fs::write(&invalid, "not a Parquet file").unwrap();
    let wrong_schema = dir.path().join("missing_levels.parquet");
    let batch = RecordBatch::try_from_iter([("time", Arc::new(Int64Array::from(vec![1000])) as _)])
        .unwrap();
    let mut writer = ArrowWriter::try_new(
        fs::File::create(&wrong_schema).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    // Headless `velo strat bt run` also rejects invalid and wrong-schema Parquet files cleanly.
    let noop_strat = dir.path().join("noop");
    velo_command::test_project::write_test_strategy_project(
        &noop_strat,
        "export default { on_quote() {} };\n",
    )
    .unwrap();
    for bad in [&invalid, &wrong_schema] {
        let out = background_command(velo_cli_bin())
            .args(["strat", "bt"])
            .args([
                "run",
                "--parquet",
                bad.to_str().unwrap(),
                "--from",
                "1000",
                "--to",
                "1001",
                "--strategy",
                noop_strat.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(!out.status.success(), "bad parquet must fail: {out:?}");
    }
    let after = run_cli_bt_json(&[
        "--parquet",
        valid.to_str().unwrap(),
        "--from",
        "1000",
        "--to",
        "1001",
        "--strategy",
        noop_strat.to_str().unwrap(),
    ]);
    assert_eq!(after["summary"]["frames"], 1, "{after}");
}

#[test]
fn e2e_backtest_zero_frame_strategy_stops_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let strat_path = dir.path().join("window_lifecycle");
    velo_command::test_project::write_test_strategy_project(
        &strat_path,
        r#"
export default {
  on_start(ctx) { ctx.log("window started"); },
  on_quote(ctx) { ctx.log("window quote"); },
  on_stop(ctx) { ctx.log("window stopped"); },
};
"#,
    )
    .unwrap();
    let parquet = dir.path().join("l2.parquet");
    write_l2_parquet(&parquet, &[(1000, "50000.0", "50001.0")]);

    let bad_range = background_command(velo_cli_bin())
        .args(["strat", "bt"])
        .args([
            "run",
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            "1000",
            "--to",
            "999",
            "--strategy",
            strat_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!bad_range.status.success());

    for (from, to, frames) in [(2000u64, 3000u64, 0u64), (1000, 1000, 0), (1000, 1001, 1)] {
        let from_s = from.to_string();
        let to_s = to.to_string();
        let json = run_headless_backtest_json(&[
            "--parquet",
            parquet.to_str().unwrap(),
            "--from",
            &from_s,
            "--to",
            &to_s,
            "--strategy",
            strat_path.to_str().unwrap(),
        ]);
        assert_eq!(json["status"], "completed", "{json}");
        assert_eq!(json["summary"]["frames"], frames, "{json}");
        let run = &json["strategies"][0];
        assert_eq!(run["state"], "stopped", "{run}");
        assert_eq!(run["quotes_processed"], frames, "{run}");
        assert_eq!(run["last_error"], Value::Null, "{run}");
        let logs: Vec<_> = run["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|log| log.as_str().unwrap())
            .collect();
        let mut expected = vec!["window started"];
        if frames != 0 {
            expected.push("window quote");
        }
        expected.push("window stopped");
        assert_eq!(logs, expected, "{run}");
    }
}

#[test]
fn e2e_historical_queries_reject_other_instruments() {
    let dir = tempfile::tempdir().unwrap();
    velo_command::test_project::write_test_strategy_project(
        dir.path().join("selectors"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    ctx.log(ctx.query.instrument().instrument);
    ctx.log(ctx.query.instrument("btc").instrument);
    ctx.log(ctx.query.instrument("BTC-USD-PERP.HYPERLIQUID").instrument);
    const queries = {
      instrument: () => ctx.query.instrument("ETH"),
      quote: () => ctx.query.quote("ETH"),
      balance: () => ctx.query.balance("ETH"),
      positions: () => ctx.query.positions("ETH"),
      orders: () => ctx.query.orders("ETH"),
      order: () => ctx.query.order("123", "ETH"),
      book: () => ctx.query.book("ETH"),
      fills: () => ctx.query.fills({ instrument: "ETH" }),
    };
    for (const [name, query] of Object.entries(queries)) {
      try {
        query();
        ctx.log(name + ": returned data");
      } catch (error) {
        ctx.log(name + ": " + error.code);
      }
    }
  },
});
"#,
    )
    .unwrap();

    let expected_logs = serde_json::json!([
        "BTC-USD-PERP.HYPERLIQUID",
        "BTC-USD-PERP.HYPERLIQUID",
        "BTC-USD-PERP.HYPERLIQUID",
        "instrument: unknown_instrument",
        "quote: unknown_instrument",
        "balance: unknown_instrument",
        "positions: unknown_instrument",
        "orders: unknown_instrument",
        "order: unknown_instrument",
        "book: unknown_instrument",
        "fills: unknown_instrument",
    ]);

    let parquet = dir.path().join("selectors.parquet");
    write_l2_parquet(&parquet, &[(1000, "50000.0", "50001.0")]);
    let json = run_headless_backtest_json(&[
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        "1000",
        "--to",
        "1001",
        "--strategy",
        dir.path().join("selectors").to_str().unwrap(),
    ]);
    assert_eq!(json["status"], "completed", "{json}");
    assert_eq!(
        json["strategies"][0]["recent_logs"], expected_logs,
        "{json}"
    );
}

#[test]
fn e2e_backtest_premount_strict_next_frame_same_ms_final_frame_and_queries() {
    const T0: i64 = 1_704_083_259_443;
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // Real TS strategy verifying:
    // - Frame 0 consumption (pre-mounted BEFORE streaming, zero missed frames)
    // - A 300 bps BUY at ask 100 skips Frame 1 (same ms) and takes Frame 2 at its 103 cap
    // - Exit order from PositionOpened fills on Frame 3 (T0+2, bid 104.0)
    // - Final-frame (Frame 3, T0+2) BUY stays buffered and NEVER phantom-fills!
    let strat_path = strat_dir.join("bt_strict");
    velo_command::test_project::write_test_strategy_project(
        &strat_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seenQuotes = 0;

export default VeloStrategy({
  on_quote(ctx, quote) {
    seenQuotes++;
    ctx.log(`quote#${seenQuotes} ask=${quote.ask_price} bid=${quote.bid_price}`);
    if (seenQuotes === 1) {
      void ctx.trade.market({ side: "BUY", amount: "0.01000", slippage_bps: 300 });
    } else if (seenQuotes === 4) {
      // Final Frame (Frame 3): must remain pending_unsubmitted_commands == 1 (NO phantom fill!)
      void ctx.trade.market({ side: "BUY", amount: "0.01000" });
    }
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      ctx.log(`fill ${ev.order_side} ${ev.last_qty} @ ${ev.last_px}`);
    }
  },
  on_position_event(ctx, ev) {
    ctx.log(`pos ${ev.type}`);
    if (ev.type === "PositionOpened") {
      void ctx.trade.market({ side: "SELL", amount: "0.01000", reduce_only: true });
    }
  },
});
"#,
    )
    .unwrap();

    let parquet_path: PathBuf = dir.path().join("bt_strict.parquet");
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "99.0", "100.0"),      // Frame 0: strategy submits BUY
            (T0, "100.0", "101.0"), // Frame 1 shares the decision timestamp, so the BUY stays queued
            (T0 + 1, "102.0", "103.0"), // Frame 2: BUY fills @ 103.0 and PositionOpened submits SELL
            (T0 + 2, "104.0", "105.0"), // Frame 3: SELL fills @ 104.0 and a final BUY stays queued
        ],
    );

    let from_s = T0.to_string();
    let to_s = (T0 + 10).to_string();
    let json = run_cli_bt_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "5000",
        "--strategy",
        strat_path.to_str().unwrap(),
    ]);
    assert_eq!(json["status"], "completed", "{json}");
    assert_eq!(json["summary"]["frames"], 4, "{json}");
    assert_eq!(json["summary"]["fill_count"], 2, "{json}");
    assert_eq!(
        json["summary"]["pending_unsubmitted_commands"], 1,
        "Final-frame command must remain unsubmitted with zero phantom fill: {json}"
    );

    let run = &json["strategies"][0];
    assert_eq!(run["state"], "stopped", "{run}");
    let logs = run["recent_logs"].as_array().unwrap();
    let log_strs: Vec<&str> = logs.iter().filter_map(Value::as_str).collect();
    assert!(
        log_strs.contains(&"quote#1 ask=100 bid=99"),
        "Frame 0 must be consumed: {log_strs:?}"
    );
    assert!(
        log_strs.contains(&"fill BUY 0.01000 @ 103.0"),
        "BUY must skip both same-ms books and match Frame 2 ask 103.0: {log_strs:?}"
    );
    assert!(
        log_strs.contains(&"fill SELL 0.01000 @ 104.0"),
        "Exit order must match Frame 3 bid 104.0: {log_strs:?}"
    );
    assert!(
        log_strs.contains(&"quote#4 ask=105 bid=104"),
        "Final frame must be delivered: {log_strs:?}"
    );
}

#[test]
fn e2e_historical_fill_queries_validate_time_ranges() {
    let dir = tempfile::tempdir().unwrap();
    velo_command::test_project::write_test_strategy_project(
        dir.path().join("fill_ranges"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    const start = 1704083259443;
    for (const range of [
      { to_ms: start },
      { from_ms: start + 1, to_ms: start },
      { from_ms: 0 },
      { from_ms: start, to_ms: 0 },
      { from_ms: start, to_ms: start },
      { from_ms: start },
      {},
    ]) {
      try {
        ctx.log(JSON.stringify(ctx.query.fills(range)));
      } catch (error) {
        ctx.log(error.code);
      }
    }
  },
});
"#,
    )
    .unwrap();

    let expected_logs = serde_json::json!([
        "invalid_argument",
        "invalid_argument",
        "invalid_argument",
        "invalid_argument",
        "[]",
        "[]",
        "[]",
    ]);

    let parquet = dir.path().join("fill_ranges.parquet");
    write_l2_parquet(&parquet, &[(1000, "50000.0", "50001.0")]);
    let json = run_headless_backtest_json(&[
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        "1000",
        "--to",
        "1001",
        "--strategy",
        dir.path().join("fill_ranges").to_str().unwrap(),
    ]);
    assert_eq!(json["status"], "completed", "{json}");
    assert_eq!(
        json["strategies"][0]["recent_logs"], expected_logs,
        "{json}"
    );
}

#[test]
fn e2e_paper_close_all_for_instrument_preserves_other_positions() {
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[("VELO_PAPER_SIM", "1")],
    );

    daemon.cli("buy 0.02 --symbol btc");
    daemon.cli("buy 0.1 --symbol eth");
    let (_, before) = daemon.cli("query positions");
    let positions = before["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(positions.len(), 2, "{positions:?}");

    let (_, closed) = daemon.cli("close --all --symbol btc");
    let items = closed["result"]["exchange"]["data"]["items"]
        .as_array()
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    assert_eq!(items[0]["instrument"], "BTC-USD-PERP.HYPERLIQUID");
    assert_eq!(items[0]["outcome"]["status"], "submitted");

    let (_, after) = daemon.cli("query positions");
    let positions = after["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(positions.len(), 1, "{positions:?}");
    assert_eq!(positions[0]["instrument_id"], "ETH-USD-PERP.HYPERLIQUID");
    assert_eq!(positions[0]["quantity"], "0.1000");

    daemon.cli("close --all");
    let (_, after_account_close) = daemon.cli("query positions");
    assert_eq!(
        after_account_close["result"]["exchange"]["data"],
        serde_json::json!([])
    );
    daemon.stop();
}

#[test]
fn e2e_paper_cancel_all_confirms_only_the_selected_market() {
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[("VELO_PAPER_SIM", "1")],
    );

    daemon.cli("limit buy 0.02 49000 --symbol btc");
    daemon.cli("limit buy 0.1 2900 --symbol eth");
    let (_, canceled) = daemon.cli("cancel-all --symbol btc");
    let batch = &canceled["result"]["exchange"]["data"];
    assert_eq!(batch["canceled"], 1, "{batch}");
    assert_eq!(batch["items"][0]["status"], "canceled");

    let (_, open) = daemon.cli("query orders");
    let orders = open["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(orders.len(), 1, "{orders:?}");
    assert_eq!(orders[0]["instrument_id"], "ETH-USD-PERP.HYPERLIQUID");
    let order_id = orders[0]["venue_order_id"].as_str().unwrap();
    let (_, cancel) = daemon.cli(&format!("cancel {order_id} --symbol eth"));
    assert_eq!(cancel["result"]["exchange"]["kind"], "cancel", "{cancel}");
    assert_eq!(cancel["result"]["exchange"]["data"]["order_id"], order_id);
    let (_, order) = daemon.cli(&format!("query order {order_id}"));
    assert_eq!(
        order["result"]["exchange"]["data"]["status"], "canceled",
        "{order}"
    );
    daemon.stop();
}

#[test]
fn e2e_paper_cancel_all_keeps_summary_for_101_orders() {
    check_paper_cancel_all_bounded_details(101);
}

#[test]
fn e2e_paper_cancel_all_keeps_summary_for_1400_orders() {
    check_paper_cancel_all_bounded_details(1400);
}

fn check_paper_cancel_all_bounded_details(count: usize) {
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[("VELO_PAPER_SIM", "1")],
    );
    let endpoint = Endpoint::with_namespace(Environment::Paper, &daemon.namespace).unwrap();
    let request = velo_command::protocol::IpcRequest::Command(Request {
        command: velo_command::command::Command::parse_repl("limit buy 0.001 49000 --symbol btc")
            .unwrap(),
        instrument: None,
        project_scoped: false,
    });
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        for index in 0..count {
            if index > 0 && index % 100 == 0 {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let mut stream = connect(&endpoint).await.unwrap();
            write_frame(&mut stream, &request).await.unwrap();
            let reply: Reply = read_frame(&mut stream).await.unwrap().unwrap();
            assert!(matches!(&reply, Reply::CommandResult { result, .. } if matches!(&result.exchange, Some(ExchangeResult::Order(report)) if report.status == VeloOrderStatus::Accepted)), "order {index} was not accepted: {reply:?}");
            daemon.event("command_result");
        }
    });

    let (output, canceled) = daemon.cli("cancel-all --symbol btc");
    let batch = &canceled["result"]["exchange"]["data"];
    assert_eq!(batch["canceled"], count, "{batch}");
    for outcome in ["rejected", "unknown", "not_sent"] {
        assert_eq!(batch[outcome], 0, "{batch}");
    }
    assert_eq!(batch["items"].as_array().unwrap().len(), 100);
    assert_eq!(batch["omitted"], count - 100);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Omitted"));
    let (_, open) = daemon.cli("query orders --symbol btc");
    assert!(
        open["result"]["exchange"]["data"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    daemon.stop();
}

#[test]
fn e2e_offline_paper_rejects_unknown_query_targets() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[
            ("VELO_DATA_DIR", dir.path().to_str().unwrap()),
            ("VELO_PAPER_SIM", "0"),
        ],
    );

    for target in ["impossible", "typo"] {
        let output = daemon.run_cli(&format!("query {target}"));
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("unrecognized subcommand"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );

        let output = daemon.run_cli(&format!("query {target} --json"));
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"]["code"], "invalid_command");
        assert_eq!(reply["error"]["category"], "invalid_input");
    }

    let (output, instruments) = daemon.cli("query instruments");
    assert!(String::from_utf8_lossy(&output.stdout).contains("BTC-USD-PERP.HYPERLIQUID"));
    assert_eq!(
        instruments["result"]["exchange"]["data"]["instruments"][0]["symbol"],
        "BTC"
    );
    daemon.stop();
}

#[test]
fn e2e_paper_limit_ioc_receipts_are_submission_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[
            ("VELO_DATA_DIR", dir.path().to_str().unwrap()),
            ("VELO_PAPER_SIM", "1"),
            ("VELO_PAPER_SIM_STATIC_QUOTES", "1"),
        ],
    );

    let output = daemon
        .cli_command(&["--instrument", "BTC", "query quote"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let quote = daemon.event("command_result");
    let quote: QuoteSnapshot = serde_json::from_value(quote["result"]["quote"].clone()).unwrap();
    assert!(quote.ts_event_ms > 0);
    assert_eq!(
        quote.bid_price,
        "50000.0".parse::<rust_decimal::Decimal>().unwrap()
    );
    assert_eq!(
        quote.ask_price,
        "50001.0".parse::<rust_decimal::Decimal>().unwrap()
    );
    assert_eq!(
        quote.bid_size,
        "2.00000".parse::<rust_decimal::Decimal>().unwrap()
    );
    assert_eq!(
        quote.ask_size,
        "2.00000".parse::<rust_decimal::Decimal>().unwrap()
    );

    let mut order_ids = Vec::new();
    for (limit, status, filled) in [
        (50000, VeloOrderStatus::Canceled, "0.00000"),
        (50010, VeloOrderStatus::Filled, "0.00100"),
    ] {
        let (output, event) =
            daemon.cli(&format!("limit buy 0.001 {limit} --tif ioc --symbol BTC"));
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("Accepted"), "{stdout}");
        let receipt: OrderReport =
            serde_json::from_value(event["result"]["exchange"]["data"].clone()).unwrap();
        assert_eq!(receipt.status, VeloOrderStatus::Accepted);
        assert_eq!(receipt.time_in_force, VeloTimeInForce::Ioc);
        assert_eq!(
            receipt.quantity,
            "0.00100".parse::<rust_decimal::Decimal>().unwrap()
        );
        assert!(receipt.filled_qty.is_zero());

        let (output, event) = daemon.cli(&format!("query order {}", receipt.venue_order_id));
        assert!(String::from_utf8_lossy(&output.stdout).contains(receipt.venue_order_id.as_str()));
        let latest: OrderReport =
            serde_json::from_value(event["result"]["exchange"]["data"].clone()).unwrap();
        assert_eq!(latest.venue_order_id, receipt.venue_order_id);
        assert_eq!(latest.client_order_id, receipt.client_order_id);
        assert_eq!(latest.status, status);
        assert_eq!(latest.quantity, receipt.quantity);
        assert_eq!(
            latest.filled_qty,
            filled.parse::<rust_decimal::Decimal>().unwrap()
        );
        order_ids.push(receipt.venue_order_id);
    }

    let (output, open) = daemon.cli("query orders");
    assert!(String::from_utf8_lossy(&output.stdout).contains("No orders."));
    assert_eq!(open["result"]["exchange"]["data"], serde_json::json!([]));
    let (_, fills) = daemon.cli("query fills");
    let fills: Vec<FillRecord> =
        serde_json::from_value(fills["result"]["exchange"]["data"].clone()).unwrap();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].venue_order_id, order_ids[1]);
    assert_eq!(
        fills[0].last_qty,
        "0.00100".parse::<rust_decimal::Decimal>().unwrap()
    );
    assert_eq!(fills[0].last_px, quote.ask_price);
    daemon.stop();
}

#[test]
fn e2e_paper_zero_fill_market_ioc_returns_its_canceled_order_receipt() {
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[
            ("VELO_PAPER_SIM", "1"),
            ("VELO_PAPER_SIM_STATIC_QUOTES", "1"),
        ],
    );
    let (_, first) = daemon.cli("buy 5 --symbol eth");
    let first = &first["result"]["exchange"]["data"];
    assert_eq!(first["status"], "filled", "{first}");
    assert_eq!(first["filled_qty"], "5.0000", "{first}");

    let output = daemon
        .cli_command(&["buy 0.01 --symbol eth"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "known canceled order returned a CLI error: stdout={stdout}; stderr={stderr}"
    );
    assert!(stdout.contains("Canceled"), "{stdout}");
    let receipt = loop {
        let event = daemon.event("command_result");
        if event["result"]["exchange"]["kind"] == "order" {
            break event;
        }
    };
    let report = &receipt["result"]["exchange"]["data"];
    assert_eq!(receipt["simulated"], true, "{receipt}");
    assert_eq!(report["status"], "canceled", "{report}");
    assert_eq!(report["quantity"], "0.0100", "{report}");
    assert_eq!(report["filled_qty"], "0.0000", "{report}");
    let vid = report["venue_order_id"].as_str().unwrap();
    let (_, queried) = daemon.cli(&format!("query order {vid}"));
    assert_eq!(queried["result"]["exchange"]["data"]["status"], "canceled");
    let (_, pos_ev) = daemon.cli("query positions --symbol eth");
    let positions = pos_ev["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0]["quantity"], "5.0000");
    daemon.stop();
}

#[test]
fn e2e_paper_manual_order_receives_fresh_quotes_without_a_strategy() {
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[("VELO_PAPER_SIM", "1")],
    );
    let (_, placed) = daemon.cli("limit buy 6 3001 --tif gtc --symbol eth");
    let order_id = placed["result"]["exchange"]["data"]["venue_order_id"]
        .as_str()
        .unwrap();
    let query = format!("query order {order_id}");
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let (_, readback) = daemon.cli(&query);
        let order = &readback["result"]["exchange"]["data"];
        if order["status"] == "filled" {
            assert_eq!(order["filled_qty"], "6.0000", "{order}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Manual order never received a fresh quote: {order}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let (_, fills) = daemon.cli("query fills --symbol eth");
    let fills = fills["result"]["exchange"]["data"].as_array().unwrap();
    let mut quantities: Vec<_> = fills
        .iter()
        .filter(|fill| fill["venue_order_id"] == order_id)
        .map(|fill| fill["last_qty"].as_str().unwrap())
        .collect();
    quantities.sort_unstable();
    assert_eq!(quantities, ["1.0000", "5.0000"]);
    daemon.stop();
}

#[test]
fn e2e_paper_startup_trades_keep_the_execution_quote_stream() {
    let dir = tempfile::tempdir().unwrap();
    velo_command::test_project::write_test_strategy_project(
        dir.path().join("consume_ask"),
        r#"
export default {
  on_start(ctx) {
    ctx.trade.market({ side: "BUY", amount: "5" });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      ctx.log(`initial status=FILLED filled=${ev.last_qty}`);
    }
  },
};
"#,
    )
    .unwrap();
    velo_command::test_project::write_test_strategy_project(
        dir.path().join("follow_up"),
        r#"
let firstCid = "";
let followUpCid = "";
export default {
  on_start(ctx) {
    firstCid = ctx.trade.market({ side: "BUY", amount: "0.01" });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled" && ev.client_order_id === firstCid) {
      ctx.log(`follow_up status=FILLED filled=${ev.last_qty}`);
      followUpCid = ctx.trade.limit({ side: "BUY", amount: "0.02", price: "3001", tif: "gtc" });
    } else if (ev.type === "OrderAccepted" && ev.client_order_id === followUpCid) {
      ctx.log(`dependent_order=${ev.venue_order_id}`);
    } else if (ev.type === "OrderFilled" && ev.client_order_id === followUpCid) {
      ctx.log(`dependent_order=${ev.venue_order_id}`);
    } else if ((ev.type === "OrderDenied" || ev.type === "OrderRejected") && ev.client_order_id === followUpCid) {
      ctx.log(`dependent_error=${ev.reason}`);
    }
  },
};
"#,
    )
    .unwrap();

    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(dir.path()),
        &[("VELO_PAPER_SIM", "1")],
    );
    let (_, first) = daemon.cli("strat start consume_ask --symbol eth");
    let first_id = first["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap();
    let first_run = daemon.strategy_until(first_id, |run| {
        run["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .any(|log| log == "initial status=FILLED filled=5.0000")
        })
    });
    assert_eq!(first_run["quotes_processed"], 0, "{first_run}");

    // Let the fixture cycle through all five prices without attaching an observer.
    std::thread::sleep(Duration::from_millis(600));
    let (_, second) = daemon.cli("strat start follow_up --symbol eth");
    let second_id = second["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap();
    let second_run = daemon.strategy_until(second_id, |run| {
        run["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter().filter_map(Value::as_str).any(|log| {
                log.starts_with("dependent_order=") || log.starts_with("dependent_error=")
            })
        })
    });
    let logs: Vec<_> = second_run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs.contains(&"follow_up status=FILLED filled=0.0100"),
        "The startup IOC did not fill from a fresh quote: {second_run}"
    );
    assert_eq!(second_run["quotes_processed"], 0, "{second_run}");
    let order_id = logs
        .iter()
        .find_map(|log| log.strip_prefix("dependent_order="))
        .expect("The market order should release its dependent limit");
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let (_, readback) = daemon.cli(&format!("query order {order_id}"));
        let order = &readback["result"]["exchange"]["data"];
        if order["status"] == "filled" {
            assert_eq!(order["filled_qty"], "0.0200", "{order}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Dependent limit did not fill: {order}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    daemon.stop();
}

#[test]
fn e2e_paper_amend_does_not_refill_a_consumed_quote() {
    for (amendment, price, total, _remaining) in [
        ("-a 9", "3001.00", "14.0000", "9.0000"),
        ("-p 2900 -a 9", "2900.00", "14.0000", "9.0000"),
        ("-p 2900", "2900.00", "15.0000", "10.0000"),
    ] {
        let daemon = E2eDaemon::spawn(
            Environment::Paper,
            &["--offline"],
            None,
            &[
                ("VELO_PAPER_SIM", "1"),
                ("VELO_PAPER_SIM_STATIC_QUOTES", "1"),
            ],
        );
        let (_, submitted) = daemon.cli("limit buy 15 3001 --tif gtc --symbol eth");
        let order_id = submitted["result"]["exchange"]["data"]["venue_order_id"]
            .as_str()
            .unwrap();
        let query = format!("query order {order_id}");
        let (_, before) = daemon.cli(&query);
        assert_eq!(
            before["result"]["exchange"]["data"]["filled_qty"], "5.0000",
            "{before}"
        );

        let command = format!("amend {order_id} {amendment} --symbol eth");
        let (receipt, amended) = daemon.cli(&command);
        let receipt = String::from_utf8(receipt.stdout).unwrap();
        assert!(receipt.contains("amended order_id="), "{receipt}");
        assert_eq!(amended["simulated"], true, "{amended}");
        let (_, after) = daemon.cli(&query);
        let order = &after["result"]["exchange"]["data"];
        assert_eq!(order["venue_order_id"], order_id, "{order}");
        assert_eq!(order["status"], "partially_filled", "{order}");
        assert_eq!(order["price"], price, "{order}");
        assert_eq!(order["quantity"], total, "{order}");
        assert_eq!(order["filled_qty"], "5.0000", "{order}");
        daemon.stop();
    }
}

#[test]
fn e2e_paper_amend_only_matches_available_quote_liquidity() {
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[
            ("VELO_PAPER_SIM", "1"),
            ("VELO_PAPER_SIM_STATIC_QUOTES", "1"),
        ],
    );

    let (_, submitted) = daemon.cli("limit buy 6 2900 --tif gtc --symbol eth");
    let order_id = submitted["result"]["exchange"]["data"]["venue_order_id"]
        .as_str()
        .unwrap();
    let query = format!("query order {order_id}");
    let (_, before) = daemon.cli(&query);
    assert_eq!(
        before["result"]["exchange"]["data"]["filled_qty"], "0.0000",
        "{before}"
    );

    let (_, competing) = daemon.cli("limit buy 4 2900 --tif gtc --symbol eth");
    let competing_id = competing["result"]["exchange"]["data"]["venue_order_id"]
        .as_str()
        .unwrap();
    let competing_query = format!("query order {competing_id}");

    daemon.cli(&format!("amend {order_id} -p 3001 --symbol eth"));
    let (_, after_amend) = daemon.cli(&query);
    let order = &after_amend["result"]["exchange"]["data"];
    assert_eq!(order["price"], "3001.00", "{order}");
    assert_eq!(order["status"], "partially_filled", "{order}");
    assert_eq!(order["filled_qty"], "5.0000", "{order}");

    daemon.cli(&format!("amend {competing_id} -p 3001 --symbol eth"));
    let (_, after_competing_amend) = daemon.cli(&competing_query);
    let competing = &after_competing_amend["result"]["exchange"]["data"];
    assert_eq!(competing["price"], "3001.00", "{competing}");
    assert_eq!(competing["filled_qty"], "0.0000", "{competing}");

    // Submitting another order also reads the cached quote without replenishing it.
    daemon.cli("limit buy 1 2900 --tif gtc --symbol eth");
    daemon.cli("limit buy 1 50001 --tif gtc --symbol btc");
    let (_, after_submit) = daemon.cli(&query);
    let (_, competing_after_submit) = daemon.cli(&competing_query);
    assert_eq!(
        after_submit["result"]["exchange"]["data"]["filled_qty"], "5.0000",
        "{after_submit}"
    );
    assert_eq!(
        competing_after_submit["result"]["exchange"]["data"]["filled_qty"], "0.0000",
        "{competing_after_submit}"
    );

    daemon.stop();
}

#[test]
fn e2e_paper_live_node_simulated_exec_with_real_ts_strategy_and_manual_desk() {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("paper_trader"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let placed = false;

export default VeloStrategy({
  on_start(ctx) {
    const first = ctx.query.risk();
    const second = ctx.query.risk();
    if (JSON.stringify(first) !== JSON.stringify(second)) throw Error("inconsistent risk snapshot");
  },
  on_quote(ctx, quote) {
    if (!placed) {
      placed = true;
      ctx.log(`paper_quote bid=${quote.bid_price} ask=${quote.ask_price}`);
      void ctx.trade.market({ side: "BUY", amount: "0.01000" });
    }
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      ctx.log(`paper_filled ${ev.order_side} ${ev.last_qty}`);
    }
  },
  on_position_event(ctx, ev) {
    ctx.log(`paper_pos ${ev.type}`);
  },
});
"#,
    )
    .unwrap();

    // Launch real `velod --environment paper --offline` with `VELO_PAPER_SIM=1`
    // -> runs Nautilus `LiveNode` + `FixtureDataClient` + `LiveNodeBuilder::add_simulated_exec_client`!
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(&strat_dir),
        &[("VELO_PAPER_SIM", "1")],
    );

    // 1. Verify simulated paper account balance (100,000 USDC) from LiveNode Cache
    let (_, bal_ev) = daemon.cli("query balance");
    assert_eq!(bal_ev["result"]["exchange"]["kind"], "account");

    // 2. Read the startup snapshot while flat. With a manual position already
    // open, each fixture quote can advance the risk revision between dispatch
    // and the first query. Wait for the strategy fill before adding that position.
    let started = Instant::now();
    let (_, start_ev) = daemon.cli("strat start paper_trader --symbol btc");
    let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let run = daemon.strategy_until(&run_id, |r| {
        r["recent_logs"]
            .as_array()
            .is_some_and(|logs| logs.iter().any(|l| l == "paper_pos PositionOpened"))
    });
    let metrics = &run["metrics"];
    assert_eq!(metrics["snapshot_hits"], 1, "{metrics}");
    assert_eq!(metrics["latency"]["cold_query"]["count"], 2);
    assert_eq!(metrics["latency"]["ingress_to_dispatch"]["count"], 1);
    assert_eq!(metrics["latency"]["admission"]["count"], 1);
    assert_eq!(metrics["pending_acks"], 0);
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "Paper LiveNode TS strategy round-trip took unexpectedly long: {elapsed:?}"
    );
    let logs: Vec<&str> = run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs.iter()
            .any(|l| l.starts_with("paper_filled BUY 0.01000")),
        "TS strategy must receive native OrderFilled callback: {logs:?}"
    );

    // 3. Submit through VeloManualDesk while the strategy is still attached.
    let (_, manual_ev) = daemon.cli("buy 0.02 --symbol btc");
    assert_eq!(manual_ev["simulated"], true);

    // 4. Verify TWO isolated positions exist in LiveNode Cache (manual desk + TS strategy)!
    let (_, pos_ev) = daemon.cli("query positions");
    let positions = pos_ev["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(
        positions.len(),
        2,
        "Manual desk and TS strategy must maintain isolated Nautilus PositionIds: {positions:?}"
    );

    // 5. Detach TS strategy cleanly via Controller::remove_strategy
    let (_, stop_ev) = daemon.cli(&format!("strat stop {run_id}"));
    assert_eq!(stop_ev["result"]["exchange"]["data"][0]["state"], "stopped");

    daemon.stop();
}

#[test]
fn e2e_ts_strategy_batch_orders_work_in_backtest_and_paper() {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("batch_trader"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let placed = false;

export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (!placed) {
      placed = true;
      const cloid = ctx.trade.batch({
        orders: [
          { kind: "market", side: "BUY", amount: "0.01000" },
          { kind: "market", side: "BUY", amount: "0.02000" },
        ],
      });
      ctx.log(`batch_cloid=${cloid}`);
    }
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      ctx.log(`batch_filled ${ev.order_side} ${ev.last_qty}`);
    }
  },
});
"#,
    )
    .unwrap();

    // 1. Paper LiveNode with real TS strategy calling `ctx.trade.batch(...)`
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(&strat_dir),
        &[("VELO_PAPER_SIM", "1")],
    );
    let (_, start_ev) = daemon.cli("strat start batch_trader --symbol btc");
    let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let run = daemon.strategy_until(&run_id, |r| {
        r["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .filter(|l| {
                    l.as_str()
                        .is_some_and(|s| s.starts_with("batch_filled BUY"))
                })
                .count()
                >= 2
        })
    });
    let logs: Vec<&str> = run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        logs.iter().any(|l| l.starts_with("batch_cloid=S")),
        "Expected fire-and-forget batch cloid in TS strategy: {logs:?}"
    );

    let (_, pos_ev) = daemon.cli("query positions");
    let positions = pos_ev["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(
        positions.len(),
        1,
        "Expected net 0.03 BTC position: {positions:?}"
    );
    assert_eq!(positions[0]["quantity"], "0.03000");

    let (_, stop_ev) = daemon.cli(&format!("strat stop {run_id}"));
    assert_eq!(stop_ev["result"]["exchange"]["data"][0]["state"], "stopped");
    daemon.stop();

    // 2. Headless `velo strat bt run` with the exact same TS strategy (`ctx.trade.batch(...)`)
    const T0: i64 = 1_704_083_260_000;
    let parquet_path = dir.path().join("batch_bt.parquet");
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 1000, "100.0", "101.0"),
            (T0 + 2000, "100.0", "102.0"),
        ],
    );
    let from_s = T0.to_string();
    let to_s = (T0 + 3000).to_string();
    let bt_json = run_headless_backtest_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--strategy",
        strat_dir.join("batch_trader").to_str().unwrap(),
    ]);
    assert_eq!(bt_json["status"], "completed", "{bt_json}");
    assert_eq!(bt_json["summary"]["fill_count"], 2, "{bt_json}");
    let bt_logs: Vec<&str> = bt_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_logs.iter().any(|l| l.starts_with("batch_cloid=S")),
        "Backtest batch must return deterministic cloid: {bt_logs:?}"
    );
    assert!(
        bt_logs.contains(&"batch_filled BUY 0.01000")
            && bt_logs.contains(&"batch_filled BUY 0.02000"),
        "Both batch legs must fill in BacktestEngine: {bt_logs:?}"
    );
}

#[test]
fn e2e_batch_dependencies_receipts_and_offline_paper_market_legs() {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // 1. Paper LiveNode: partial batch rejection emits OrderFilled + OrderRejected in on_order_event.
    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("paper_partial_dep"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
let filled = 0;
let rejected = 0;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.01000" },
        // Post-only (alo) buy above ask (within +500 bps price guard) is rejected by SimulatedExecutionClient -> partial batch failure!
        { kind: "limit", side: "BUY", amount: "0.01000", price: "50100", tif: "alo" },
      ],
    });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      filled++;
    } else if (ev.type === "OrderRejected" || ev.type === "OrderDenied") {
      rejected++;
    }
    if (filled + rejected === 2) {
      ctx.log(`paper_batch filled=${filled} rejected=${rejected}`);
      if (rejected === 0) {
        ctx.trade.market({ side: "BUY", amount: "0.05000" });
      } else {
        ctx.log("paper_dep_blocked");
      }
    }
  },
});
"#,
    )
    .unwrap();

    let paper_sim = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(&strat_dir),
        &[("VELO_PAPER_SIM", "1")],
    );
    let (_, ps_start) = paper_sim.cli("strat start paper_partial_dep --symbol btc");
    let ps_run_id = ps_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let ps_run = paper_sim.strategy_until(&ps_run_id, |r| {
        r["recent_logs"]
            .as_array()
            .is_some_and(|logs| logs.iter().any(|l| l == "paper_dep_blocked"))
    });
    let ps_logs: Vec<&str> = ps_run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        ps_logs.contains(&"paper_batch filled=1 rejected=1"),
        "Expected partial batch rejection in Paper LiveNode: {ps_logs:?}"
    );
    let (_, ps_pos) = paper_sim.cli("query positions");
    let positions = ps_pos["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(
        positions[0]["quantity"], "0.01000",
        "Only leg 0 (0.01) may fill; dependent 0.05 order must be blocked"
    );
    paper_sim.cli(&format!("strat stop {ps_run_id}"));
    paper_sim.stop();

    // 2. Default Offline Paper (`--environment paper --offline` WITHOUT VELO_PAPER_SIM):
    //    batch containing market legs plans & dispatches cleanly without OrderDenied!
    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("offline_paper_batch_mkt"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    const cid = ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.010" },
        { kind: "market", side: "SELL", amount: "100$" },
      ],
    });
    ctx.log(`offline_paper_ok cloid=${cid}`);
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderDenied") {
      ctx.log(`offline_paper_denied ${ev.reason}`);
    }
  },
});
"#,
    )
    .unwrap();

    let paper_offline = E2eDaemon::spawn(Environment::Paper, &["--offline"], Some(&strat_dir), &[]);
    let (_, po_start) = paper_offline.cli("strat start offline_paper_batch_mkt --symbol btc");
    let po_run_id = po_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let po_run = paper_offline.strategy_until(&po_run_id, |r| {
        r["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter().any(|l| {
                l.as_str()
                    .is_some_and(|s| s.starts_with("offline_paper_ok cloid=S"))
            })
        })
    });
    let po_logs: Vec<&str> = po_run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        !po_logs
            .iter()
            .any(|l| l.starts_with("offline_paper_denied")),
        "Default offline Paper batch market legs must not be denied: {po_logs:?}"
    );
    paper_offline.cli(&format!("strat stop {po_run_id}"));
    paper_offline.stop();

    // 3. Backtest: valid batch emits OrderFilled (triggering follow-up order in
    //    on_order_event); invalid batch emits synthetic OrderDenied (blocking follow-up).
    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("hist_batch_deps"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
let goodFills = 0;
let depCid = "";
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;

    const goodCid = ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.01000" },
        { kind: "market", side: "BUY", amount: "0.02000" },
      ],
    });
    ctx.log(`hist_good_batch has_cid=${goodCid.length > 0}`);

    // Failing batch (invalid price "0") emits synthetic OrderDenied!
    ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "0.01000", price: "0" },
      ],
    });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      if (ev.client_order_id === depCid) {
        ctx.log("hist_good_dep_ok");
      } else {
        goodFills++;
        if (goodFills === 2) {
          // The fixture jumps from ask 101 to 102 before this order is released.
          depCid = ctx.trade.market({ side: "BUY", amount: "0.03000", slippage_bps: 100 });
        }
      }
    } else if (ev.type === "OrderDenied") {
      ctx.log(`hist_bad_batch_denied reason=${ev.reason}`);
    }
  },
});
"#,
    )
    .unwrap();

    const T0: i64 = 1_704_083_260_000;
    let parquet_path = dir.path().join("hist_batch_deps.parquet");
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 50, "100.0", "101.0"),
            (T0 + 100, "100.0", "102.0"),
        ],
    );

    // 3a. Headless Backtest mode (`velo strat bt run`)
    let from_s = T0.to_string();
    let to_s = (T0 + 500).to_string();
    let bt_json = run_headless_backtest_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--strategy",
        strat_dir.join("hist_batch_deps").to_str().unwrap(),
    ]);
    assert_eq!(bt_json["status"], "completed", "{bt_json}");
    assert_eq!(
        bt_json["summary"]["fill_count"], 3,
        "Good batch (2 legs) + good follow-up (1 leg) = 3 fills; denied batch must NOT fill"
    );
    let bt_logs: Vec<&str> = bt_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_logs.contains(&"hist_good_batch has_cid=true"),
        "{bt_logs:?}"
    );
    assert!(bt_logs.contains(&"hist_good_dep_ok"), "{bt_logs:?}");
    assert!(
        bt_logs
            .iter()
            .any(|l| l.starts_with("hist_bad_batch_denied reason=")),
        "{bt_logs:?}"
    );
}

#[test]
fn e2e_backtest_settle_batches_from_real_risk_and_post_only_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // Strategy A: leg 1 is a crossing `alo` (post-only) limit order rejected by `SimulatedExchange`.
    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("hist_post_only_dep"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
let filled = 0;
let rejected = 0;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.01000" },
        { kind: "limit", side: "BUY", amount: "0.01000", price: "105", tif: "alo" },
      ],
    });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      filled++;
    } else if (ev.type === "OrderRejected" || ev.type === "OrderDenied") {
      rejected++;
    }
    if (filled + rejected === 2) {
      ctx.log(`post_only_batch filled=${filled} rejected=${rejected}`);
    }
  },
});
"#,
    )
    .unwrap();

    // Strategy B: batch notional ($10.05) exceeds `--max-order-notional 5` in `RiskGate`.
    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("hist_risk_denied_dep"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.10000" },
      ],
    });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderDenied" || ev.type === "OrderRejected") {
      ctx.log(`risk_batch_denied reason=${ev.reason}`);
    }
  },
});
"#,
    )
    .unwrap();

    const T0: i64 = 1_704_083_260_000;
    let parquet_path = dir.path().join("hist_real_settlement.parquet");
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 50, "100.0", "101.0"),
            (T0 + 100, "100.0", "102.0"),
            (T0 + 150, "100.0", "103.0"),
        ],
    );

    // Headless Backtest (`velo strat bt run`) Case A & Case B
    let from_s = T0.to_string();
    let to_s = (T0 + 500).to_string();
    let bt_po = run_headless_backtest_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--strategy",
        strat_dir.join("hist_post_only_dep").to_str().unwrap(),
    ]);
    assert_eq!(bt_po["status"], "completed", "{bt_po}");
    assert_eq!(bt_po["summary"]["fill_count"], 1, "{bt_po}");
    let bt_po_logs: Vec<&str> = bt_po["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_po_logs.contains(&"post_only_batch filled=1 rejected=1"),
        "headless backtest: {bt_po_logs:?}"
    );

    let bt_risk = run_headless_backtest_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--max-order-notional",
        "5",
        "--strategy",
        strat_dir.join("hist_risk_denied_dep").to_str().unwrap(),
    ]);
    assert_eq!(bt_risk["status"], "completed", "{bt_risk}");
    assert_eq!(bt_risk["summary"]["fill_count"], 0, "{bt_risk}");
    let bt_risk_logs: Vec<&str> = bt_risk["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_risk_logs
            .iter()
            .any(|l| l.starts_with("risk_batch_denied reason=")),
        "headless backtest: {bt_risk_logs:?}"
    );
}

#[test]
fn e2e_backtest_on_start_and_final_frame_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // 1. `on_start` submits a valid limit batch; once both legs fill on Frame 0, on_order_event
    //    submits a follow-up market order; final-frame trade stays buffered with zero phantom fills.
    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("hist_on_start_and_final"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let quotesSeen = 0;
let startFills = 0;
let depCid = "";
export default VeloStrategy({
  on_start(ctx) {
    ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "0.01000", price: "105" },
        { kind: "limit", side: "BUY", amount: "0.02000", price: "105" },
      ],
    });
  },
  on_quote(ctx, _quote) {
    quotesSeen += 1;
    // Emit an order on the 3rd (final) frame: must NOT phantom-fill!
    if (quotesSeen === 3) {
      ctx.trade.market({ side: "BUY", amount: "0.04000" });
      ctx.log("final_frame_submitted");
    }
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      if (ev.client_order_id === depCid) {
        ctx.log("on_start_dep_ok");
      } else {
        startFills++;
        if (startFills === 2) {
          ctx.log("on_start_batch filled=2");
          depCid = ctx.trade.market({ side: "BUY", amount: "0.03000" });
        }
      }
    }
  },
});
"#,
    )
    .unwrap();

    const T0: i64 = 1_704_083_260_000;
    let parquet_start_final = dir.path().join("hist_start_final.parquet");
    write_l2_parquet(
        &parquet_start_final,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 50, "100.0", "101.0"),
            (T0 + 100, "100.0", "102.0"),
        ],
    );

    // Headless Backtest (`velo strat bt run`) for `on_start` + final-frame isolation
    let from_s = T0.to_string();
    let to_s = (T0 + 500).to_string();
    let bt_json = run_headless_backtest_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_start_final.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--strategy",
        strat_dir.join("hist_on_start_and_final").to_str().unwrap(),
    ]);
    assert_eq!(bt_json["status"], "completed", "{bt_json}");
    assert_eq!(bt_json["summary"]["fill_count"], 3, "{bt_json}");
    assert_eq!(
        bt_json["summary"]["pending_unsubmitted_commands"], 1,
        "{bt_json}"
    );
    let bt_logs: Vec<&str> = bt_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(bt_logs.contains(&"on_start_batch filled=2"), "{bt_logs:?}");
    assert!(bt_logs.contains(&"on_start_dep_ok"), "{bt_logs:?}");
    assert!(bt_logs.contains(&"final_frame_submitted"), "{bt_logs:?}");
}

#[test]
fn e2e_consecutive_backtest_runs_release_final_frame_risk_reservations_and_settle_zero_frame_on_start()
 {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("final_frame_leak_check"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let n = 0;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    n += 1;
    if (n === 1) {
      ctx.trade.market({ side: "BUY", amount: "0.01000" });
    }
    if (n === 3) {
      ctx.trade.market({ side: "BUY", amount: "0.01400" });
      ctx.log("frame3_buffered");
    }
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      ctx.log("frame1_ok");
    }
  },
});
"#,
    )
    .unwrap();

    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("run2_fresh_open"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    ctx.trade.market({ side: "BUY", amount: "0.02000" });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      ctx.log("run2_open_ok");
    } else if (ev.type === "OrderDenied") {
      ctx.log(`run2_open_err ${ev.reason}`);
    }
  },
});
"#,
    )
    .unwrap();

    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("zero_frame_on_start"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "0.02000", price: "105" },
      ],
    });
    ctx.log("zero_start_buffered");
  },
  on_quote(_ctx, _quote) {},
  on_stop(ctx) {
    ctx.log("zero_stopped");
  },
});
"#,
    )
    .unwrap();

    const T0: i64 = 1_704_083_260_000;
    let parquet_path = dir.path().join("consecutive_and_zero.parquet");
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 50, "100.0", "101.0"),
            (T0 + 100, "100.0", "102.0"),
        ],
    );

    let from_s = T0.to_string();
    let to_s = (T0 + 500).to_string();
    let zfrom_s = (T0 + 10_000).to_string();
    let zto_s = (T0 + 20_000).to_string();
    let bt1 = run_headless_backtest_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--max-market-exposure",
        "2.5",
        "--strategy",
        strat_dir.join("final_frame_leak_check").to_str().unwrap(),
    ]);
    assert_eq!(bt1["status"], "completed", "{bt1}");
    assert_eq!(bt1["summary"]["fill_count"], 1, "{bt1}");
    assert_eq!(bt1["summary"]["pending_unsubmitted_commands"], 1, "{bt1}");

    let bt_zero = run_headless_backtest_json(&[
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &zfrom_s,
        "--to",
        &zto_s,
        "--balance",
        "10000",
        "--max-market-exposure",
        "2.5",
        "--strategy",
        strat_dir.join("zero_frame_on_start").to_str().unwrap(),
    ]);
    assert_eq!(bt_zero["status"], "completed", "{bt_zero}");
    assert_eq!(bt_zero["summary"]["fill_count"], 0, "{bt_zero}");
    let bt_zero_logs: Vec<&str> = bt_zero["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_zero_logs.contains(&"zero_start_buffered"),
        "{bt_zero_logs:?}"
    );
    assert!(bt_zero_logs.contains(&"zero_stopped"), "{bt_zero_logs:?}");

    let bt2 = run_cli_bt_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "10000",
        "--max-market-exposure",
        "2.5",
        "--strategy",
        strat_dir.join("run2_fresh_open").to_str().unwrap(),
    ]);
    assert_eq!(bt2["status"], "completed", "{bt2}");
    assert_eq!(bt2["summary"]["fill_count"], 1, "{bt2}");
}

#[test]
fn e2e_backtest_batch_ioc_partial_fill_reports_canceled_and_blocks_after() {
    const T0: i64 = 1_700_000_000_000;
    let dir = tempfile::TempDir::new().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir_all(&strat_dir).unwrap();

    // Strategy submits a 2.5 BTC IOC batch leg against a book with only 2.0 BTC ask depth:
    // 2.0 BTC fills (`OrderFilled`) and 0.5 BTC is canceled (`OrderCanceled`).
    velo_command::test_project::write_test_strategy_project(
        strat_dir.join("hist_ioc_partial_batch"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let sent = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (sent) return;
    sent = true;
    ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "2.50000", price: "105.0", tif: "ioc" },
      ],
    });
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      ctx.log(`ioc_filled=${ev.last_qty}`);
    } else if (ev.type === "OrderCanceled") {
      ctx.log("ioc_canceled");
    }
  },
});
"#,
    )
    .unwrap();

    let parquet_path = dir.path().join("ioc_partial_depth.parquet");
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 100, "100.0", "101.0"),
            (T0 + 200, "100.0", "101.5"),
        ],
    );

    let from_s = T0.to_string();
    let to_s = (T0 + 500).to_string();
    let bt_ioc = run_headless_backtest_json(&[
        "--funding-catalog",
        FUNDING_CATALOG,
        "--parquet",
        parquet_path.to_str().unwrap(),
        "--from",
        &from_s,
        "--to",
        &to_s,
        "--balance",
        "100000",
        "--strategy",
        strat_dir.join("hist_ioc_partial_batch").to_str().unwrap(),
    ]);
    assert_eq!(bt_ioc["status"], "completed", "{bt_ioc}");
    assert_eq!(bt_ioc["summary"]["fill_count"], 1, "{bt_ioc}");
    let bt_ioc_logs: Vec<&str> = bt_ioc["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_ioc_logs.iter().any(|l| l.starts_with("ioc_filled=2")),
        "headless backtest: {bt_ioc_logs:?}"
    );
    assert!(bt_ioc_logs.contains(&"ioc_canceled"), "{bt_ioc_logs:?}");
}

#[test]
fn e2e_differential_parity_headless_and_cli_results() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    let ind_dir = strat_dir.join("parity_comprehensive/indicators");
    fs::create_dir(&strat_dir).unwrap();
    fs::create_dir_all(&ind_dir).unwrap();

    fs::write(
        ind_dir.join("quote_seq.ts"),
        r#"
import { VeloIndicator } from "@velo/strategy-sdk";
export default VeloIndicator({
  input: "quote",
  create() {
    let seq = 0;
    return { update(q) { return { seq: ++seq, mid: (Number(q.bid_price) + Number(q.ask_price)) / 2 }; } };
  },
});
"#,
    )
    .unwrap();

    let comprehensive_strategy = r#"
import { Indicators, VeloStrategy } from "@velo/strategy-sdk";
import quoteSeq from "@velo/indicators/quote_seq";

let batchFills = 0;
export default VeloStrategy({
  indicators: {
    qseq: quoteSeq(),
    ema: Indicators.ema({ period: 2, input: "quote", priceType: "MID" }),
  },
  on_start(ctx) {
    ctx.log(`start:${ctx.query.instrument().instrument}`);
  },
  on_quote(ctx, quote) {
    const ind = ctx.indicators.qseq.read();
    const ema = ctx.indicators.ema.read();
    const cq = ctx.query.quote();
    const bal = ctx.query.balance();
    ctx.log(`q#${ind.seq}:${cq.bid_price}/${cq.ask_price}:ema=${ema ? ema.value.toFixed(2) : "na"}:${bal.base_currency}`);
    if (ind.seq === 1) {
      ctx.trade.batch({
        orders: [
          { kind: "market", side: "BUY", amount: "0.01000", slippage_bps: 100 },
          { kind: "limit", side: "BUY", amount: "0.01000", price: "105.0", tif: "gtc" },
        ],
      });
    }
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      const rep = ctx.query.order(ev.venue_order_id);
      ctx.log(`fill:${ev.order_side}:${ev.last_qty}@${ev.last_px}:${rep?.status}`);
      if (ev.order_side === "BUY") {
        batchFills++;
        if (batchFills === 2) {
          ctx.trade.limit({ side: "SELL", amount: "0.01000", price: "102.0", tif: "gtc" });
        }
      }
    }
  },
  on_position_event(ctx, ev) {
    ctx.log(`pos:${ev.type}`);
  },
  on_stop(ctx) {
    ctx.log("stop:done");
  },
});
"#;
    let strat_path = strat_dir.join("parity_comprehensive");
    velo_command::test_project::write_test_strategy_project(&strat_path, comprehensive_strategy)
        .unwrap();

    let parquet = dir.path().join("parity.parquet");
    write_l2_parquet(
        &parquet,
        &[
            (T0, "99.0", "100.0"),        // Frame 0: batch emitted
            (T0 + 50, "100.0", "101.0"), // Frame 1: batch fills (2 legs @ 101.0), after-limit emitted
            (T0 + 100, "102.5", "103.5"), // Frame 2: after-limit SELL fills @ 102.5
            (T0 + 150, "103.0", "104.0"), // Frame 3: trailing frame
        ],
    );

    // 1. Run via headless in-process V8 (`velo strat bt run --json`)
    let from_s = T0.to_string();
    let to_s = (T0 + 500).to_string();
    let in_proc = run_headless_backtest_json(&[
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
        "--strategy",
        strat_path.to_str().unwrap(),
    ]);
    assert_eq!(in_proc["status"], "completed", "{in_proc}");
    assert_eq!(in_proc["summary"]["frames"], 4, "{in_proc}");
    assert_eq!(in_proc["summary"]["fill_count"], 3, "{in_proc}");

    let cli = run_cli_bt_json(&[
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
        "--strategy",
        strat_path.to_str().unwrap(),
    ]);

    assert_eq!(in_proc["summary"], cli["summary"]);
    assert_eq!(
        in_proc["strategies"][0]["recent_logs"],
        cli["strategies"][0]["recent_logs"]
    );
    assert_eq!(in_proc["ledger"], cli["ledger"]);
    // 4. 0-frame `on_start` boundary differential parity (empty window outside dataset)
    let zero_strat_path = strat_dir.join("parity_zero");
    velo_command::test_project::write_test_strategy_project(
        &zero_strat_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start(ctx) {
    const cid = ctx.trade.limit({ side: "BUY", amount: "0.01000", price: "105.0", tif: "gtc" });
    ctx.log(`zero_start=${cid.length > 0}`);
  },
  on_stop(ctx) { ctx.log("zero_stop"); },
});
"#,
    )
    .unwrap();
    let zfrom_s = (T0 + 10_000).to_string();
    let zto_s = (T0 + 20_000).to_string();
    let in_proc_zero = run_headless_backtest_json(&[
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        &zfrom_s,
        "--to",
        &zto_s,
        "--balance",
        "10000",
        "--strategy",
        zero_strat_path.to_str().unwrap(),
    ]);

    let cli_zero = run_cli_bt_json(&[
        "--parquet",
        parquet.to_str().unwrap(),
        "--from",
        &zfrom_s,
        "--to",
        &zto_s,
        "--balance",
        "10000",
        "--strategy",
        zero_strat_path.to_str().unwrap(),
    ]);

    assert_eq!(
        in_proc_zero["strategies"][0]["recent_logs"],
        cli_zero["strategies"][0]["recent_logs"]
    );
    assert_eq!(
        cli_zero["strategies"][0]["recent_logs"],
        serde_json::json!(["zero_start=true", "zero_stop"])
    );
    assert_eq!(in_proc_zero["summary"]["frames"], 0);
    assert_eq!(in_proc_zero["summary"]["fill_count"], 0);
}

#[path = "phase4/multi_instrument.rs"]
mod multi_instrument;
