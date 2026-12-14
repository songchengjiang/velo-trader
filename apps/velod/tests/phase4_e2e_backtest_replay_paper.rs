//! Real end-to-end tests exercising `velod` + `velo` CLI + `velo-runner` child processes
//! across headless backtest (`velo-runner run` / `velo backtest run`), `--environment replay`,
//! and `--environment paper` (`LiveNode` + `add_simulated_exec_client`).

// Synthetic fundingHistory proves settlement before the short BTC windows.
const FUNDING_CATALOG: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../crates/replay/tests/fixtures/short-funding"
);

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
use nautilus_model::{
    enums::{OrderStatus, OrderType, TimeInForce},
    reports::{FillReport, OrderStatusReport},
    types::{Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use serde_json::Value;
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

fn velo_runner_bin() -> PathBuf {
    let runner_bin = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo-runner{}", std::env::consts::EXE_SUFFIX));
    assert!(
        runner_bin.is_file(),
        "build velo-runner before running phase4 e2e tests"
    );
    runner_bin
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

fn run_headless_backtest_json(args: &[&str]) -> Value {
    let out = background_command(velo_runner_bin())
        .arg("run")
        .args(args)
        .arg("--json")
        .output()
        .expect("spawn velo-runner run");
    assert!(
        out.status.success(),
        "velo-runner run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    serde_json::from_slice(&out.stdout).expect("valid JSON output from velo-runner run --json")
}

fn run_cli_bt_json(prefix: &str, args: &[&str]) -> Value {
    let out = background_command(velo_cli_bin())
        .args([prefix, "run"])
        .args(args)
        .arg("--json")
        .output()
        .expect("spawn velo backtest run");
    assert!(
        out.status.success(),
        "velo {prefix} run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    serde_json::from_slice(&out.stdout).expect("valid JSON output from velo backtest run --json")
}

struct E2eDaemon {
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
        if let Some(dir) = strategy_dir {
            cmd.env("VELO_STRATEGY_DIR", dir);
        }
        for &(k, v) in extra_env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn velod");
        let stdout = spawn_reader(child.stdout.take().unwrap());
        let stderr = spawn_reader(child.stderr.take().unwrap());
        let daemon = Self {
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

    fn cli_error(&self, expression: &str, code: &str) {
        let output = self.run_cli(expression);
        assert!(
            !output.status.success(),
            "CLI `{expression}` unexpectedly succeeded: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        let event = self.event("command_error");
        assert_eq!(event["error"]["code"], code, "{event}");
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
fn e2e_historical_input_rejects_invalid_parquet_without_replacing_valid_input() {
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

    let daemon = E2eDaemon::spawn(Environment::Replay, &[], None, &[]);
    let configure = |path: &Path| {
        format!(
            "replay input \"{}\" from 1000 to 1001 speed 1000",
            path.display()
        )
    };
    let (_, configured) = daemon.cli(&configure(&valid));
    daemon.cli_error(&configure(&invalid), "invalid_replay_input");
    daemon.cli_error(&configure(&wrong_schema), "invalid_replay_input");
    assert_eq!(configured["result"]["exchange"]["data"]["state"], "ready");
    let (_, status) = daemon.cli("replay status");
    assert_eq!(status["result"]["exchange"]["data"]["state"], "ready");
    daemon.cli("replay start");
    let deadline = Instant::now() + WAIT;
    loop {
        let (_, event) = daemon.cli("replay status");
        let status = &event["result"]["exchange"]["data"];
        if status["state"] != "running" {
            assert_eq!(status["state"], "completed", "{status}");
            assert_eq!(status["frames"], 1, "{status}");
            break;
        }
        assert!(Instant::now() < deadline, "replay did not finish");
        std::thread::sleep(Duration::from_millis(10));
    }
    daemon.cli(&configure(&valid));
    let (_, event) = daemon.cli("replay status");
    let status = &event["result"]["exchange"]["data"];
    assert_eq!(status["state"], "ready", "{status}");
    assert_eq!(status["frames"], 0, "{status}");
    daemon.stop();

    // Headless `velo-runner run` also rejects invalid and wrong-schema Parquet files cleanly.
    let noop_strat = dir.path().join("noop.ts");
    fs::write(&noop_strat, "export default { on_quote() {} };\n").unwrap();
    for bad in [&invalid, &wrong_schema] {
        let out = background_command(velo_runner_bin())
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
}

#[test]
fn e2e_backtest_zero_frame_strategy_stops_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let strat_path = dir.path().join("window_lifecycle.ts");
    fs::write(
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

    let bad_range = background_command(velo_runner_bin())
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
fn e2e_replay_zero_frame_strategy_stops_and_restarts() {
    check_zero_frame_strategy_lifecycle(Environment::Replay, "replay", " speed 1");
}

fn check_zero_frame_strategy_lifecycle(environment: Environment, verb: &str, suffix: &str) {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("window_lifecycle.ts"),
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

    let daemon = E2eDaemon::spawn(environment, &[], Some(dir.path()), &[]);
    let input = |from, to| {
        format!(
            "{verb} input \"{}\" from {from} to {to}{suffix}",
            parquet.display()
        )
    };
    daemon.cli_error(&input(1000, 999), "invalid_argument");

    let mut strategy_start = "strat start window_lifecycle for btc".to_owned();
    let mut previous_run_id = String::new();
    let mut previous_job_id = Value::Null;
    for (from, to, frames) in [
        (2000, 3000, 0),
        (1000, 1000, 0),
        (1000, 1000, 0),
        (1000, 1001, 1),
    ] {
        daemon.cli(&input(from, to));
        let (_, mounted) = daemon.cli(&strategy_start);
        let run_id = mounted["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap();
        assert_ne!(run_id, previous_run_id);
        let waiting = daemon.strategy_until(run_id, |run| run["state"] == "running");
        assert_eq!(waiting["quotes_processed"], 0, "{waiting}");

        let (_, started) = daemon.cli(&format!("{verb} start"));
        let job_id = &started["result"]["exchange"]["data"]["job_id"];
        assert!(job_id.is_u64(), "{started}");
        assert_ne!(*job_id, previous_job_id);
        let deadline = Instant::now() + WAIT;
        loop {
            let (_, event) = daemon.cli(&format!("{verb} status"));
            let status = &event["result"]["exchange"]["data"];
            assert_eq!(status["job_id"], *job_id, "{status}");
            if status["state"] != "running" {
                assert_eq!(status["state"], "completed", "{status}");
                assert_eq!(status["frames"], frames, "{status}");
                assert_eq!(status["error"], Value::Null, "{status}");
                break;
            }
            assert!(Instant::now() < deadline, "{verb} did not finish");
            std::thread::sleep(Duration::from_millis(10));
        }

        let run = daemon.strategy_until(run_id, |run| run["state"] == "stopped");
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
        strategy_start = format!("strat start {run_id}");
        previous_run_id = run_id.to_owned();
        previous_job_id = job_id.clone();
    }
    daemon.stop();
}

#[test]
fn e2e_historical_queries_reject_other_instruments() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("selectors.ts"),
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
      history: () => ctx.query.history("ETH"),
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
        "history: unknown_instrument",
        "fills: unknown_instrument",
    ]);

    let daemon = E2eDaemon::spawn(Environment::Replay, &[], Some(dir.path()), &[]);
    let (_, start) = daemon.cli("strat start selectors for btc");
    assert_eq!(
        start["result"]["exchange"]["data"][0]["recent_logs"], expected_logs,
        "replay: {start}",
    );
    daemon.cli("query orders for btc");
    daemon.cli_error("query orders for ETH", "unknown_instrument");
    daemon.stop();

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
        dir.path().join("selectors.ts").to_str().unwrap(),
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
    // - Same-ms strict next-frame fill: Frame 0 (ask 100.0) BUY fills on Frame 1 (same ms T0, ask 101.0!)
    // - Exit order from PositionOpened fills on Frame 2 (T0+1, bid 102.0)
    // - Final-frame (Frame 3, T0+2) BUY stays buffered and NEVER phantom-fills!
    let strat_path = strat_dir.join("bt_strict.ts");
    fs::write(
        &strat_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let seenQuotes = 0;

export default VeloStrategy({
  on_quote(ctx, quote) {
    seenQuotes++;
    ctx.log(`quote#${seenQuotes} ask=${quote.ask_price} bid=${quote.bid_price}`);
    if (seenQuotes === 1) {
      // Frame 0: must NOT fill at 100.0; must fill on Frame 1 (same ms!) at 101.0
      void ctx.trade.market({ side: "BUY", amount: "0.01000" });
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
    let json = run_cli_bt_json(
        "bt",
        &[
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
        ],
    );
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
        log_strs.contains(&"quote#1 ask=100.0 bid=99.0"),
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
        log_strs.contains(&"quote#4 ask=105.0 bid=104.0"),
        "Final frame must be delivered: {log_strs:?}"
    );
}

#[test]
fn e2e_historical_fill_queries_validate_time_ranges() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("fill_ranges.ts"),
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

    let daemon = E2eDaemon::spawn(Environment::Replay, &[], Some(dir.path()), &[]);
    let (_, start) = daemon.cli("strat start fill_ranges for btc");
    assert_eq!(
        start["result"]["exchange"]["data"][0]["recent_logs"], expected_logs,
        "replay: {start}",
    );
    daemon.stop();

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
        dir.path().join("fill_ranges.ts").to_str().unwrap(),
    ]);
    assert_eq!(json["status"], "completed", "{json}");
    assert_eq!(
        json["strategies"][0]["recent_logs"], expected_logs,
        "{json}"
    );
}

#[test]
fn e2e_replay_can_pause_and_stop_with_extremely_slow_speed() {
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("slow.parquet");
    write_l2_parquet(&parquet, &[(1001, "50000.0", "50001.0")]);
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], None, &[]);
    daemon.cli(&format!(
        "replay input \"{}\" from 1000 to 1002 speed 0.0000000000000000000000000001",
        parquet.display()
    ));
    daemon.cli("replay start");
    let (_, paused) = daemon.cli("replay pause");
    assert_eq!(paused["result"]["exchange"]["data"]["state"], "paused");
    assert_eq!(paused["result"]["exchange"]["data"]["frames"], 0);
    daemon.cli("replay resume");
    let (_, stopped) = daemon.cli("replay stop");
    assert_eq!(stopped["result"]["exchange"]["data"]["state"], "stopped");
    assert_eq!(stopped["result"]["exchange"]["data"]["frames"], 0);
    daemon.stop();
}

#[test]
fn e2e_replay_speed_pause_resume_and_interactive_manual_order() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("replay_manual.parquet");
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "50000.0", "50001.0"),
            (T0 + 500, "50010.0", "50011.0"),
            (T0 + 1000, "50020.0", "50021.0"),
        ],
    );

    let daemon = E2eDaemon::spawn(Environment::Replay, &[], None, &[]);
    daemon.cli("replay account balance 10000");
    daemon.cli(&format!(
        "replay input \"{}\" from {} to {} speed 1",
        parquet_path.display(),
        T0,
        T0 + 2000
    ));
    daemon.cli("replay start");

    // Wait until Frame 0 is processed so a fresh quote is active, then pause and insert interactive manual order
    let deadline = Instant::now() + WAIT;
    loop {
        let (_, st_ev) = daemon.cli("replay status");
        if st_ev["result"]["exchange"]["data"]["frames"]
            .as_u64()
            .is_some_and(|f| f >= 1)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "replay did not advance to Frame 0"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
    let (_, paused_ev) = daemon.cli("replay pause");
    assert_eq!(paused_ev["result"]["exchange"]["data"]["state"], "paused");

    daemon.cli_error("buy 0.01 for eth", "unknown_instrument");

    // Interactive manual market buy inserted via CLI during paused replay!
    let (_, buy_ev) = daemon.cli("buy 0.01 for btc");
    assert_eq!(buy_ev["simulated"], true);

    let (_, resumed_ev) = daemon.cli("replay resume");
    assert_eq!(resumed_ev["result"]["exchange"]["data"]["state"], "running");

    let finished = daemon.event("replay_finished");
    assert_eq!(finished["status"]["state"], "completed", "{finished}");
    assert_eq!(finished["status"]["frames"], 3, "{finished}");
    assert_eq!(finished["summary"]["fills_count"], 1, "{finished}");

    let (_, pos_ev) = daemon.cli("query positions");
    let positions = pos_ev["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(
        positions.len(),
        1,
        "Manual buy must hold open position: {positions:?}"
    );
    assert_eq!(positions[0]["quantity"], "0.01000");
    daemon.cli_error("query positions for eth", "unknown_instrument");

    daemon.stop();
}

#[test]
fn e2e_replay_can_cancel_using_the_venue_id_from_query_orders() {
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("cancel.parquet");
    write_l2_parquet(
        &parquet,
        &[
            (1000, "50000.0", "50001.0"),
            (3000, "50000.0", "50001.0"),
            (5000, "50000.0", "50001.0"),
        ],
    );
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], None, &[]);
    daemon.cli(&format!(
        "replay input \"{}\" from 1000 to 5001 speed 1",
        parquet.display()
    ));
    daemon.cli("replay start");
    let frame_deadline = Instant::now() + WAIT;
    loop {
        let (_, st_ev) = daemon.cli("replay status");
        if st_ev["result"]["exchange"]["data"]["frames"]
            .as_u64()
            .is_some_and(|f| f >= 1)
        {
            break;
        }
        assert!(
            Instant::now() < frame_deadline,
            "replay did not advance to Frame 0: {st_ev}"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
    daemon.cli("limit buy 0.01 at 49000 tif gtc for btc");

    let deadline = Instant::now() + WAIT;
    let venue_id = loop {
        let (_, event) = daemon.cli("query orders for btc");
        let order = &event["result"]["exchange"]["data"][0];
        if order["order_status"] == "ACCEPTED" {
            assert_ne!(order["venue_order_id"], order["client_order_id"], "{order}");
            break order["venue_order_id"].as_str().unwrap().to_owned();
        }
        assert!(Instant::now() < deadline, "order was not accepted: {event}");
        std::thread::sleep(Duration::from_millis(25));
    };
    let output = daemon.run_cli(&format!("cancel {venue_id} for btc"));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{stdout}\n{stderr}");
    assert!(stdout.contains("velo: incomplete"), "{stdout}");
    assert!(
        stdout.contains("UNKNOWN") && !stdout.contains("CANCELED"),
        "{stdout}"
    );
    assert!(stdout.contains("Replay cancel queued"), "{stdout}");
    assert!(
        stderr.contains("Some cancellations did not complete"),
        "{stderr}"
    );
    let receipt = daemon.event("command_result");
    let batch = &receipt["result"]["exchange"]["data"];
    assert_eq!(batch["canceled"], 0, "{receipt}");
    assert_eq!(batch["unknown"], 1, "{receipt}");
    assert_eq!(batch["items"][0]["order_id"], venue_id, "{receipt}");
    assert_eq!(batch["items"][0]["status"], "unknown", "{receipt}");
    let finished = daemon.event("replay_finished");
    assert_eq!(finished["status"]["state"], "completed", "{finished}");
    let (_, queried) = daemon.cli(&format!("query order {venue_id} for btc"));
    let order = &queried["result"]["exchange"]["data"];
    assert_eq!(order["order_status"], "CANCELED", "{queried}");
    daemon.stop();
}

#[test]
fn e2e_paper_close_all_for_instrument_preserves_other_positions() {
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        None,
        &[("VELO_PAPER_SIM", "1")],
    );

    daemon.cli("buy 0.02 for btc");
    daemon.cli("buy 0.1 for eth");
    let (_, before) = daemon.cli("query positions");
    let positions = before["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(positions.len(), 2, "{positions:?}");

    let (_, closed) = daemon.cli("close all for btc");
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

    daemon.cli("close all --account");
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

    daemon.cli("limit buy 0.02 at 49000 for btc");
    daemon.cli("limit buy 0.1 at 2900 for eth");
    let (_, canceled) = daemon.cli("cancel all for btc");
    let batch = &canceled["result"]["exchange"]["data"];
    assert_eq!(batch["canceled"], 1, "{batch}");
    assert_eq!(batch["items"][0]["status"], "canceled");

    let (_, open) = daemon.cli("query orders");
    let orders = open["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(orders.len(), 1, "{orders:?}");
    assert_eq!(orders[0]["instrument_id"], "ETH-USD-PERP.HYPERLIQUID");
    let order_id = orders[0]["venue_order_id"].as_str().unwrap();
    let (_, cancel) = daemon.cli(&format!("cancel {order_id} for eth"));
    assert_eq!(cancel["result"]["exchange"]["kind"], "cancel", "{cancel}");
    assert_eq!(cancel["result"]["exchange"]["data"]["order_id"], order_id);
    let (_, order) = daemon.cli(&format!("query order {order_id} for eth"));
    assert_eq!(
        order["result"]["exchange"]["data"]["order_status"], "CANCELED",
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
    let request = Request {
        expression: "limit buy 0.001 at 49000 for btc".to_owned(),
        instrument: None,
        workdir: None,
    };
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        for index in 0..count {
            if index > 0 && index % 100 == 0 {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let mut stream = connect(&endpoint).await.unwrap();
            write_frame(&mut stream, &request).await.unwrap();
            let reply: Reply = read_frame(&mut stream).await.unwrap().unwrap();
            assert!(matches!(&reply, Reply::CommandResult { result, .. } if matches!(&result.exchange, Some(ExchangeResult::Order(report)) if report.order_status == nautilus_model::enums::OrderStatus::Accepted)), "order {index} was not accepted: {reply:?}");
            daemon.event("command_result");
        }
    });

    let (output, canceled) = daemon.cli("cancel all for btc");
    let batch = &canceled["result"]["exchange"]["data"];
    assert_eq!(batch["canceled"], count, "{batch}");
    for outcome in ["rejected", "unknown", "not_sent"] {
        assert_eq!(batch[outcome], 0, "{batch}");
    }
    assert_eq!(batch["items"].as_array().unwrap().len(), 100);
    assert_eq!(batch["omitted"], count - 100);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Omitted"));
    let (_, open) = daemon.cli("query orders for btc");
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
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        let diagnostic = format!("unsupported_query: Unsupported query target {target:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains(&diagnostic));
        assert_eq!(
            daemon.event("command_error")["error"]["code"],
            "unsupported_query"
        );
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
    let quote: nautilus_model::data::QuoteTick =
        serde_json::from_value(quote["result"]["quote"].clone()).unwrap();
    assert_eq!(quote.bid_price, Price::from("50000.0"));
    assert_eq!(quote.ask_price, Price::from("50001.0"));
    assert_eq!(quote.bid_size, Quantity::from("2.00000"));
    assert_eq!(quote.ask_size, Quantity::from("2.00000"));

    let mut order_ids = Vec::new();
    for (limit, status, filled) in [
        (50000, OrderStatus::Canceled, "0.00000"),
        (50010, OrderStatus::Filled, "0.00100"),
    ] {
        let (output, event) = daemon.cli(&format!("limit buy 0.001 at {limit} tif ioc for BTC"));
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("Order Receipt") && stdout.contains("ACCEPTED"),
            "{stdout}"
        );
        let receipt: OrderStatusReport =
            serde_json::from_value(event["result"]["exchange"]["data"].clone()).unwrap();
        assert_eq!(receipt.order_status, OrderStatus::Accepted);
        assert_eq!(receipt.time_in_force, TimeInForce::Ioc);
        assert_eq!(receipt.quantity, Quantity::from("0.00100"));
        assert!(receipt.filled_qty.is_zero());

        let (output, event) = daemon.cli(&format!("query order {}", receipt.venue_order_id));
        assert!(String::from_utf8_lossy(&output.stdout).contains("Order Status"));
        let latest: OrderStatusReport =
            serde_json::from_value(event["result"]["exchange"]["data"].clone()).unwrap();
        assert_eq!(latest.venue_order_id, receipt.venue_order_id);
        assert_eq!(latest.client_order_id, receipt.client_order_id);
        assert_eq!(latest.order_status, status);
        assert_eq!(latest.quantity, receipt.quantity);
        assert_eq!(latest.filled_qty, Quantity::from(filled));
        order_ids.push(receipt.venue_order_id);
    }

    let (output, open) = daemon.cli("query orders");
    assert!(String::from_utf8_lossy(&output.stdout).contains("No open orders"));
    assert_eq!(open["result"]["exchange"]["data"], serde_json::json!([]));
    let (_, fills) = daemon.cli("query fills");
    let fills: Vec<FillReport> =
        serde_json::from_value(fills["result"]["exchange"]["data"].clone()).unwrap();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].venue_order_id, order_ids[1]);
    assert_eq!(fills[0].last_qty, Quantity::from("0.00100"));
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
    let (_, first) = daemon.cli("buy 5 for eth");
    let first = &first["result"]["exchange"]["data"];
    assert_eq!(first["order_status"], "FILLED", "{first}");
    assert_eq!(first["filled_qty"], "5.0000", "{first}");

    let endpoint = Endpoint::with_namespace(Environment::Paper, &daemon.namespace).unwrap();
    let (output, canceled) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let query = async |expression: &str| {
                let mut stream = connect(&endpoint).await.unwrap();
                let request = Request {
                    expression: expression.to_owned(),
                    instrument: None,
                    workdir: None,
                };
                write_frame(&mut stream, &request).await.unwrap();
                let reply: Reply = read_frame(&mut stream).await.unwrap().unwrap();
                let Reply::CommandResult {
                    simulated: true,
                    result,
                } = reply
                else {
                    panic!("expected a Paper query result: {reply:?}");
                };
                result.exchange.unwrap()
            };
            let mut cli = tokio::process::Command::from(daemon.cli_command(&["buy 0.01 for eth"]));
            let observe = async {
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        let ExchangeResult::OrderHistory(orders) =
                            query("query history for eth").await
                        else {
                            panic!("expected order history");
                        };
                        if let Some(canceled) = orders.into_iter().find(|order| {
                            order.quantity == Quantity::from("0.0100")
                                && order.order_status == OrderStatus::Canceled
                        }) {
                            break canceled;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("second IPC connection did not see the terminal IOC order")
            };
            let (output, canceled) = tokio::join!(cli.output(), observe);
            let ExchangeResult::Positions(positions) = query("query positions for eth").await
            else {
                panic!("expected Paper positions");
            };
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].quantity, Quantity::from("5.0000"));
            (output.unwrap(), canceled)
        });

    assert_eq!(canceled.filled_qty, Quantity::from("0.0000"));
    assert_eq!(canceled.order_type, OrderType::Market);
    assert_eq!(canceled.time_in_force, TimeInForce::Ioc);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        let daemon_error = if stderr.contains("did not reply") {
            Some(daemon.event("command_error"))
        } else {
            None
        };
        panic!(
            "known canceled order returned a CLI error: {canceled:?}; stdout={stdout}; stderr={stderr}; daemon={daemon_error:?}"
        );
    }
    assert!(
        stdout.contains("Order Receipt") && stdout.contains("CANCELED"),
        "{stdout}"
    );
    let receipt = loop {
        let event = daemon.event("command_result");
        if event["result"]["exchange"]["kind"] == "order" {
            break event;
        }
    };
    let report = &receipt["result"]["exchange"]["data"];
    assert_eq!(receipt["simulated"], true, "{receipt}");
    assert_eq!(
        report["client_order_id"],
        canceled.client_order_id.unwrap().as_str(),
        "{report}"
    );
    assert_eq!(
        report["venue_order_id"],
        canceled.venue_order_id.as_str(),
        "{report}"
    );
    assert_eq!(report["order_status"], "CANCELED", "{report}");
    assert_eq!(report["quantity"], "0.0100", "{report}");
    assert_eq!(report["filled_qty"], "0.0000", "{report}");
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
    let (_, placed) = daemon.cli("limit buy 6 at 3001 tif gtc for eth");
    let order_id = placed["result"]["exchange"]["data"]["venue_order_id"]
        .as_str()
        .unwrap();
    let query = format!("query order {order_id} for eth");
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let (_, readback) = daemon.cli(&query);
        let order = &readback["result"]["exchange"]["data"];
        if order["order_status"] == "FILLED" {
            assert_eq!(order["filled_qty"], "6.0000", "{order}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Manual order never received a fresh quote: {order}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let (_, fills) = daemon.cli("query fills for eth");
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
    fs::write(
        dir.path().join("consume_ask.ts"),
        r#"
export default {
  on_start(ctx) {
    void ctx.trade.market({ side: "BUY", amount: "5" }).then((reply) => {
      const order = reply.exchange?.data;
      ctx.log(`initial status=${order?.order_status} filled=${order?.filled_qty}`);
    });
  },
};
"#,
    )
    .unwrap();
    fs::write(
        dir.path().join("follow_up.ts"),
        r#"
export default {
  on_start(ctx) {
    const buy = ctx.trade.market({ side: "BUY", amount: "0.01" });
    void buy.then((reply) => {
      const order = reply.exchange?.data;
      ctx.log(`follow_up status=${order?.order_status} filled=${order?.filled_qty}`);
    });
    void ctx.trade.limit({ side: "BUY", amount: "0.02", price: "3001", tif: "gtc", after: buy })
      .then((reply) => ctx.log(`dependent_order=${reply.exchange?.data?.venue_order_id}`))
      .catch((err) => ctx.log(`dependent_error=${err?.code}`));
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
    let (_, first) = daemon.cli("strat start consume_ask for eth");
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
    let (_, second) = daemon.cli("strat start follow_up for eth");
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
        let (_, readback) = daemon.cli(&format!("query order {order_id} for eth"));
        let order = &readback["result"]["exchange"]["data"];
        if order["order_status"] == "FILLED" {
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
    for (amendment, price, total, remaining) in [
        ("size 9", "3001.00", "14.0000", "9.0000"),
        ("at 2900 size 9", "2900.00", "14.0000", "9.0000"),
        ("at 2900", "2900.00", "15.0000", "10.0000"),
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
        let (_, submitted) = daemon.cli("limit buy 15 at 3001 tif gtc for eth");
        let order_id = submitted["result"]["exchange"]["data"]["venue_order_id"]
            .as_str()
            .unwrap();
        let query = format!("query order {order_id} for eth");
        let (_, before) = daemon.cli(&query);
        assert_eq!(
            before["result"]["exchange"]["data"]["filled_qty"], "5.0000",
            "{before}"
        );

        let command = format!("amend {order_id} {amendment} for eth");
        let (receipt, amended) = daemon.cli(&command);
        let receipt = String::from_utf8(receipt.stdout).unwrap();
        assert!(receipt.contains(&format!(" | {command}")), "{receipt}");
        assert_eq!(amended["simulated"], true, "{amended}");
        let (output, after) = daemon.cli(&query);
        let order = &after["result"]["exchange"]["data"];
        assert_eq!(order["venue_order_id"], order_id, "{order}");
        assert_eq!(order["order_status"], "PARTIALLY_FILLED", "{order}");
        assert_eq!(order["price"], price, "{order}");
        assert_eq!(order["quantity"], total, "{order}");
        assert_eq!(order["filled_qty"], "5.0000", "{order}");
        let output = String::from_utf8(output.stdout).unwrap();
        assert!(
            output
                .lines()
                .any(|row| row.split_once('|').is_some_and(|(field, value)| {
                    field.trim() == "Remaining Quantity" && value.trim() == remaining
                })),
            "{output}"
        );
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

    let (_, submitted) = daemon.cli("limit buy 6 at 2900 tif gtc for eth");
    let order_id = submitted["result"]["exchange"]["data"]["venue_order_id"]
        .as_str()
        .unwrap();
    let query = format!("query order {order_id} for eth");
    let (_, before) = daemon.cli(&query);
    assert_eq!(
        before["result"]["exchange"]["data"]["filled_qty"], "0.0000",
        "{before}"
    );

    let (_, competing) = daemon.cli("limit buy 4 at 2900 tif gtc for eth");
    let competing_id = competing["result"]["exchange"]["data"]["venue_order_id"]
        .as_str()
        .unwrap();
    let competing_query = format!("query order {competing_id} for eth");

    daemon.cli(&format!("amend {order_id} at 3001 for eth"));
    let (_, after_amend) = daemon.cli(&query);
    let order = &after_amend["result"]["exchange"]["data"];
    assert_eq!(order["price"], "3001.00", "{order}");
    assert_eq!(order["order_status"], "PARTIALLY_FILLED", "{order}");
    assert_eq!(order["filled_qty"], "5.0000", "{order}");

    daemon.cli(&format!("amend {competing_id} at 3001 for eth"));
    let (_, after_competing_amend) = daemon.cli(&competing_query);
    let competing = &after_competing_amend["result"]["exchange"]["data"];
    assert_eq!(competing["price"], "3001.00", "{competing}");
    assert_eq!(competing["filled_qty"], "0.0000", "{competing}");

    // Submitting another order also reads the cached quote without replenishing it.
    daemon.cli("limit buy 1 at 2900 tif gtc for eth");
    daemon.cli("limit buy 1 at 50001 tif gtc for btc");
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

    fs::write(
        strat_dir.join("paper_trader.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let placed = false;

export default VeloStrategy({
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

    // 2. Place a manual market buy through VeloManualDesk -> Nautilus SimulatedExchange
    let (_, manual_ev) = daemon.cli("buy 0.02 for btc");
    assert_eq!(manual_ev["simulated"], true);

    // 3. Dynamically attach real TS strategy via Controller::create_strategy(VeloStrategyBridge::new_live)
    let started = Instant::now();
    let (_, start_ev) = daemon.cli("strat start paper_trader for btc");
    let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let run = daemon.strategy_until(&run_id, |r| {
        r["recent_logs"]
            .as_array()
            .is_some_and(|logs| logs.iter().any(|l| l == "paper_pos PositionOpened"))
    });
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

    fs::write(
        strat_dir.join("batch_trader.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let placed = false;

export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (!placed) {
      placed = true;
      void ctx.trade
        .batch({
          orders: [
            { kind: "market", side: "BUY", amount: "0.01000" },
            { kind: "market", side: "BUY", amount: "0.02000" },
          ],
        })
        .then((reply) => {
          const ex = reply.exchange;
          ctx.log(
            `batch_reply kind=${ex?.kind} accepted=${ex?.data?.accepted} filled=${ex?.data?.filled} total=${ex?.data?.orders?.length}`,
          );
        })
        .catch((err) => {
          ctx.log(`batch_err ${String(err)}`);
        });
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
    let (_, start_ev) = daemon.cli("strat start batch_trader for btc");
    let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let run = daemon.strategy_until(&run_id, |r| {
        r["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .any(|l| l == "batch_reply kind=order_batch accepted=0 filled=2 total=2")
                && logs
                    .iter()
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
        logs.contains(&"batch_reply kind=order_batch accepted=0 filled=2 total=2"),
        "Expected structured order_batch reply in TS strategy: {logs:?}"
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

    // 2. Headless `velo-runner run` with the exact same TS strategy (`ctx.trade.batch(...)`)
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
        strat_dir.join("batch_trader.ts").to_str().unwrap(),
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
        bt_logs.contains(&"batch_reply kind=order_batch accepted=0 filled=2 total=2"),
        "Historical BacktestEngine batch Promise must return real simulated order_batch outcome: {bt_logs:?}"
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

    // 1. Paper LiveNode: partial batch rejection MUST block dependent `after` order!
    fs::write(
        strat_dir.join("paper_partial_dep.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    const batch = ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.01000" },
        // Post-only (alo) buy above ask (within +500 bps price guard) is rejected by SimulatedExecutionClient -> partial batch failure!
        { kind: "limit", side: "BUY", amount: "0.01000", price: "50100", tif: "alo" },
      ],
    });
    batch.then((reply) => {
      const d = reply.exchange?.data;
      ctx.log(`paper_batch filled=${d?.filled} rejected=${d?.rejected}`);
    });
    ctx.trade
      .market({ side: "BUY", amount: "0.05000", after: batch })
      .then(() => ctx.log("paper_dep_unexpected_ok"))
      .catch((err) => ctx.log(`paper_dep_blocked code=${err?.code}`));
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
    let (_, ps_start) = paper_sim.cli("strat start paper_partial_dep for btc");
    let ps_run_id = ps_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let ps_run = paper_sim.strategy_until(&ps_run_id, |r| {
        r["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .any(|l| l == "paper_dep_blocked code=trade_dependency_failed")
        })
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
    assert!(
        !ps_logs.contains(&"paper_dep_unexpected_ok"),
        "Dependent order must NOT execute after partial batch rejection: {ps_logs:?}"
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
    //    batch containing market legs must succeed using the deterministic fixture quote!
    fs::write(
        strat_dir.join("offline_paper_batch_mkt.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    ctx.trade
      .batch({
        orders: [
          { kind: "market", side: "BUY", amount: "0.010" },
          { kind: "market", side: "SELL", amount: "100$" },
        ],
      })
      .then((reply) => {
        const ex = reply.exchange;
        ctx.log(`offline_paper_ok kind=${ex?.kind} accepted=${ex?.data?.accepted} total=${ex?.data?.orders?.length}`);
      })
      .catch((err) => ctx.log(`offline_paper_err ${err?.code}:${err?.message}`));
  },
});
"#,
    )
    .unwrap();

    let paper_offline = E2eDaemon::spawn(Environment::Paper, &["--offline"], Some(&strat_dir), &[]);
    let (_, po_start) = paper_offline.cli("strat start offline_paper_batch_mkt for btc");
    let po_run_id = po_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let po_run = paper_offline.strategy_until(&po_run_id, |r| {
        r["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .any(|l| l == "offline_paper_ok kind=order_batch accepted=2 total=2")
        })
    });
    let po_logs: Vec<&str> = po_run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        po_logs.contains(&"offline_paper_ok kind=order_batch accepted=2 total=2"),
        "Default offline Paper batch market legs must succeed: {po_logs:?}"
    );
    paper_offline.cli(&format!("strat stop {po_run_id}"));
    paper_offline.stop();

    // 3. Backtest AND Replay: batch Promise returns `order_batch` details AND `after` dependencies
    //    are strictly enforced (succeeding prerequisite runs dependent; failing prerequisite blocks it).
    fs::write(
        strat_dir.join("hist_batch_deps.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;

    const goodBatch = ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.01000" },
        { kind: "market", side: "BUY", amount: "0.02000" },
      ],
    });
    goodBatch.then((reply) => {
      const ex = reply.exchange;
      const firstCid = ex?.data?.orders?.[0]?.client_order_id || "";
      ctx.log(`hist_good_batch kind=${ex?.kind} filled=${ex?.data?.filled} accepted=${ex?.data?.accepted} has_cid=${firstCid.length > 0}`);
    });
    ctx.trade
      .market({ side: "BUY", amount: "0.03000", after: goodBatch })
      .then(() => ctx.log("hist_good_dep_ok"))
      .catch((err) => ctx.log(`hist_good_dep_err ${err?.code}`));

    // Failing prerequisite batch (invalid price "0") must cancel dependent `after` order!
    const badBatch = ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "0.01000", price: "0" },
      ],
    });
    badBatch.catch((err) => ctx.log(`hist_bad_batch_err ${err?.code}`));
    ctx.trade
      .market({ side: "BUY", amount: "0.04000", after: badBatch })
      .then(() => ctx.log("hist_bad_dep_unexpected_ok"))
      .catch((err) => ctx.log(`hist_bad_dep_blocked code=${err?.code}`));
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

    // 3a. Headless Backtest mode (`velo-runner run`)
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
        strat_dir.join("hist_batch_deps.ts").to_str().unwrap(),
    ]);
    assert_eq!(bt_json["status"], "completed", "{bt_json}");
    assert_eq!(
        bt_json["summary"]["fill_count"], 3,
        "Good batch (2 legs) + good dependent (1 leg) = 3 fills; blocked dependent must NOT fill"
    );
    let bt_logs: Vec<&str> = bt_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_logs.contains(&"hist_good_batch kind=order_batch filled=2 accepted=0 has_cid=true"),
        "Backtest batch Promise must include real order_batch receipt: {bt_logs:?}"
    );
    assert!(bt_logs.contains(&"hist_good_dep_ok"), "{bt_logs:?}");
    assert!(
        bt_logs.contains(&"hist_bad_dep_blocked code=trade_dependency_failed"),
        "{bt_logs:?}"
    );
    assert!(
        !bt_logs.contains(&"hist_bad_dep_unexpected_ok"),
        "{bt_logs:?}"
    );

    // 3b. Replay mode
    let rp = E2eDaemon::spawn(Environment::Replay, &[], Some(&strat_dir), &[]);
    rp.cli("replay account balance 10000");
    rp.cli(&format!(
        "replay input \"{}\" from {} to {} speed 10",
        parquet_path.display(),
        T0,
        T0 + 500
    ));
    let (_, rp_start) = rp.cli("strat start hist_batch_deps for btc");
    let rp_run_id = rp_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    rp.cli("replay start");
    let rp_done = rp.event("replay_finished");
    assert_eq!(rp_done["status"]["state"], "completed", "{rp_done}");
    assert_eq!(
        rp_done["summary"]["fills_count"], 3,
        "Replay must also fill only 3 orders (2 good batch + 1 good dependent)"
    );
    let rp_run = rp.strategy_until(&rp_run_id, |r| {
        r["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .any(|l| l == "hist_bad_dep_blocked code=trade_dependency_failed")
        })
    });
    let rp_logs: Vec<&str> = rp_run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        rp_logs.contains(&"hist_good_batch kind=order_batch filled=2 accepted=0 has_cid=true"),
        "Replay batch Promise must include real order_batch receipt: {rp_logs:?}"
    );
    assert!(rp_logs.contains(&"hist_good_dep_ok"), "{rp_logs:?}");
    assert!(
        rp_logs.contains(&"hist_bad_dep_blocked code=trade_dependency_failed"),
        "{rp_logs:?}"
    );
    assert!(
        !rp_logs.contains(&"hist_bad_dep_unexpected_ok"),
        "{rp_logs:?}"
    );
    rp.stop();
}

#[test]
fn e2e_backtest_and_replay_settle_batches_from_real_risk_and_post_only_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // Strategy A: Planning succeeds, but leg 1 is a crossing `alo` (post-only) limit order
    // rejected by `SimulatedExchange` -> receipt MUST report rejected=1 (not accepted) and
    // dependent `after` order MUST be blocked!
    fs::write(
        strat_dir.join("hist_post_only_dep.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    const batch = ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.01000" },
        { kind: "limit", side: "BUY", amount: "0.01000", price: "105", tif: "alo" },
      ],
    });
    batch
      .then((reply) => {
        const d = reply.exchange?.data;
        ctx.log(`post_only_batch accepted=${d?.accepted} filled=${d?.filled} rejected=${d?.rejected}`);
      })
      .catch((err) => ctx.log(`post_only_batch_err ${err?.code}`));
    ctx.trade
      .market({ side: "BUY", amount: "0.05000", after: batch })
      .then(() => ctx.log("post_only_dep_unexpected_ok"))
      .catch((err) => ctx.log(`post_only_dep_blocked code=${err?.code}`));
  },
});
"#,
    )
    .unwrap();

    // Strategy B: Planning succeeds, but batch notional ($10.05) exceeds `--max-order-notional 5`
    // in `RiskAdmissionGate` -> batch Promise MUST reject (not resolve accepted) and tiny
    // dependent `after` order ($1.00, which would pass risk alone) MUST be blocked!
    fs::write(
        strat_dir.join("hist_risk_denied_dep.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    const batch = ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.10000" },
      ],
    });
    batch
      .then(() => ctx.log("risk_batch_unexpected_ok"))
      .catch((err) => ctx.log(`risk_batch_denied code=${err?.code}`));
    ctx.trade
      .market({ side: "BUY", amount: "0.01000", after: batch })
      .then(() => ctx.log("risk_dep_unexpected_ok"))
      .catch((err) => ctx.log(`risk_dep_blocked code=${err?.code}`));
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

    // Headless Backtest (`velo-runner run`) Case A & Case B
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
        strat_dir.join("hist_post_only_dep.ts").to_str().unwrap(),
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
        bt_po_logs.contains(&"post_only_batch accepted=0 filled=1 rejected=1"),
        "headless backtest: {bt_po_logs:?}"
    );
    assert!(
        bt_po_logs.contains(&"post_only_dep_blocked code=trade_dependency_failed"),
        "headless backtest: {bt_po_logs:?}"
    );
    assert!(!bt_po_logs.contains(&"post_only_dep_unexpected_ok"));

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
        strat_dir.join("hist_risk_denied_dep.ts").to_str().unwrap(),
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
            .any(|l| l.starts_with("risk_batch_denied code=")),
        "headless backtest: {bt_risk_logs:?}"
    );
    assert!(bt_risk_logs.contains(&"risk_dep_blocked code=trade_dependency_failed"));
    assert!(!bt_risk_logs.contains(&"risk_batch_unexpected_ok"));
    assert!(!bt_risk_logs.contains(&"risk_dep_unexpected_ok"));

    {
        let (env, prefix, done_event, extra_input) = (
            Environment::Replay,
            "replay",
            "replay_finished",
            " speed 10",
        );
        // Case A: post-only rejection in SimulatedExchange
        let d_po = E2eDaemon::spawn(env, &[], Some(&strat_dir), &[]);
        d_po.cli(&format!("{prefix} account balance 10000"));
        d_po.cli(&format!(
            "{prefix} input \"{}\" from {} to {}{extra_input}",
            parquet_path.display(),
            T0,
            T0 + 500
        ));
        let (_, start_po) = d_po.cli("strat start hist_post_only_dep for btc");
        let run_id_po = start_po["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        d_po.cli(&format!("{prefix} start"));
        let done_po = d_po.event(done_event);
        assert_eq!(done_po["status"]["state"], "completed", "{done_po}");
        assert_eq!(
            done_po["summary"]["fills_count"], 1,
            "{prefix}: only leg 0 (market) may fill; crossing post-only rejected & dependent blocked"
        );
        let run_po = d_po.strategy_until(&run_id_po, |r| {
            r["recent_logs"].as_array().is_some_and(|logs| {
                logs.iter()
                    .any(|l| l == "post_only_dep_blocked code=trade_dependency_failed")
            })
        });
        let logs_po: Vec<&str> = run_po["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            logs_po.contains(&"post_only_batch accepted=0 filled=1 rejected=1"),
            "{prefix}: batch receipt must reflect actual post-only rejection: {logs_po:?}"
        );
        assert!(
            !logs_po.contains(&"post_only_dep_unexpected_ok"),
            "{prefix}: dependent order must not run after post-only batch rejection: {logs_po:?}"
        );
        d_po.stop();

        // Case B: RiskAdmissionGate denial (`--max-order-notional 5`)
        let d_risk = E2eDaemon::spawn(env, &["--max-order-notional", "5"], Some(&strat_dir), &[]);
        d_risk.cli(&format!("{prefix} account balance 10000"));
        d_risk.cli(&format!(
            "{prefix} input \"{}\" from {} to {}{extra_input}",
            parquet_path.display(),
            T0,
            T0 + 500
        ));
        let (_, start_risk) = d_risk.cli("strat start hist_risk_denied_dep for btc");
        let run_id_risk = start_risk["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        d_risk.cli(&format!("{prefix} start"));
        let done_risk = d_risk.event(done_event);
        assert_eq!(done_risk["status"]["state"], "completed", "{done_risk}");
        assert_eq!(
            done_risk["summary"]["fills_count"], 0,
            "{prefix}: risk-denied batch AND its dependent order must produce 0 fills"
        );
        let run_risk = d_risk.strategy_until(&run_id_risk, |r| {
            r["recent_logs"].as_array().is_some_and(|logs| {
                logs.iter()
                    .any(|l| l == "risk_dep_blocked code=trade_dependency_failed")
            })
        });
        let logs_risk: Vec<&str> = run_risk["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            logs_risk
                .iter()
                .any(|l| l.starts_with("risk_batch_denied code=")),
            "{prefix}: risk-denied batch Promise must reject: {logs_risk:?}"
        );
        assert!(
            !logs_risk.contains(&"risk_batch_unexpected_ok"),
            "{prefix}: risk-denied batch must NOT resolve accepted: {logs_risk:?}"
        );
        assert!(
            !logs_risk.contains(&"risk_dep_unexpected_ok"),
            "{prefix}: dependent order must NOT execute after risk-denied batch: {logs_risk:?}"
        );
        d_risk.stop();
    }
}

#[test]
fn e2e_backtest_and_replay_on_start_pause_resume_and_final_frame_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // 1. `on_start` submits a valid limit batch + `after` dependent order:
    //    startup commands must execute on Frame 0 (first executable frame) and settle cleanly,
    //    AND on the final frame a newly emitted unsubmitted batch + `after` dep must receive
    //    explicit failure errors when the historical run ends!
    fs::write(
        strat_dir.join("hist_on_start_and_final.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let quotesSeen = 0;
export default VeloStrategy({
  on_start(ctx) {
    const startBatch = ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "0.01000", price: "105" },
        { kind: "limit", side: "BUY", amount: "0.02000", price: "105" },
      ],
    });
    startBatch
      .then((reply) => {
        const d = reply.exchange?.data;
        ctx.log(`on_start_batch filled=${d?.filled} accepted=${d?.accepted}`);
      })
      .catch((err) => ctx.log(`on_start_batch_err ${err?.code}`));
    ctx.trade
      .market({ side: "BUY", amount: "0.03000", after: startBatch })
      .then(() => ctx.log("on_start_dep_ok"))
      .catch((err) => ctx.log(`on_start_dep_err ${err?.code}`));
  },
  on_quote(ctx, _quote) {
    quotesSeen += 1;
    // Emit an order batch + dependent order on the 3rd (final) frame: must NOT phantom-fill,
    // and MUST receive explicit failure errors at run finish!
    if (quotesSeen === 3) {
      const finalBatch = ctx.trade.batch({
        orders: [
          { kind: "market", side: "BUY", amount: "0.04000" },
        ],
      });
      finalBatch
        .then(() => ctx.log("final_batch_unexpected_ok"))
        .catch((err) => ctx.log(`final_batch_failed code=${err?.code}`));
      ctx.trade
        .market({ side: "BUY", amount: "0.05000", after: finalBatch })
        .then(() => ctx.log("final_dep_unexpected_ok"))
        .catch((err) => ctx.log(`final_dep_failed code=${err?.code}`));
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

    // Headless Backtest (`velo-runner run`) for `on_start` + final-frame settlement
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
        strat_dir
            .join("hist_on_start_and_final.ts")
            .to_str()
            .unwrap(),
    ]);
    assert_eq!(bt_json["status"], "completed", "{bt_json}");
    assert_eq!(bt_json["summary"]["fill_count"], 3, "{bt_json}");
    let bt_logs: Vec<&str> = bt_json["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        bt_logs.contains(&"on_start_batch filled=2 accepted=0"),
        "{bt_logs:?}"
    );
    assert!(bt_logs.contains(&"on_start_dep_ok"), "{bt_logs:?}");
    assert!(
        bt_logs.contains(&"final_batch_failed code=backtest_ended_unsubmitted"),
        "{bt_logs:?}"
    );
    assert!(
        bt_logs.contains(&"final_dep_failed code=trade_dependency_failed"),
        "{bt_logs:?}"
    );
    assert!(!bt_logs.contains(&"final_batch_unexpected_ok"));
    assert!(!bt_logs.contains(&"final_dep_unexpected_ok"));

    {
        let (env, prefix, done_event, extra_input) = (
            Environment::Replay,
            "replay",
            "replay_finished",
            " speed 10",
        );
        let d = E2eDaemon::spawn(env, &[], Some(&strat_dir), &[]);
        d.cli(&format!("{prefix} account balance 10000"));
        d.cli(&format!(
            "{prefix} input \"{}\" from {} to {}{extra_input}",
            parquet_start_final.display(),
            T0,
            T0 + 500
        ));
        let (_, start_ev) = d.cli("strat start hist_on_start_and_final for btc");
        let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        d.cli(&format!("{prefix} start"));
        let done = d.event(done_event);
        assert_eq!(done["status"]["state"], "completed", "{done}");
        assert_eq!(
            done["summary"]["fills_count"], 3,
            "{prefix}: on_start batch (2) + on_start dep (1) = 3 fills; final-frame batch must not fill"
        );

        let run = d.strategy_until(&run_id, |r| {
            r["recent_logs"].as_array().is_some_and(|logs| {
                logs.iter()
                    .any(|l| l == "final_dep_failed code=trade_dependency_failed")
            })
        });
        let logs: Vec<&str> = run["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            logs.contains(&"on_start_batch filled=2 accepted=0"),
            "{prefix}: on_start batch must execute on Frame 0 and settle: {logs:?}"
        );
        assert!(
            logs.contains(&"on_start_dep_ok"),
            "{prefix}: on_start after-dependent order must settle cleanly: {logs:?}"
        );
        assert!(
            logs.contains(&"final_batch_failed code=backtest_ended_unsubmitted"),
            "{prefix}: final-frame unsubmitted batch must receive explicit failure: {logs:?}"
        );
        assert!(
            logs.contains(&"final_dep_failed code=trade_dependency_failed"),
            "{prefix}: final-frame after-dependent order must cascade failure: {logs:?}"
        );
        assert!(!logs.contains(&"final_batch_unexpected_ok"), "{logs:?}");
        assert!(!logs.contains(&"final_dep_unexpected_ok"), "{logs:?}");
        d.stop();
    }

    // 2. Pause -> receipt arrives while paused -> resume settles paused receipt & unblocks `after`!
    fs::write(
        strat_dir.join("replay_pause_resume_receipts.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    const b1 = ctx.trade.batch({
      orders: [
        { kind: "market", side: "BUY", amount: "0.01000" },
        { kind: "market", side: "BUY", amount: "0.02000" },
      ],
    });
    b1.then((reply) => {
      const d = reply.exchange?.data;
      ctx.log(`pause_batch_settled filled=${d?.filled} accepted=${d?.accepted}`);
    }).catch((err) => ctx.log(`pause_batch_err ${err?.code}`));
    ctx.trade
      .market({ side: "BUY", amount: "0.03000", after: b1 })
      .then(() => ctx.log("pause_dep_ok"))
      .catch((err) => ctx.log(`pause_dep_err ${err?.code}`));
    ctx.log("pause_test_emitted");
  },
});
"#,
    )
    .unwrap();

    let parquet_pause = dir.path().join("replay_pause_receipts.parquet");
    write_l2_parquet(
        &parquet_pause,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 400, "100.0", "101.0"),
            (T0 + 800, "100.0", "102.0"),
            (T0 + 1200, "100.0", "103.0"),
            (T0 + 1600, "100.0", "104.0"),
        ],
    );

    let rp = E2eDaemon::spawn(Environment::Replay, &[], Some(&strat_dir), &[]);
    rp.cli("replay account balance 10000");
    rp.cli(&format!(
        "replay input \"{}\" from {} to {} speed 1",
        parquet_pause.display(),
        T0,
        T0 + 2000
    ));
    let (_, rp_start) = rp.cli("strat start replay_pause_resume_receipts for btc");
    let rp_run_id = rp_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    rp.cli("replay start");

    // Wait for Frame 0 to emit batch + dep, then immediately pause strategy BEFORE Frame 1 fills it!
    rp.strategy_until(&rp_run_id, |r| {
        r["recent_logs"]
            .as_array()
            .is_some_and(|logs| logs.iter().any(|l| l == "pause_test_emitted"))
    });
    let (_, pause_ev) = rp.cli(&format!("strat pause {rp_run_id}"));
    assert_eq!(pause_ev["result"]["exchange"]["data"][0]["state"], "paused");

    // Let Frame 1 (+400ms) execute and deliver `b1`'s fill receipts while strategy is PAUSED!
    std::thread::sleep(Duration::from_millis(650));

    // Resume strategy -> must settle `b1`'s buffered receipt and unblock `after: b1` on Frame 2/3!
    let (_, resume_ev) = rp.cli(&format!("strat resume {rp_run_id}"));
    assert_eq!(
        resume_ev["result"]["exchange"]["data"][0]["state"],
        "running"
    );

    let rp_done = rp.event("replay_finished");
    assert_eq!(rp_done["status"]["state"], "completed", "{rp_done}");
    assert_eq!(
        rp_done["summary"]["fills_count"], 3,
        "Replay pause/resume must settle paused batch receipt (2) and execute unblocked after-dep (1)"
    );
    let rp_run = rp.strategy_until(&rp_run_id, |r| {
        r["recent_logs"]
            .as_array()
            .is_some_and(|logs| logs.iter().any(|l| l == "pause_dep_ok"))
    });
    let rp_logs: Vec<&str> = rp_run["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        rp_logs.contains(&"pause_batch_settled filled=2 accepted=0"),
        "Buffered pause-period batch receipt must settle upon resume: {rp_logs:?}"
    );
    assert!(
        rp_logs.contains(&"pause_dep_ok"),
        "Dependent after-order must unblock and fill upon resume: {rp_logs:?}"
    );
    rp.stop();
}

#[test]
fn e2e_consecutive_backtest_runs_release_final_frame_risk_reservations_and_settle_zero_frame_on_start()
 {
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // Strategy 1: Emits $1.00 buy on Frame 0 (fills) and $2.00 buy on Frame 2 (final frame ->
    // abandoned in `next_frame_buffer`!). Under `--max-market-exposure 2.5`:
    //   - Run 1 fills Frame 0 ($1.00) and abandons Frame 2 ($2.00 reservation MUST be released!).
    //   - Run 2 on the SAME daemon emits $2.00 on Frame 0 -> MUST SUCCEED (would fail with
    //     `risk_market_limit` if Run 1 leaked its $2.00 final-frame reservation!).
    fs::write(
        strat_dir.join("final_frame_leak_check.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let n = 0;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    n += 1;
    if (n === 1) {
      ctx.trade
        .market({ side: "BUY", amount: "0.01000" })
        .then(() => ctx.log("frame1_ok"))
        .catch((err) => ctx.log(`frame1_err ${err?.code}`));
    }
    if (n === 3) {
      ctx.trade
        .market({ side: "BUY", amount: "0.01400" })
        .then(() => ctx.log("frame3_unexpected_ok"))
        .catch((err) => ctx.log(`frame3_failed code=${err?.code}`));
    }
  },
});
"#,
    )
    .unwrap();

    fs::write(
        strat_dir.join("run2_fresh_open.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let ran = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (ran) return;
    ran = true;
    ctx.trade
      .market({ side: "BUY", amount: "0.02000" })
      .then(() => ctx.log("run2_open_ok"))
      .catch((err) => ctx.log(`run2_open_err ${err?.code}`));
  },
});
"#,
    )
    .unwrap();

    // Strategy 2: Emits an `on_start` limit batch + `after` dependent order on a 0-frame run!
    fs::write(
        strat_dir.join("zero_frame_on_start.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    const startBatch = ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "0.02000", price: "105" },
      ],
    });
    startBatch
      .then(() => ctx.log("zero_start_unexpected_ok"))
      .catch((err) => ctx.log(`zero_start_failed code=${err?.code}`));
    ctx.trade
      .market({ side: "BUY", amount: "0.01000", after: startBatch })
      .then(() => ctx.log("zero_dep_unexpected_ok"))
      .catch((err) => ctx.log(`zero_dep_failed code=${err?.code}`));
  },
  on_quote(_ctx, _quote) {},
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

    // 1. Headless Backtest 0-frame `on_start` settlement + tight `--max-market-exposure 2.5`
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
        strat_dir
            .join("final_frame_leak_check.ts")
            .to_str()
            .unwrap(),
    ]);
    assert_eq!(bt1["status"], "completed", "{bt1}");
    assert_eq!(bt1["summary"]["fill_count"], 1, "{bt1}");
    let bt1_logs: Vec<&str> = bt1["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(bt1_logs.contains(&"frame3_failed code=backtest_ended_unsubmitted"));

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
        strat_dir.join("zero_frame_on_start.ts").to_str().unwrap(),
    ]);
    assert_eq!(bt_zero["status"], "completed", "{bt_zero}");
    assert_eq!(bt_zero["summary"]["fill_count"], 0, "{bt_zero}");
    let bt_zero_logs: Vec<&str> = bt_zero["strategies"][0]["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(bt_zero_logs.contains(&"zero_start_failed code=backtest_ended_unsubmitted"));
    assert!(bt_zero_logs.contains(&"zero_dep_failed code=trade_dependency_failed"));

    // 2. Consecutive Replay runs on the SAME daemon with tight `--max-market-exposure 2.5`:
    let bt = E2eDaemon::spawn(
        Environment::Replay,
        &["--max-market-exposure", "2.5"],
        Some(&strat_dir),
        &[],
    );
    bt.cli("replay account balance 10000");
    bt.cli(&format!(
        "replay input \"{}\" from {} to {} speed 100",
        parquet_path.display(),
        T0,
        T0 + 500
    ));
    let (_, s1) = bt.cli("strat start final_frame_leak_check for btc");
    let run1_id = s1["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    bt.cli("replay start");
    let done1 = bt.event("replay_finished");
    assert_eq!(done1["status"]["state"], "completed", "{done1}");
    assert_eq!(done1["summary"]["fills_count"], 1, "{done1}");
    let r1 = bt.strategy_until(&run1_id, |r| {
        r["recent_logs"].as_array().is_some_and(|logs| {
            logs.iter()
                .any(|l| l == "frame3_failed code=backtest_ended_unsubmitted")
        })
    });
    assert_eq!(r1["state"], "stopped");

    // 2b. Zero-frame run on the SAME daemon (time window outside Parquet range -> 0 frames!):
    //     `on_start` batch + `after` dep MUST settle with explicit failures & leak 0 reservations!
    bt.cli(&format!(
        "replay input \"{}\" from {} to {} speed 100",
        parquet_path.display(),
        T0 + 10_000,
        T0 + 20_000
    ));
    let (_, s_zero) = bt.cli("strat start zero_frame_on_start for btc");
    let zero_id = s_zero["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    bt.cli("replay start");
    let done_zero = bt.event("replay_finished");
    assert_eq!(done_zero["status"]["state"], "completed", "{done_zero}");
    assert_eq!(done_zero["summary"]["fills_count"], 0, "{done_zero}");
    let r_zero = bt.strategy_until(&zero_id, |r| {
        r["state"] == "stopped"
            && r["recent_logs"].as_array().is_some_and(|logs| {
                logs.iter()
                    .any(|l| l == "zero_dep_failed code=trade_dependency_failed")
            })
    });
    let zero_logs: Vec<&str> = r_zero["recent_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        zero_logs.contains(&"zero_start_failed code=backtest_ended_unsubmitted"),
        "0-frame run must fail unsettled on_start trade explicitly: {zero_logs:?}"
    );
    assert!(
        zero_logs.contains(&"zero_dep_failed code=trade_dependency_failed"),
        "0-frame run must cascade failure to after-dependent trade: {zero_logs:?}"
    );
    assert!(
        !zero_logs.contains(&"zero_start_unexpected_ok"),
        "{zero_logs:?}"
    );

    // 3. Second real Replay run on the SAME daemon (`0.02 BTC = $2.01 <= $2.50`):
    //    MUST succeed — proving ZERO leaked RiskAdmissionGate reservations from Run 1 or 0-frame run!
    bt.cli(&format!(
        "replay input \"{}\" from {} to {} speed 100",
        parquet_path.display(),
        T0,
        T0 + 500
    ));
    let (_, s2) = bt.cli("strat start run2_fresh_open for btc");
    let run2_id = s2["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    bt.cli("replay start");
    let done2 = bt.event("replay_finished");
    assert_eq!(done2["status"]["state"], "completed", "{done2}");
    assert_eq!(
        done2["summary"]["fills_count"], 1,
        "Run 2 must fill without false risk_market_limit from leaked Run 1 / 0-frame reservations"
    );
    let r2 = bt.strategy_until(&run2_id, |r| {
        r["recent_logs"]
            .as_array()
            .is_some_and(|logs| logs.iter().any(|l| l == "run2_open_ok"))
    });
    assert_eq!(r2["state"], "stopped");
    bt.stop();
}

/// Regression (Fix 3): Backtest & Replay batch IOC partial fill + canceled remainder MUST NOT
/// be reported as `filled: 1` and MUST block dependent `after` orders with
/// `trade_dependency_failed`!
#[test]
fn e2e_backtest_and_replay_batch_ioc_partial_fill_reports_canceled_and_blocks_after() {
    const T0: i64 = 1_700_000_000_000;
    let dir = tempfile::TempDir::new().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir_all(&strat_dir).unwrap();

    // Strategy submits a 2.5 BTC IOC batch leg against a book with only 2.0 BTC ask depth:
    // 2.0 BTC fills and 0.5 BTC is canceled -> receipt MUST show `filled=0 canceled=1` and
    // `outcome.status="canceled"` (`filled_qty="2.00000"`), and `after` MUST fail!
    fs::write(
        strat_dir.join("hist_ioc_partial_batch.ts"),
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let sent = false;
export default VeloStrategy({
  on_quote(ctx, _quote) {
    if (sent) return;
    sent = true;
    const b1 = ctx.trade.batch({
      orders: [
        { kind: "limit", side: "BUY", amount: "2.50000", price: "105.0", tif: "ioc" },
      ],
    });
    b1.then((reply) => {
      const d = reply.exchange?.data;
      const leg = d?.orders?.[0]?.outcome;
      ctx.log(
        `ioc_batch filled=${d?.filled} canceled=${d?.canceled} accepted=${d?.accepted} leg_status=${leg?.status} filled_qty=${leg?.data?.filled_qty}`
      );
    }).catch((err) => ctx.log(`ioc_batch_err code=${err?.code}`));
    ctx.trade
      .limit({ side: "BUY", amount: "0.01000", price: "99.0", tif: "gtc", after: b1 })
      .then(() => ctx.log("ioc_dep_unexpected_ok"))
      .catch((err) => ctx.log(`ioc_dep_failed code=${err?.code}`));
  },
});
"#,
    )
    .unwrap();

    let parquet_path = dir.path().join("ioc_partial_depth.parquet");
    // `write_l2_parquet` writes bid/ask depth = 2.0 BTC at each frame!
    write_l2_parquet(
        &parquet_path,
        &[
            (T0, "100.0", "100.5"),
            (T0 + 100, "100.0", "101.0"),
            (T0 + 200, "100.0", "101.5"),
        ],
    );

    // Headless Backtest (`velo-runner run`) partial IOC batch leg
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
        strat_dir
            .join("hist_ioc_partial_batch.ts")
            .to_str()
            .unwrap(),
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
        bt_ioc_logs.iter().any(|l| l.starts_with(
            "ioc_batch filled=0 canceled=1 accepted=0 leg_status=canceled filled_qty=2"
        )),
        "headless backtest: {bt_ioc_logs:?}"
    );
    assert!(bt_ioc_logs.contains(&"ioc_dep_failed code=trade_dependency_failed"));
    assert!(!bt_ioc_logs.contains(&"ioc_dep_unexpected_ok"));

    {
        let (env, prefix, done_event, extra_input) = (
            Environment::Replay,
            "replay",
            "replay_finished",
            " speed 100",
        );
        let d = E2eDaemon::spawn(env, &[], Some(&strat_dir), &[]);
        d.cli(&format!("{prefix} account balance 100000"));
        d.cli(&format!(
            "{prefix} input \"{}\" from {} to {}{extra_input}",
            parquet_path.display(),
            T0,
            T0 + 500
        ));
        let (_, start_ev) = d.cli("strat start hist_ioc_partial_batch for btc");
        let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        d.cli(&format!("{prefix} start"));
        let done = d.event(done_event);
        assert_eq!(done["status"]["state"], "completed", "{done}");
        // Only the 2.0 BTC partial fill occurs; the dependent `after` order MUST NOT execute!
        assert_eq!(done["summary"]["fills_count"], 1, "{prefix}: {done}");

        let run = d.strategy_until(&run_id, |r| {
            r["recent_logs"].as_array().is_some_and(|logs| {
                logs.iter()
                    .any(|l| l == "ioc_dep_failed code=trade_dependency_failed")
            })
        });
        let logs: Vec<&str> = run["recent_logs"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            logs.iter().any(|l| l.starts_with(
                "ioc_batch filled=0 canceled=1 accepted=0 leg_status=canceled filled_qty=2"
            )),
            "{prefix}: partial IOC batch leg must report canceled (not filled) with partial filled_qty: {logs:?}"
        );
        assert!(
            logs.contains(&"ioc_dep_failed code=trade_dependency_failed"),
            "{prefix}: dependent after order must be blocked on canceled partial IOC leg: {logs:?}"
        );
        assert!(
            !logs.contains(&"ioc_dep_unexpected_ok"),
            "{prefix}: dependent after order must NOT succeed: {logs:?}"
        );
        d.stop();
    }
}

/// PR 3 Requirement 5: `velod --environment replay` runs end-to-end WITHOUT `--execute`
/// (`replay pause` -> `strat start` -> `replay resume`) over isolated `velo-runner` subprocess +
/// `strategy_wire` v1.
#[test]
fn e2e_replay_runs_without_execute_flag_over_isolated_velo_runner() {
    const T0: i64 = 1_704_083_259_443;
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();
    fs::write(
        strat_dir.join("replay_no_exec.ts"),
        include_str!("fixtures/replay_backtest.ts"),
    )
    .unwrap();

    let parquet = dir.path().join("replay_no_exec.parquet");
    // Frame 0 at T0, Frame 1 at T0 + 1000, Frame 2 at T0 + 2000 so replay pause happens cleanly.
    write_l2_parquet(
        &parquet,
        &[
            (T0, "99.0", "100.0"),
            (T0 + 1000, "99.0", "100.0"),
            (T0 + 2000, "99.0", "100.0"),
        ],
    );

    // Note: ZERO `--execute` flag passed to `velod --environment replay`!
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], Some(&strat_dir), &[]);
    daemon.cli("replay account balance 1000");
    daemon.cli(&format!(
        "replay input \"{}\" from {} to {} speed 1",
        parquet.display(),
        T0,
        T0 + 5000
    ));
    daemon.cli("replay start");
    let (_, paused) = daemon.cli("replay pause");
    assert_eq!(paused["result"]["exchange"]["data"]["state"], "paused");

    let (_, start_ev) = daemon.cli("strat start replay_no_exec for btc");
    let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (_, resumed) = daemon.cli("replay resume");
    assert_eq!(resumed["result"]["exchange"]["data"]["state"], "running");

    let finished = daemon.event("replay_finished");
    assert_eq!(finished["status"]["state"], "completed", "{finished}");
    assert_eq!(finished["status"]["frames"], 3, "{finished}");

    let run = daemon.strategy_until(&run_id, |r| r["state"] == "stopped");
    assert_eq!(run["last_error"], Value::Null, "{run}");
    daemon.stop();
}

/// PR 3 Requirement 1: Differential Parity Integration Test comparing headless in-process V8
/// (`velo-runner run --json`) against subprocess `velo-runner` + `strategy_wire` v1
/// (`velod --environment replay` without `--execute`) on the exact same L2 Parquet + comprehensive
/// strategy (native & custom indicators, `ctx.query.*`, `ctx.trade.limit/market/batch`, `after`
/// dependencies, `on_order_event`/`on_position_event`, and 0-frame `on_start` boundary).
#[test]
fn e2e_differential_parity_in_process_vs_subprocess_strategy_wire() {
    const T0: i64 = 1_704_083_260_000;
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    let ind_dir = dir.path().join("indicators");
    fs::create_dir(&strat_dir).unwrap();
    fs::create_dir(&ind_dir).unwrap();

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
      const batch = ctx.trade.batch({
        orders: [
          { kind: "market", side: "BUY", amount: "0.01000" },
          { kind: "limit", side: "BUY", amount: "0.01000", price: "105.0", tif: "gtc" },
        ],
      });
      batch.then((r) => {
        const d = r.exchange?.data;
        ctx.log(`batch:filled=${d?.filled}:accepted=${d?.accepted}`);
      });
      ctx.trade
        .limit({ side: "SELL", amount: "0.01000", price: "102.0", tif: "gtc", after: batch })
        .then(() => ctx.log("dep_limit:ok"))
        .catch((e) => ctx.log(`dep_limit:err=${e?.code}`));
    }
  },
  on_order_event(ctx, ev) {
    if (ev.type === "OrderFilled") {
      const rep = ctx.query.order(ev.venue_order_id);
      ctx.log(`fill:${ev.order_side}:${ev.last_qty}@${ev.last_px}:${rep?.order_status}`);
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
    let strat_path = strat_dir.join("parity_comprehensive.ts");
    fs::write(&strat_path, comprehensive_strategy).unwrap();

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

    // 1. Run via headless in-process V8 (`velo-runner run --json`)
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
        "--indicators",
        ind_dir.to_str().unwrap(),
        "--strategy",
        strat_path.to_str().unwrap(),
    ]);
    assert_eq!(in_proc["status"], "completed", "{in_proc}");
    assert_eq!(in_proc["summary"]["frames"], 4, "{in_proc}");
    assert_eq!(in_proc["summary"]["fill_count"], 3, "{in_proc}");

    // 2. Run via subprocess `velo-runner` + `strategy_wire` v1 (`velod --environment replay`, no `--execute`)
    let rp = E2eDaemon::spawn(
        Environment::Replay,
        &[],
        Some(&strat_dir),
        &[("VELO_INDICATOR_DIR", ind_dir.to_str().unwrap())],
    );
    rp.cli("replay account balance 10000");
    rp.cli(&format!(
        "replay input \"{}\" from {} to {} speed 100",
        parquet.display(),
        T0,
        T0 + 500
    ));
    let (_, rp_start) = rp.cli("strat start parity_comprehensive for btc");
    let rp_run_id = rp_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    rp.cli("replay start");
    let rp_done = rp.event("replay_finished");
    assert_eq!(rp_done["status"]["state"], "completed", "{rp_done}");

    let rp_run = rp.strategy_until(&rp_run_id, |r| r["state"] == "stopped");
    let (_, rp_fills_ev) = rp.cli("query fills");
    let (_, rp_bal_ev) = rp.cli("query balance");

    // 3. Assert 100% identical fills, balances, PnL, fees, drawdown, logs, and summary!
    assert_eq!(
        in_proc["summary"]["fill_count"], rp_done["summary"]["fills_count"],
        "fill count mismatch: in_proc={in_proc} rp={rp_done}"
    );
    assert_eq!(
        in_proc["summary"]["fill_count"].as_u64().unwrap() as usize,
        rp_fills_ev["result"]["exchange"]["data"]
            .as_array()
            .unwrap()
            .len()
    );
    assert_eq!(
        format!(
            "{} USDC",
            in_proc["summary"]["realized_pnl"].as_str().unwrap()
        ),
        rp_done["summary"]["net_realized_pnl"]
            .as_str()
            .unwrap()
            .trim_end_matches(" USDC")
            .parse::<rust_decimal::Decimal>()
            .map(|d| format!("{} USDC", d.normalize()))
            .unwrap(),
        "realized PnL mismatch: in_proc={in_proc} rp={rp_done}"
    );
    assert_eq!(
        in_proc["summary"]["unrealized_pnl"].as_str().unwrap(),
        rp_done["summary"]["unrealized_pnl"].as_str().unwrap(),
        "unrealized PnL mismatch"
    );
    assert_eq!(
        in_proc["summary"]["max_drawdown"].as_str().unwrap(),
        rp_done["summary"]["max_drawdown"].as_str().unwrap(),
        "max drawdown mismatch"
    );
    assert_eq!(
        in_proc["summary"]["total_fees"]
            .as_str()
            .unwrap()
            .parse::<rust_decimal::Decimal>()
            .unwrap()
            .normalize(),
        rp_done["summary"]["commission"]
            .as_str()
            .unwrap()
            .trim_end_matches(" USDC")
            .parse::<rust_decimal::Decimal>()
            .unwrap()
            .normalize(),
        "commission/fees mismatch"
    );
    assert_eq!(
        in_proc["summary"]["final_balance"].as_str().unwrap(),
        rp_bal_ev["result"]["exchange"]["data"]["balances"][0]["total"]
            .as_str()
            .unwrap(),
        "final balance mismatch: in_proc={in_proc} rp_bal={rp_bal_ev}"
    );
    assert_eq!(
        in_proc["strategies"][0]["recent_logs"], rp_run["recent_logs"],
        "strategy recent_logs MUST match 100% identically between in-process V8 and subprocess strategy_wire!"
    );
    assert_eq!(
        in_proc["strategies"][0]["quotes_processed"],
        rp_run["quotes_processed"]
    );
    assert_eq!(
        in_proc["strategies"][0]["book_updates_processed"],
        rp_run["book_updates_processed"]
    );
    rp.stop();

    // 4. 0-frame `on_start` boundary differential parity (empty window outside dataset)
    let zero_strat_path = strat_dir.join("parity_zero.ts");
    fs::write(
        &zero_strat_path,
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start(ctx) {
    const o = ctx.trade.limit({ side: "BUY", amount: "0.01000", price: "105.0", tif: "gtc" });
    o.catch((e) => ctx.log(`zero_start_err=${e?.code}`));
    ctx.trade.market({ side: "BUY", amount: "0.01000", after: o })
      .catch((e) => ctx.log(`zero_dep_err=${e?.code}`));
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

    let rp_zero = E2eDaemon::spawn(Environment::Replay, &[], Some(&strat_dir), &[]);
    rp_zero.cli("replay account balance 10000");
    rp_zero.cli(&format!(
        "replay input \"{}\" from {} to {} speed 100",
        parquet.display(),
        T0 + 10_000,
        T0 + 20_000
    ));
    let (_, z_start) = rp_zero.cli("strat start parity_zero for btc");
    let z_run_id = z_start["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    rp_zero.cli("replay start");
    let z_done = rp_zero.event("replay_finished");
    assert_eq!(z_done["status"]["state"], "completed");
    let z_run = rp_zero.strategy_until(&z_run_id, |r| r["state"] == "stopped");

    assert_eq!(in_proc_zero["summary"]["frames"], 0);
    assert_eq!(in_proc_zero["summary"]["fill_count"], 0);
    assert_eq!(
        in_proc_zero["strategies"][0]["recent_logs"], z_run["recent_logs"],
        "0-frame on_start boundary logs must match 100% identically!"
    );
    rp_zero.stop();
}

#[path = "phase4/multi_instrument.rs"]
mod multi_instrument;
