//! Real end-to-end tests exercising `velod` + `velo` CLI + `ts-strategy-host` child processes
//! across `--environment backtest`, `--environment replay`, and `--environment paper` (`LiveNode`
//! + `add_simulated_exec_client`).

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

struct E2eDaemon {
    child: Child,
    namespace: String,
    environment: Environment,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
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
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_velod"));
        cmd.env("VELO_IPC_NAMESPACE", &namespace)
            .args(["--environment", environment.as_str(), "--shutdown-on-stdin-eof"])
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
        };
        let ready = daemon.event("process_ready");
        assert_eq!(ready["environment"], environment.as_str());
        assert_eq!(ready["kernel_initialized"], true);
        daemon
    }

    fn run_cli(&self, expression: &str) -> Output {
        let cli_bin = Path::new(env!("CARGO_BIN_EXE_velod"))
            .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
        assert!(
            cli_bin.is_file(),
            "build velo-cli before running phase4 e2e tests"
        );
        Command::new(cli_bin)
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env(
                "VELO_ALIASES_FILE",
                std::env::temp_dir().join(format!("{}-aliases.json", self.namespace)),
            )
            .args(["--environment", self.environment.as_str(), expression])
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
                    panic!("timed out waiting for `{expected}` ({err}); stdout={seen:?}; stderr={stderr:?}");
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

    for (environment, verb, suffix) in [
        (Environment::Replay, "replay", " speed 1000"),
        (Environment::Backtest, "backtest", ""),
    ] {
        let daemon = E2eDaemon::spawn(environment, &["--execute"], None, &[]);
        let configure = |path: &Path| {
            format!(
                "{verb} input \"{}\" from 1000 to 1001{suffix}",
                path.display()
            )
        };
        let (_, configured) = daemon.cli(&configure(&valid));
        daemon.cli_error(&configure(&invalid), "invalid_replay_input");
        daemon.cli_error(&configure(&wrong_schema), "invalid_replay_input");
        if environment == Environment::Replay {
            assert_eq!(configured["result"]["exchange"]["data"]["state"], "ready");
            let (_, status) = daemon.cli("replay status");
            assert_eq!(status["result"]["exchange"]["data"]["state"], "ready");
        }
        daemon.cli(&format!("{verb} start"));
        let deadline = Instant::now() + WAIT;
        loop {
            let (_, event) = daemon.cli(&format!("{verb} status"));
            let status = &event["result"]["exchange"]["data"];
            if status["state"] != "running" {
                assert_eq!(status["state"], "completed", "{status}");
                assert_eq!(status["frames"], 1, "{status}");
                break;
            }
            assert!(Instant::now() < deadline, "{verb} did not finish");
            std::thread::sleep(Duration::from_millis(10));
        }
        if environment == Environment::Replay {
            daemon.cli(&configure(&valid));
            let (_, event) = daemon.cli("replay status");
            let status = &event["result"]["exchange"]["data"];
            assert_eq!(status["state"], "ready", "{status}");
            assert_eq!(status["frames"], 0, "{status}");
        }
        daemon.stop();
    }
}

#[test]
fn e2e_historical_input_rejects_equal_and_reversed_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("l2.parquet");
    write_l2_parquet(&parquet, &[(1000, "50000.0", "50001.0")]);

    for (environment, verb, suffix) in [
        (Environment::Replay, "replay", " speed 1"),
        (Environment::Backtest, "backtest", ""),
    ] {
        let daemon = E2eDaemon::spawn(environment, &["--execute"], None, &[]);
        daemon.cli_error(
            &format!(
                "{verb} input \"{}\" from 1000 to 999{suffix}",
                parquet.display()
            ),
            "invalid_argument",
        );
        daemon.cli_error(
            &format!(
                "{verb} input \"{}\" from 1000 to 1000{suffix}",
                parquet.display()
            ),
            "invalid_time_range",
        );
        daemon.stop();
    }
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

    for environment in [Environment::Backtest, Environment::Replay] {
        let daemon = E2eDaemon::spawn(environment, &[], Some(dir.path()), &[]);
        let (_, start) = daemon.cli("strat start selectors for btc");
        assert_eq!(
            start["result"]["exchange"]["data"][0]["recent_logs"],
            serde_json::json!([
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
            ]),
            "{environment}: {start}",
        );
        daemon.cli("query orders for btc");
        daemon.cli_error("query orders for ETH", "unknown_instrument");
        daemon.stop();
    }
}

#[test]
fn e2e_backtest_premount_strict_next_frame_same_ms_final_frame_and_queries() {
    const T0: i64 = 1_704_083_259_443;
    let dir = tempfile::tempdir().unwrap();
    let strat_dir = dir.path().join("strategies");
    fs::create_dir(&strat_dir).unwrap();

    // Real TS strategy verifying:
    // - Frame 0 consumption (pre-mounted BEFORE `backtest start`, zero missed frames)
    // - Same-ms strict next-frame fill: Frame 0 (ask 100.0) BUY fills on Frame 1 (same ms T0, ask 101.0!)
    // - Exit order from PositionOpened fills on Frame 2 (T0+1, bid 102.0)
    // - Final-frame (Frame 3, T0+2) BUY stays buffered and NEVER phantom-fills!
    fs::write(
        strat_dir.join("bt_strict.ts"),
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
            (T0, "99.0", "100.0"),     // Frame 0: strategy submits BUY
            (T0, "100.0", "101.0"),    // Frame 1 (same ms!): BUY fills @ 101.0; PositionOpened submits SELL
            (T0 + 1, "102.0", "103.0"), // Frame 2: SELL fills @ 102.0 (+0.01 gross profit!)
            (T0 + 2, "104.0", "105.0"), // Frame 3 (final): strategy submits BUY -> never submitted!
        ],
    );

    let daemon = E2eDaemon::spawn(
        Environment::Backtest,
        &["--execute"],
        Some(&strat_dir),
        &[],
    );

    // 1. Pre-mount TS strategy BEFORE `backtest start` (zero missed frames)
    let (_, start_ev) = daemon.cli("strat start bt_strict for btc");
    let run_id = start_ev["result"]["exchange"]["data"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 2. Configure backtest input & balance, then run full-speed batch backtest via `bt` alias
    daemon.cli("bt account balance 5000");
    daemon.cli(&format!(
        "bt input \"{}\" from {} to {}",
        parquet_path.display(),
        T0,
        T0 + 10
    ));
    daemon.cli("bt start");

    let finished = daemon.event("backtest_finished");
    assert_eq!(finished["backtest_status"]["state"], "completed", "{finished}");
    assert_eq!(finished["backtest_status"]["frames"], 4, "{finished}");
    assert_eq!(finished["summary"]["fills_count"], 2, "{finished}");
    assert_eq!(
        finished["summary"]["pending_unsubmitted_commands"], 1,
        "Final-frame command must remain unsubmitted with zero phantom fill: {finished}"
    );

    // 3. Verify TS logs prove Frame 0 consumption + strict next-frame fill @ 101.0 + exit @ 102.0
    let run = daemon.strategy_until(&run_id, |r| r["state"] == "stopped");
    let logs = run["recent_logs"].as_array().unwrap();
    let log_strs: Vec<&str> = logs.iter().filter_map(Value::as_str).collect();
    assert!(
        log_strs.contains(&"quote#1 ask=100.0 bid=99.0"),
        "Frame 0 must be consumed: {log_strs:?}"
    );
    assert!(
        log_strs.contains(&"fill BUY 0.01000 @ 101.0"),
        "Same-ms strict next-frame fill must match Frame 1 ask 101.0, NOT Frame 0 ask 100.0: {log_strs:?}"
    );
    assert!(
        log_strs.contains(&"fill SELL 0.01000 @ 102.0"),
        "Exit order must match Frame 2 bid 102.0: {log_strs:?}"
    );
    assert!(
        log_strs.contains(&"quote#4 ask=105.0 bid=104.0"),
        "Final frame must be delivered: {log_strs:?}"
    );

    // 4. Verify post-completion CLI `bt status` + `query balance/positions/fills/order`
    let (status_out, status_ev) = daemon.cli("bt status");
    let printed = String::from_utf8(status_out.stdout).unwrap();
    assert!(printed.contains("Backtest completed"), "{printed}");
    assert!(printed.contains("Pending unsubmitted 1"), "{printed}");
    assert_eq!(
        status_ev["result"]["exchange"]["data"]["summary"]["fill_count"],
        2
    );

    let (_, balance_ev) = daemon.cli("query balance");
    assert_eq!(balance_ev["result"]["exchange"]["kind"], "account");

    let (_, pos_ev) = daemon.cli("query positions");
    assert_eq!(pos_ev["result"]["exchange"]["data"], serde_json::json!([]));

    let (_, fills_ev) = daemon.cli("query fills");
    let fills = fills_ev["result"]["exchange"]["data"].as_array().unwrap();
    assert_eq!(fills.len(), 2, "Only 2 fills (final frame did NOT fill)");
    let vid = fills[0]["venue_order_id"].as_str().unwrap();
    let (_, order_ev) = daemon.cli(&format!("query order {vid}"));
    assert_eq!(order_ev["result"]["exchange"]["data"]["order_status"], "FILLED");

    daemon.stop();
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

    for environment in [Environment::Backtest, Environment::Replay] {
        let daemon = E2eDaemon::spawn(environment, &[], Some(dir.path()), &[]);
        let (_, start) = daemon.cli("strat start fill_ranges for btc");
        assert_eq!(
            start["result"]["exchange"]["data"][0]["recent_logs"],
            serde_json::json!([
                "invalid_argument",
                "invalid_argument",
                "invalid_argument",
                "invalid_argument",
                "[]",
                "[]",
                "[]",
            ]),
            "{environment}: {start}",
        );
        daemon.stop();
    }
}

#[test]
fn e2e_replay_can_pause_and_stop_with_extremely_slow_speed() {
    let dir = tempfile::tempdir().unwrap();
    let parquet = dir.path().join("slow.parquet");
    write_l2_parquet(&parquet, &[(1001, "50000.0", "50001.0")]);
    let daemon = E2eDaemon::spawn(Environment::Replay, &["--execute"], None, &[]);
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

    let daemon = E2eDaemon::spawn(Environment::Replay, &["--execute"], None, &[]);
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
        assert!(Instant::now() < deadline, "replay did not advance to Frame 0");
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
    assert_eq!(positions.len(), 1, "Manual buy must hold open position: {positions:?}");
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
    let daemon = E2eDaemon::spawn(Environment::Replay, &["--execute"], None, &[]);
    daemon.cli(&format!(
        "replay input \"{}\" from 1000 to 5001 speed 1",
        parquet.display()
    ));
    daemon.cli("replay start");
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
    daemon.cli(&format!("cancel {venue_id} for btc"));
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

    daemon.cli("close all");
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
            &[("VELO_PAPER_SIM", "1")],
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
            output.lines().any(|row| row
                .split_once('|')
                .is_some_and(|(field, value)| {
                    field.trim() == "Remaining Quantity" && value.trim() == remaining
                })),
            "{output}"
        );
        daemon.stop();
    }
}

#[test]
fn e2e_paper_amend_can_match_at_the_touch_and_on_new_quotes() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("observe_eth.ts"),
        "export default { on_quote() {} };",
    )
    .unwrap();
    let daemon = E2eDaemon::spawn(
        Environment::Paper,
        &["--offline"],
        Some(dir.path()),
        &[("VELO_PAPER_SIM", "1")],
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

    // A read-only strategy starts the ETH fixture stream, whose first tick repeats
    // the same prices and sizes with a new timestamp.
    daemon.cli("strat start observe_eth for eth");
    let deadline = Instant::now() + WAIT;
    loop {
        let (_, after_quote) = daemon.cli(&query);
        let order = &after_quote["result"]["exchange"]["data"];
        if order["order_status"] == "FILLED" {
            assert_eq!(order["filled_qty"], "6.0000", "{order}");
            let (_, after_competing_quote) = daemon.cli(&competing_query);
            let competing = &after_competing_quote["result"]["exchange"]["data"];
            if competing["order_status"] == "FILLED" {
                assert_eq!(competing["filled_qty"], "4.0000", "{competing}");
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "New quote did not fill the rest: {order}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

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
        logs.iter().any(|l| l.starts_with("paper_filled BUY 0.01000")),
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
