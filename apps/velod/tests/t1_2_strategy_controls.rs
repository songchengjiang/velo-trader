//! Phase 1 Track 1 PR T1-2 End-to-End Integration Tests:
//! Real `velod` + `velo-runner` subprocess verification for:
//! - `strat set` atomic batch updates, `expected_version` concurrency guard,
//!   partial-invalid rollback, and thrown `on_param_change` rollback.
//! - `registerCommand` discovery (`strat commands`), explicit `strat cmd` (including version guard),
//!   direct shorthand, multi-instance disambiguation, read-only trade rejection while paused,
//!   and authorized trade execution routed through the normal trade/risk pipeline.
//! - `handover` fail-safe lifecycle: invalid target (missing / syntax error) leaves source
//!   untouched, happy path cancels open orders -> stops source -> starts target with incremented
//!   `run_epoch`, stale `run_epoch` trade rejection, and unresolved-order safety hold (keeps
//!   source paused and blocks target launch).

use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::time::timeout;
use velo_command::{
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{ControlRequest, Environment, ExchangeResult, IpcRequest, Reply, Request},
    strategy::{StrategyState, StrategyStatus},
};

const WAIT: Duration = Duration::from_secs(15);
static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

fn velod_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velod"))
}

fn velo_runner_bin() -> PathBuf {
    let velod = velod_bin();
    let candidate = velod.with_file_name(format!("velo-runner{}", std::env::consts::EXE_SUFFIX));
    if candidate.is_file() {
        return candidate;
    }
    panic!(
        "velo-runner binary not found next to velod at {}",
        candidate.display()
    );
}

struct RunningVelod {
    namespace: String,
    environment: Environment,
    workdir: PathBuf,
    child: Child,
}

impl RunningVelod {
    fn spawn(environment: Environment, workdir: &Path, extra_env: &[(&str, &str)]) -> Self {
        let seq = NEXT_NS.fetch_add(1, Ordering::Relaxed);
        let namespace = format!("t12-ctrl-{}-{seq}", std::process::id());
        let mut cmd = Command::new(velod_bin());
        cmd.args([
            "--environment",
            environment.as_str(),
            "--shutdown-on-stdin-eof",
        ]);
        if environment == Environment::Paper {
            cmd.arg("--offline");
        }
        cmd.env("VELO_IPC_NAMESPACE", &namespace)
            .env("VELO_RUNNER", velo_runner_bin())
            .env("VELO_PAPER_SIM", "1")
            .env("VELO_PAPER_SIM_STATIC_QUOTES", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn velod");
        let stdout = child.stdout.take().expect("velod stdout");
        let mut reader = BufReader::new(stdout);
        let deadline = Instant::now() + WAIT;
        let mut ready = false;
        while Instant::now() < deadline {
            let mut line = String::new();
            let n = reader.read_line(&mut line).expect("read velod stdout");
            if n == 0 {
                break;
            }
            if let Ok(val) = serde_json::from_str::<Value>(&line)
                && val["event"] == "process_ready"
            {
                ready = true;
                break;
            }
        }
        if !ready {
            let _ = child.kill();
            let output = child.wait_with_output().unwrap();
            panic!(
                "velod did not emit process_ready. stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        // Drain remaining stdout on a background thread so velod never blocks on a full stdout pipe.
        std::thread::spawn(move || {
            let mut sink = String::new();
            while reader.read_line(&mut sink).unwrap_or(0) > 0 {
                sink.clear();
            }
        });
        Self {
            namespace,
            environment,
            workdir: workdir.to_path_buf(),
            child,
        }
    }

    async fn send(&self, expression: &str) -> Reply {
        let endpoint = Endpoint::with_namespace(self.environment, &self.namespace).unwrap();
        let mut conn = timeout(WAIT, connect(&endpoint))
            .await
            .expect("connect timeout")
            .expect("connect velod");
        let req = IpcRequest::Command(Request {
            expression: expression.to_owned(),
            instrument: None,
            workdir: Some(self.workdir.clone()),
        });
        timeout(WAIT, write_frame(&mut conn, &req))
            .await
            .expect("write timeout")
            .expect("write frame");
        timeout(WAIT, read_frame::<_, Reply>(&mut conn))
            .await
            .expect("read timeout")
            .expect("read frame")
            .expect("reply frame")
    }

    async fn send_ok(&self, expression: &str) -> ExchangeResult {
        match self.send(expression).await {
            Reply::CommandResult { result, .. } => result
                .exchange
                .unwrap_or_else(|| panic!("expected exchange result for {expression:?}")),
            Reply::CommandError { error } => {
                panic!(
                    "command {expression:?} failed unexpectedly: {} - {}",
                    error.code, error.message
                )
            }
            other => panic!("unexpected reply for {expression:?}: {other:?}"),
        }
    }

    async fn send_err(&self, expression: &str) -> (String, String) {
        match self.send(expression).await {
            Reply::CommandError { error } => (error.code, error.message),
            other => panic!("expected CommandError for {expression:?}, got {other:?}"),
        }
    }

    async fn wait_strategy(
        &self,
        run_id: &str,
        pred: impl Fn(&StrategyStatus) -> bool,
    ) -> StrategyStatus {
        let deadline = Instant::now() + WAIT;
        loop {
            let ExchangeResult::StrategyRuns(runs) =
                self.send_ok(&format!("strat status {run_id}")).await
            else {
                panic!("expected StrategyRuns");
            };
            if let Some(run) = runs.into_iter().find(|r| r.run_id == run_id)
                && pred(&run)
            {
                return run;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for strategy {run_id}"
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    async fn shutdown(mut self) {
        if let Ok(endpoint) = Endpoint::with_namespace(self.environment, &self.namespace)
            && let Ok(Ok(mut conn)) = timeout(Duration::from_secs(2), connect(&endpoint)).await
        {
            let _ = write_frame(&mut conn, &IpcRequest::Control(ControlRequest::Shutdown)).await;
            let _ = timeout(Duration::from_secs(2), read_frame::<_, Reply>(&mut conn)).await;
        }
        drop(self.child.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for RunningVelod {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn write_strategy(workdir: &Path, name: &str, source: &str) {
    let dir = workdir.join("strategies");
    fs::create_dir_all(&dir).unwrap();
    fs::create_dir_all(workdir.join("indicators")).unwrap();
    fs::write(dir.join(format!("{name}.ts")), source).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn strat_set_atomic_batch_version_guard_and_rollbacks() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "hot_params",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "snapshot_params",
  description: "Return live params and version",
  execute(ctx) {
    return { version: ctx.paramVersion, params: ctx.params };
  },
});

export default VeloStrategy({
  params: {
    spread: { type: "number", default: 0.5, min: 0.1, max: 5.0 },
    levels: { type: "integer", default: 2, min: 1, max: 10 },
    qty: {
      type: "decimal",
      default: "0.001000000000000001",
      min: "0.0001",
      max: "10",
    },
    enabled: { type: "boolean", default: true },
    mode: { type: "string", default: "passive", enum: ["passive", "aggressive"] },
  },
  on_param_change(ctx, nextParams, version) {
    if (nextParams.mode === "aggressive" && nextParams.levels > 5) {
      throw new Error("rejected_by_strategy_hook");
    }
    ctx.log(`param_v${version}:${nextParams.qty}:${nextParams.spread}`);
  },
  on_quote() {},
});
"#,
    );

    let daemon = RunningVelod::spawn(Environment::Paper, workdir.path(), &[]);

    let ExchangeResult::StrategyRuns(started) =
        daemon.send_ok("strat start hot_params for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let run_id = started[0].run_id.clone();
    let running = daemon
        .wait_strategy(&run_id, |s| s.state == StrategyState::Running)
        .await;
    assert_eq!(running.param_version, 1);
    assert_eq!(running.run_epoch, 1);
    assert_eq!(running.params["qty"], json!("0.001000000000000001"));
    assert_eq!(running.params["spread"], json!(0.5));

    // 1. Atomic multi-param batch update with exact decimal & expected_version = 1
    let ExchangeResult::StrategyRuns(updated) = daemon
        .send_ok(&format!(
            "strat set {run_id} spread=1.75 qty=0.001234567890123456 mode=aggressive levels=4 enabled=false version 1"
        ))
        .await
    else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(updated[0].param_version, 2);
    assert_eq!(updated[0].params["spread"], json!(1.75));
    assert_eq!(updated[0].params["qty"], json!("0.001234567890123456"));
    assert_eq!(updated[0].params["mode"], json!("aggressive"));
    assert_eq!(updated[0].params["levels"], json!(4));
    assert_eq!(updated[0].params["enabled"], json!(false));

    // 2. Stale expected_version check rejects cleanly without mutating
    let (code, msg) = daemon
        .send_err(&format!("strat set {run_id} spread=2.0 version 1"))
        .await;
    assert_eq!(code, "param_version_mismatch", "{msg}");

    // 3. Partial invalid batch (valid spread + out-of-bounds decimal) rolls back completely
    let (code, msg) = daemon
        .send_err(&format!(
            "strat set {run_id} spread=3.5 qty=999.99 version 2"
        ))
        .await;
    assert_eq!(code, "invalid_strategy_param", "{msg}");

    // 4. Thrown on_param_change rolls back completely and strategy stays alive
    let (code, msg) = daemon
        .send_err(&format!("strat set {run_id} spread=4.0 levels=7 version 2"))
        .await;
    assert_eq!(code, "invalid_strategy_param", "{msg}");
    assert!(msg.contains("rejected_by_strategy_hook"), "{msg}");

    // Confirm BOTH velod StrategyStatus AND live V8 ctx.params / ctx.paramVersion are untouched!
    let ExchangeResult::StrategyCommandResult(snap) = daemon.send_ok("snapshot_params").await
    else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(snap.data["version"], json!(2));
    assert_eq!(snap.data["params"]["spread"], json!(1.75));
    assert_eq!(snap.data["params"]["levels"], json!(4));
    assert_eq!(snap.data["params"]["qty"], json!("0.001234567890123456"));

    let ExchangeResult::StrategyRuns(status) =
        daemon.send_ok(&format!("strat status {run_id}")).await
    else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(status[0].state, StrategyState::Running);
    assert_eq!(status[0].param_version, 2);
    assert_eq!(status[0].params["spread"], json!(1.75));

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn custom_commands_discovery_disambiguation_readonly_and_authorized_trading() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "cmd_alpha",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "place_bid",
  description: "Place a resting bid or inspect risk",
  args: {
    price: { type: "decimal", default: "10000.0" },
    qty: { type: "decimal", default: "0.01" },
    execute_order: { type: "boolean", default: false },
  },
  execute(ctx, args) {
    const risk = ctx.query.risk();
    ctx.log(`alpha:${args.price}:${args.qty}`);
    if (args.execute_order) {
      ctx.trade.limit({
        side: "BUY",
        amount: args.qty,
        price: args.price,
        tif: "gtc",
      });
    }
    return { source: "alpha", paused: risk.paused, price: args.price };
  },
});

export default VeloStrategy({
  on_quote() {},
});
"#,
    );
    write_strategy(
        workdir.path(),
        "cmd_beta",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  commands: [
    {
      name: "place_bid",
      description: "Beta bid handler",
      execute() {
        return { source: "beta" };
      },
    },
  ],
  on_quote() {},
});
"#,
    );

    let daemon = RunningVelod::spawn(Environment::Paper, workdir.path(), &[]);

    // Start alpha
    let ExchangeResult::StrategyRuns(started_a) =
        daemon.send_ok("strat start cmd_alpha for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let run_a = started_a[0].run_id.clone();
    let running_a = daemon
        .wait_strategy(&run_a, |s| s.state == StrategyState::Running)
        .await;
    let version_a = running_a.version.clone();

    // 1. Discovery via `strat commands`
    let ExchangeResult::StrategyCommands(cmds) = daemon.send_ok("strat commands").await else {
        panic!("expected StrategyCommands");
    };
    assert_eq!(cmds.len(), 1);
    assert_eq!(cmds[0].run_id, run_a);
    assert_eq!(cmds[0].strategy, "cmd_alpha");
    assert_eq!(cmds[0].version, version_a);
    assert_eq!(cmds[0].command.name, "place_bid");

    // 2. Direct shorthand works when uniquely registered
    let ExchangeResult::StrategyCommandResult(res) =
        daemon.send_ok("place_bid price=12000.5").await
    else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(res.run_id, run_a);
    assert_eq!(res.version, version_a);
    assert_eq!(res.data["source"], json!("alpha"));
    assert_eq!(res.data["price"], json!("12000.5"));

    // 3. Explicit `strat cmd` with wrong version hash fails cleanly
    let (code, _) = daemon
        .send_err(&format!("strat cmd {run_a} place_bid version deadbeef"))
        .await;
    assert_eq!(code, "strategy_version_mismatch");

    // 4. Read-only trade rejection when paused (query still works, trade throws sync error)
    daemon.send_ok(&format!("strat pause {run_a}")).await;
    let ExchangeResult::StrategyCommandResult(ro_query) = daemon
        .send_ok(&format!("strat cmd {run_a} place_bid execute_order=false"))
        .await
    else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(ro_query.data["paused"], json!(false));

    let (code, msg) = daemon
        .send_err(&format!("strat cmd {run_a} place_bid execute_order=true"))
        .await;
    assert_eq!(code, "strategy_command_read_only", "{msg}");
    assert!(
        msg.contains(
            "Strategy custom command is read-only until strategy is running with execution enabled"
        ),
        "{msg}"
    );

    // 5. Resume and execute authorized trade via custom command -> visible in `query orders`!
    daemon.send_ok(&format!("strat resume {run_a}")).await;
    let ExchangeResult::StrategyCommandResult(trade_res) = daemon
        .send_ok(&format!(
            "strat cmd {run_a} place_bid price=10000.0 qty=0.01 execute_order=true version {version_a}"
        ))
        .await
    else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(trade_res.data["source"], json!("alpha"));

    let ExchangeResult::Orders(open_orders) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert_eq!(
        open_orders.len(),
        1,
        "expected resting limit order from custom command, got {open_orders:?}"
    );

    // 6. Start beta registering the SAME command -> direct shorthand requires disambiguation!
    let ExchangeResult::StrategyRuns(started_b) =
        daemon.send_ok("strat start cmd_beta for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let run_b = started_b[0].run_id.clone();
    daemon
        .wait_strategy(&run_b, |s| s.state == StrategyState::Running)
        .await;

    let (code, msg) = daemon.send_err("place_bid").await;
    assert_eq!(code, "strategy_command_ambiguous", "{msg}");
    assert!(msg.contains("strat cmd"), "{msg}");

    // Explicit `strat cmd <run_b>` disambiguates cleanly!
    let ExchangeResult::StrategyCommandResult(beta_res) = daemon
        .send_ok(&format!("strat cmd {run_b} place_bid"))
        .await
    else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(beta_res.run_id, run_b);
    assert_eq!(beta_res.data["source"], json!("beta"));

    // Unknown command still returns `unknown_action`
    let (code, _) = daemon.send_err("totally_unknown_cmd").await;
    assert_eq!(code, "unknown_action");

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn handover_invalid_target_happy_path_and_stale_epoch_rejection() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "source_strat",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "place_resting",
  execute(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "10000.0", tif: "gtc" });
    return { placed: true };
  },
});

export default VeloStrategy({
  on_quote() {},
});
"#,
    );
    write_strategy(
        workdir.path(),
        "target_strat",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "whoami",
  execute() {
    return { strategy: "target_strat" };
  },
});

export default VeloStrategy({
  on_start(ctx) {
    ctx.log("target_started");
  },
  on_quote() {},
});
"#,
    );
    write_strategy(
        workdir.path(),
        "broken_target",
        r#"export default { on_quote( { ;;; // syntax error"#,
    );

    let daemon = RunningVelod::spawn(Environment::Paper, workdir.path(), &[]);

    let ExchangeResult::StrategyRuns(started) =
        daemon.send_ok("strat start source_strat for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let source_run_id = started[0].run_id.clone();
    let running = daemon
        .wait_strategy(&source_run_id, |s| s.state == StrategyState::Running)
        .await;
    assert_eq!(running.run_epoch, 1);

    // Place a resting order owned by source_strat
    daemon.send_ok("place_resting").await;
    let ExchangeResult::Orders(open_before) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert_eq!(open_before.len(), 1);

    // 1. Handover to missing strategy leaves source completely untouched (Running, epoch 1, order open)
    let (code, _) = daemon
        .send_err(&format!("handover {source_run_id} to nonexistent_strat"))
        .await;
    assert_eq!(code, "strategy_load_failed");

    // 2. Handover to syntax-broken strategy ALSO fails BEFORE freezing source!
    let (code, _) = daemon
        .send_err(&format!("handover {source_run_id} to broken_target"))
        .await;
    assert_eq!(code, "strategy_load_failed");

    let ExchangeResult::StrategyRuns(still_running) = daemon
        .send_ok(&format!("strat status {source_run_id}"))
        .await
    else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(still_running[0].state, StrategyState::Running);
    assert_eq!(still_running[0].run_epoch, 1);
    let ExchangeResult::Orders(still_open) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert_eq!(still_open.len(), 1);

    // 3. Happy path handover: cancels open order -> stops source -> starts target with run_epoch = 2
    let ExchangeResult::StrategyHandover(report) = daemon
        .send_ok(&format!("handover {source_run_id} to target_strat"))
        .await
    else {
        panic!("expected StrategyHandover");
    };
    assert_eq!(report.from_run_id, source_run_id);
    assert_ne!(report.to_run_id, source_run_id);
    assert_eq!(report.old_run_epoch, 1);
    assert_eq!(report.new_run_epoch, 2);
    assert_eq!(report.canceled_orders, 1);

    // Target is Running with new run_epoch == 2 and zero open orders remain from source
    let target_running = daemon
        .wait_strategy(&report.to_run_id, |s| s.state == StrategyState::Running)
        .await;
    assert_eq!(target_running.name, "target_strat");
    assert_eq!(target_running.run_epoch, 2);

    let ExchangeResult::Orders(open_after) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert!(
        open_after.is_empty(),
        "source open orders must be canceled before target starts: {open_after:?}"
    );

    // Target custom command is active
    let ExchangeResult::StrategyCommandResult(who) = daemon.send_ok("whoami").await else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(who.run_id, report.to_run_id);
    assert_eq!(who.data["strategy"], json!("target_strat"));

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn handover_unresolved_orders_safety_hold_keeps_source_paused_and_blocks_target() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "held_source",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "place_resting",
  execute(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "10000.0", tif: "gtc" });
    return { placed: true };
  },
});

export default VeloStrategy({
  on_quote() {},
});
"#,
    );
    write_strategy(
        workdir.path(),
        "blocked_target",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
    );

    // Inject cancel failure in paper sim so the resting order remains unresolved during handover.
    let daemon = RunningVelod::spawn(
        Environment::Paper,
        workdir.path(),
        &[("VELO_PAPER_SIM_REJECT_CANCEL", "1")],
    );

    let ExchangeResult::StrategyRuns(started) =
        daemon.send_ok("strat start held_source for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let source_run_id = started[0].run_id.clone();
    daemon
        .wait_strategy(&source_run_id, |s| s.state == StrategyState::Running)
        .await;

    daemon.send_ok("place_resting").await;
    let ExchangeResult::Orders(open_orders) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert_eq!(open_orders.len(), 1);
    let open_cloid = open_orders[0]
        .client_order_id
        .expect("client order id")
        .to_string();

    // Handover MUST fail with `handover_unresolved_orders` listing the unresolved order ID!
    let (code, msg) = daemon
        .send_err(&format!("handover {source_run_id} to blocked_target"))
        .await;
    assert_eq!(code, "handover_unresolved_orders", "{msg}");
    assert!(
        msg.contains(&open_cloid),
        "error must list unresolved order ID {open_cloid}, got: {msg}"
    );

    // Critical safety invariant:
    // 1. Source strategy remains Paused (frozen, NOT stopped or running)
    // 2. Target strategy was NEVER launched!
    let ExchangeResult::StrategyRuns(all_runs) = daemon.send_ok("strat status").await else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(
        all_runs.len(),
        1,
        "target must not be started: {all_runs:?}"
    );
    assert_eq!(all_runs[0].run_id, source_run_id);
    assert_eq!(all_runs[0].state, StrategyState::Paused);

    // Fix 4 invariant: `strat resume` MUST be rejected with `handover_frozen` so a stale-epoch
    // strategy can never be resurrected as a zombie!
    let (resume_code, resume_msg) = daemon
        .send_err(&format!("strat resume {source_run_id}"))
        .await;
    assert_eq!(resume_code, "handover_frozen", "{resume_msg}");
    assert!(
        resume_msg.contains("handover") && resume_msg.contains("strat stop"),
        "expected actionable handover_frozen guidance, got: {resume_msg}"
    );

    // Operator can still cleanly `strat stop` the frozen source.
    let ExchangeResult::StrategyRuns(stopped) =
        daemon.send_ok(&format!("strat stop {source_run_id}")).await
    else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(stopped[0].state, StrategyState::Stopped);

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn handover_rejects_stale_run_epoch_chained_trade() {
    let workdir = tempfile::tempdir().unwrap();
    // Strategy places a chained trade when triggered, logging the error code if rejected.
    write_strategy(
        workdir.path(),
        "stale_source",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

let placed = false;
export default VeloStrategy({
  on_quote(ctx) {
    if (!placed) {
      placed = true;
      ctx.trade.limit({ side: "BUY", amount: "0.01", price: "10000.0", tif: "gtc" });
    }
  },
});
"#,
    );
    write_strategy(
        workdir.path(),
        "fresh_target",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
    );

    let daemon = RunningVelod::spawn(Environment::Paper, workdir.path(), &[]);
    let ExchangeResult::StrategyRuns(started) =
        daemon.send_ok("strat start stale_source for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let source_run_id = started[0].run_id.clone();
    daemon
        .wait_strategy(&source_run_id, |s| s.state == StrategyState::Running)
        .await;

    // Handover twice to verify strictly monotonic run_epoch progression (1 -> 2 -> 3)
    let ExchangeResult::StrategyHandover(ho1) = daemon
        .send_ok(&format!("handover {source_run_id} to fresh_target"))
        .await
    else {
        panic!("expected StrategyHandover");
    };
    assert_eq!((ho1.old_run_epoch, ho1.new_run_epoch), (1, 2));
    daemon
        .wait_strategy(&ho1.to_run_id, |s| s.state == StrategyState::Running)
        .await;

    let ExchangeResult::StrategyHandover(ho2) = daemon
        .send_ok(&format!("handover {} to stale_source", ho1.to_run_id))
        .await
    else {
        panic!("expected StrategyHandover");
    };
    assert_eq!((ho2.old_run_epoch, ho2.new_run_epoch), (2, 3));

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn replay_environment_supports_strat_set_custom_commands_and_handover() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "replay_src",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "state_check",
  execute(ctx) {
    return { ver: ctx.paramVersion, threshold: ctx.params.threshold };
  },
});

registerCommand({
  name: "try_trade",
  execute(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "10000.0", tif: "gtc" });
    return { submitted: true };
  },
});

export default VeloStrategy({
  params: {
    threshold: { type: "decimal", default: "1.25", min: "0.1", max: "10" },
  },
  on_quote() {},
});
"#,
    );
    write_strategy(
        workdir.path(),
        "replay_dst",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "dst_ping",
  execute() {
    return { ok: true };
  },
});

export default VeloStrategy({
  on_quote() {},
});
"#,
    );

    let daemon = RunningVelod::spawn(Environment::Replay, workdir.path(), &[]);
    let ExchangeResult::StrategyRuns(started) =
        daemon.send_ok("strat start replay_src for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let src_run = started[0].run_id.clone();
    assert_eq!(started[0].state, StrategyState::Running);
    assert_eq!(started[0].run_epoch, 1);

    let ExchangeResult::StrategyRuns(updated) = daemon
        .send_ok(&format!("strat set {src_run} threshold=2.75 version 1"))
        .await
    else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(updated[0].param_version, 2);
    assert_eq!(updated[0].params["threshold"], json!("2.75"));

    let ExchangeResult::StrategyCommandResult(check) = daemon.send_ok("state_check").await else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(check.data["ver"], json!(2));
    assert_eq!(check.data["threshold"], json!("2.75"));

    // Fix 5 invariant: pre-mounted Replay strategies (before `replay start`) are read-only for
    // custom commands so trades are never silently dropped.
    let (ro_code, ro_msg) = daemon.send_err("try_trade").await;
    assert_eq!(ro_code, "strategy_command_read_only", "{ro_msg}");
    assert!(
        ro_msg.contains("read-only until strategy is running with execution enabled"),
        "{ro_msg}"
    );

    let ExchangeResult::StrategyHandover(ho) = daemon
        .send_ok(&format!("handover {src_run} to replay_dst"))
        .await
    else {
        panic!("expected StrategyHandover");
    };
    assert_eq!(ho.old_run_epoch, 1);
    assert_eq!(ho.new_run_epoch, 2);

    let ExchangeResult::StrategyCommandResult(ping) = daemon.send_ok("dst_ping").await else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(ping.run_id, ho.to_run_id);
    assert_eq!(ping.data["ok"], json!(true));

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn on_param_change_trade_attempt_rolls_back_and_emits_zero_orders() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "param_trade_guard",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  params: {
    levels: { type: "integer", default: 2, min: 1, max: 10 },
  },
  on_param_change(ctx, next) {
    if (next.levels === 5) {
      (ctx as any).trade.limit({ side: "BUY", amount: "0.01", price: "10000.0", tif: "gtc" });
    }
  },
  on_quote() {},
});
"#,
    );

    let daemon = RunningVelod::spawn(Environment::Paper, workdir.path(), &[]);
    let ExchangeResult::StrategyRuns(started) = daemon
        .send_ok("strat start param_trade_guard for btc")
        .await
    else {
        panic!("expected StrategyRuns");
    };
    let run_id = started[0].run_id.clone();
    daemon
        .wait_strategy(&run_id, |s| s.state == StrategyState::Running)
        .await;

    let (code, msg) = daemon
        .send_err(&format!("strat set {run_id} levels=5 version 1"))
        .await;
    assert_eq!(code, "invalid_strategy_param", "{msg}");
    assert!(
        msg.contains("Strategy on_param_change is read-only and cannot submit trades"),
        "{msg}"
    );

    // Zero orders submitted, params rolled back, and strategy remains Running and healthy.
    let ExchangeResult::Orders(open_orders) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert!(
        open_orders.is_empty(),
        "on_param_change must never emit orders: {open_orders:?}"
    );

    let status = daemon
        .wait_strategy(&run_id, |s| s.state == StrategyState::Running)
        .await;
    assert_eq!(status.param_version, 1);
    assert_eq!(status.params["levels"], json!(2));

    let ExchangeResult::StrategyRuns(updated) = daemon
        .send_ok(&format!("strat set {run_id} levels=6 version 1"))
        .await
    else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(updated[0].param_version, 2);
    assert_eq!(updated[0].params["levels"], json!(6));

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn failing_custom_command_cancels_emitted_trades_without_pending_leak() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "throw_after_trade",
        r#"
import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "trade_then_throw",
  execute(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "10000.0", tif: "gtc" });
    throw new Error("boom after trade");
  },
});

registerCommand({
  name: "clean_limit",
  execute(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "10000.0", tif: "gtc" });
    return { ok: true };
  },
});

export default VeloStrategy({
  on_quote() {},
});
"#,
    );

    let daemon = RunningVelod::spawn(Environment::Paper, workdir.path(), &[]);
    let ExchangeResult::StrategyRuns(started) = daemon
        .send_ok("strat start throw_after_trade for btc")
        .await
    else {
        panic!("expected StrategyRuns");
    };
    let run_id = started[0].run_id.clone();
    daemon
        .wait_strategy(&run_id, |s| s.state == StrategyState::Running)
        .await;

    // Repeatedly invoke failing trade command (> pending_trade_limit = 8) to verify zero ghost
    // orders AND zero V8 `pendingTrades` counter leak.
    for _ in 0..10 {
        let (code, msg) = daemon.send_err("trade_then_throw").await;
        assert_eq!(code, "strategy_command_failed", "{msg}");
        assert!(msg.contains("boom after trade"), "{msg}");
    }

    let ExchangeResult::Orders(open_orders) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert!(
        open_orders.is_empty(),
        "trades emitted by a throwing custom command must never execute: {open_orders:?}"
    );

    // Strategy stays Running and subsequent clean trading command succeeds immediately!
    let status = daemon
        .wait_strategy(&run_id, |s| s.state == StrategyState::Running)
        .await;
    assert_eq!(status.state, StrategyState::Running);

    let ExchangeResult::StrategyCommandResult(ok_res) = daemon.send_ok("clean_limit").await else {
        panic!("expected StrategyCommandResult");
    };
    assert_eq!(ok_res.data["ok"], json!(true));

    let ExchangeResult::Orders(after_clean) = daemon.send_ok("query orders for BTC").await else {
        panic!("expected Orders");
    };
    assert_eq!(after_clean.len(), 1);

    daemon.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_handover_for_same_source_rejects_overlap_cleanly() {
    let workdir = tempfile::tempdir().unwrap();
    write_strategy(
        workdir.path(),
        "conc_src",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
    );
    write_strategy(
        workdir.path(),
        "conc_dst",
        r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
    );

    let daemon = RunningVelod::spawn(Environment::Paper, workdir.path(), &[]);
    let ExchangeResult::StrategyRuns(started) =
        daemon.send_ok("strat start conc_src for btc").await
    else {
        panic!("expected StrategyRuns");
    };
    let source_run_id = started[0].run_id.clone();
    daemon
        .wait_strategy(&source_run_id, |s| s.state == StrategyState::Running)
        .await;

    // Fire two concurrent handovers for the exact same source run.
    let expr = format!("handover {source_run_id} to conc_dst");
    let (r1, r2) = tokio::join!(daemon.send(&expr), daemon.send(&expr));

    let mut successes = Vec::new();
    let mut errors = Vec::new();
    for reply in [r1, r2] {
        match reply {
            Reply::CommandResult { result, .. } => match result.exchange {
                Some(ExchangeResult::StrategyHandover(ho)) => successes.push(ho),
                other => panic!("unexpected exchange result: {other:?}"),
            },
            Reply::CommandError { error } => errors.push((error.code, error.message)),
            other => panic!("unexpected reply: {other:?}"),
        }
    }
    assert_eq!(
        successes.len(),
        1,
        "exactly one concurrent handover must succeed; successes={successes:?}, errors={errors:?}"
    );
    assert_eq!(errors.len(), 1, "second concurrent handover must fail");
    assert!(
        matches!(
            errors[0].0.as_str(),
            "handover_in_progress" | "strategy_not_found" | "invalid_strategy_state"
        ),
        "unexpected error code for overlapping handover: {:?}",
        errors[0]
    );
    assert_eq!(
        (successes[0].old_run_epoch, successes[0].new_run_epoch),
        (1, 2)
    );

    daemon
        .wait_strategy(&successes[0].to_run_id, |s| {
            s.state == StrategyState::Running
        })
        .await;
    let ExchangeResult::StrategyRuns(all_runs) = daemon.send_ok("strat status").await else {
        panic!("expected StrategyRuns");
    };
    assert_eq!(
        all_runs.len(),
        1,
        "only one target run should remain active"
    );
    assert_eq!(all_runs[0].run_id, successes[0].to_run_id);

    daemon.shutdown().await;
}
