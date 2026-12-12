//! End-to-end integration tests for PR 4:
//! - Single-entry `velo` connect-first-then-spawn singleton `velod` management
//! - Multi-client concurrent sharing (shared state, independent local `use <symbol>`)
//! - `velo start` / `velo stop` / `velo status` control subcommands & conflict protection
//! - Concurrent cold-start race convergence & deadlock-free `Shutdown`
//! - Unified `<velo_data_dir>`, namespace isolation, >10 MiB log rotation, legacy cwd DB guard,
//!   and fast startup failure diagnostics with log tail.

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver},
    },
    thread,
    time::{Duration, Instant},
};

use tempfile::TempDir;
use tokio::time::timeout;
use velo_command::{
    data_dir::{DEFAULT_LOG_ROTATE_BYTES, daemon_log_path_in, rotated_log_path},
    ipc::{Endpoint, connect, endpoint_in_use, read_frame, write_frame},
    protocol::{ControlRequest, DaemonInfo, Environment, IpcRequest, Reply, Request},
};

static NEXT_NS: AtomicUsize = AtomicUsize::new(0);
const WAIT: Duration = Duration::from_secs(20);

fn next_namespace(prefix: &str) -> String {
    format!(
        "pr4-{prefix}-{}-{}",
        std::process::id(),
        NEXT_NS.fetch_add(1, Ordering::Relaxed)
    )
}

fn velo_bin() -> PathBuf {
    let name = format!("velo{}", std::env::consts::EXE_SUFFIX);
    let executable = std::env::var_os("VELO_TEST_CLI")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_BIN_EXE_velod")).with_file_name(name));
    assert!(
        executable.is_file(),
        "build velo-cli before running pr4 tests: expected {}",
        executable.display()
    );
    executable
}

fn velo_cmd(namespace: &str, data_dir: &Path) -> Command {
    let mut cmd = Command::new(velo_bin());
    cmd.env("VELO_IPC_NAMESPACE", namespace)
        .env("VELO_DATA_DIR", data_dir)
        .env("VELO_ALIASES_FILE", data_dir.join("aliases.json"));
    cmd
}

struct DaemonCleanup {
    namespace: String,
    data_dir: PathBuf,
    environments: Vec<Environment>,
}

impl DaemonCleanup {
    fn new(namespace: &str, data_dir: &Path, environments: &[Environment]) -> Self {
        Self {
            namespace: namespace.to_owned(),
            data_dir: data_dir.to_path_buf(),
            environments: environments.to_vec(),
        }
    }
}

impl Drop for DaemonCleanup {
    fn drop(&mut self) {
        for &env in &self.environments {
            let _ = velo_cmd(&self.namespace, &self.data_dir)
                .args(["stop", "--environment", env.as_str()])
                .output();
        }
    }
}

fn run_velo(namespace: &str, data_dir: &Path, args: &[&str]) -> Output {
    velo_cmd(namespace, data_dir)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("run velo")
}

fn query_daemon_info_blocking(environment: Environment, namespace: &str) -> Option<DaemonInfo> {
    let endpoint = Endpoint::with_namespace(environment, namespace).unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut stream = match connect(&endpoint).await {
                Ok(stream) => stream,
                Err(_) => return None,
            };
            write_frame(
                &mut stream,
                &IpcRequest::Control(ControlRequest::DaemonInfo),
            )
            .await
            .unwrap();
            match read_frame::<_, Reply>(&mut stream).await.unwrap() {
                Some(Reply::DaemonInfo { info }) => Some(info),
                other => panic!("unexpected reply to daemon_info: {other:?}"),
            }
        })
}

struct InteractiveCli {
    child: Child,
    stdout: Receiver<String>,
}

impl InteractiveCli {
    fn spawn(namespace: &str, data_dir: &Path, args: &[&str]) -> Self {
        let mut child = velo_cmd(namespace, data_dir)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn interactive velo");
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self { child, stdout: rx }
    }

    fn send(&mut self, line: &str) {
        let stdin = self.child.stdin.as_mut().unwrap();
        writeln!(stdin, "{line}").unwrap();
        stdin.flush().unwrap();
    }

    fn wait_stdout_contains(&self, needle: &str) -> String {
        let deadline = Instant::now() + WAIT;
        let mut seen = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.stdout.recv_timeout(remaining) {
                Ok(line) => {
                    seen.push(line.clone());
                    if line.contains(needle) {
                        return seen.join("\n");
                    }
                }
                Err(err) => panic!(
                    "timed out waiting for stdout containing {needle:?} ({err}); saw:\n{}",
                    seen.join("\n")
                ),
            }
        }
    }

    fn close(mut self) -> (std::process::ExitStatus, String) {
        self.send("exit");
        drop(self.child.stdin.take());
        let deadline = Instant::now() + WAIT;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "interactive velo did not exit");
            thread::sleep(Duration::from_millis(10));
        };
        let mut stderr = String::new();
        if let Some(mut err) = self.child.stderr.take() {
            let _ = err.read_to_string(&mut stderr);
        }
        (status, stderr)
    }
}

impl Drop for InteractiveCli {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[test]
fn auto_start_replay_multi_client_sharing_and_stop_restart_without_race() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("replay-share");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Replay]);

    let status_before = run_velo(&ns, data_dir.path(), &["status", "--environment", "replay"]);
    assert!(status_before.status.success());
    assert!(
        String::from_utf8_lossy(&status_before.stdout).contains("not running"),
        "{}",
        String::from_utf8_lossy(&status_before.stdout)
    );

    // 1st velo auto-spawns detached singleton `velod --environment replay` (read-only, no --execute).
    let first = run_velo(
        &ns,
        data_dir.path(),
        &["--environment", "replay", "replay status"],
    );
    assert!(
        first.status.success(),
        "first auto-start failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(
        String::from_utf8_lossy(&first.stdout).contains("Replay idle"),
        "{}",
        String::from_utf8_lossy(&first.stdout)
    );

    let info = query_daemon_info_blocking(Environment::Replay, &ns)
        .expect("daemon should be running after auto-start");
    assert_eq!(info.environment, Environment::Replay);
    assert!(
        !info.execute_enabled,
        "auto-start must never pass --execute"
    );
    assert!(!info.offline);
    assert_eq!(info.book_feed, "l2Book");
    assert_eq!(info.max_order_submit_rate, None);
    assert_eq!(info.max_order_modify_rate, None);
    let expected_log = daemon_log_path_in(data_dir.path(), Environment::Replay, Some(&ns)).unwrap();
    assert_eq!(
        info.log_path.as_deref(),
        Some(expected_log.to_string_lossy().as_ref())
    );
    assert!(
        expected_log.is_file(),
        "daemon log must exist at {}",
        expected_log.display()
    );

    // 2nd & 3rd concurrent velo sessions attach to the same singleton velod with independent `use`.
    let mut cli2 = InteractiveCli::spawn(&ns, data_dir.path(), &["--environment", "replay"]);
    let mut cli3 = InteractiveCli::spawn(&ns, data_dir.path(), &["--environment", "replay"]);

    cli2.send("use btc");
    cli2.wait_stdout_contains("BTC-USD-PERP.HYPERLIQUID");
    cli2.send("query instrument");
    cli2.wait_stdout_contains("BTC-USD-PERP.HYPERLIQUID");

    // Client 3 does NOT inherit client 2's instrument selection.
    cli3.send("query instrument");
    cli3.send("replay status");
    cli3.wait_stdout_contains("Replay idle");

    // Client 3 sets and clears its own selection without disturbing client 2.
    cli3.send("use btc");
    cli3.wait_stdout_contains("BTC-USD-PERP.HYPERLIQUID");
    cli3.send("use --clear");
    cli3.wait_stdout_contains("use --clear");

    // Closing client 2 leaves velod and client 3 completely unaffected.
    let (cli2_status, cli2_stderr) = cli2.close();
    assert!(cli2_status.success(), "{cli2_stderr}");
    assert_eq!(
        query_daemon_info_blocking(Environment::Replay, &ns)
            .unwrap()
            .pid,
        info.pid
    );

    cli3.send("replay status");
    cli3.wait_stdout_contains("Replay idle");
    let (_cli3_status, cli3_stderr) = cli3.close();
    assert!(
        cli3_stderr.contains("instrument_required"),
        "expected client 3 without `use` to receive instrument_required: {cli3_stderr}"
    );

    // `velo status` reports the same singleton PID.
    let status_running = run_velo(&ns, data_dir.path(), &["status", "--environment", "replay"]);
    assert!(status_running.status.success());
    let status_out = String::from_utf8_lossy(&status_running.stdout);
    assert!(status_out.contains(&info.pid.to_string()), "{status_out}");
    assert!(status_out.contains("running"), "{status_out}");

    // `velo stop` releases the endpoint cleanly and an immediate `velo start --execute` succeeds.
    let stopped = run_velo(&ns, data_dir.path(), &["stop", "--environment", "replay"]);
    assert!(
        stopped.status.success(),
        "{}",
        String::from_utf8_lossy(&stopped.stderr)
    );
    let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
    let still_in_use = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(endpoint_in_use(&endpoint))
        .unwrap();
    assert!(
        !still_in_use,
        "endpoint should be released before velo stop returns"
    );

    let restarted = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "replay", "--execute"],
    );
    assert!(
        restarted.status.success(),
        "immediate restart failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&restarted.stdout),
        String::from_utf8_lossy(&restarted.stderr)
    );
    let exec_info = query_daemon_info_blocking(Environment::Replay, &ns).unwrap();
    assert!(exec_info.execute_enabled);
    assert_ne!(exec_info.pid, info.pid);

    // Shared replay state across separate velo processes.
    let set_balance = run_velo(
        &ns,
        data_dir.path(),
        &["--environment", "replay", "replay account balance 25000"],
    );
    assert!(
        set_balance.status.success(),
        "{}",
        String::from_utf8_lossy(&set_balance.stderr)
    );
    let check_balance = run_velo(
        &ns,
        data_dir.path(),
        &["--environment", "replay", "replay status"],
    );
    assert!(check_balance.status.success());
    assert!(
        String::from_utf8_lossy(&check_balance.stdout).contains("25000"),
        "{}",
        String::from_utf8_lossy(&check_balance.stdout)
    );
}

#[test]
fn paper_multi_client_shares_risk_and_strategies_and_default_stop_targets_paper_only() {
    let data_dir = TempDir::new().unwrap();
    let strategy_dir = TempDir::new().unwrap();
    fs::write(
        strategy_dir.path().join("observe_btc.ts"),
        r#"
export default {
  on_start(ctx) { ctx.log("shared-paper-started"); },
  on_quote(ctx) { ctx.log("quote"); },
};
"#,
    )
    .unwrap();

    let ns = next_namespace("paper-share");
    let _cleanup = DaemonCleanup::new(
        &ns,
        data_dir.path(),
        &[Environment::Paper, Environment::Replay],
    );

    // Start both a paper daemon (offline simulated LiveNode) and a replay daemon in the same namespace.
    let paper_start = velo_cmd(&ns, data_dir.path())
        .env("VELO_PAPER_SIM", "1")
        .env("VELO_STRATEGY_DIR", strategy_dir.path())
        .args(["start", "--environment", "paper", "--offline"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        paper_start.status.success(),
        "paper start failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&paper_start.stdout),
        String::from_utf8_lossy(&paper_start.stderr)
    );

    let replay_start = run_velo(&ns, data_dir.path(), &["start", "--environment", "replay"]);
    assert!(
        replay_start.status.success(),
        "{}",
        String::from_utf8_lossy(&replay_start.stderr)
    );

    let paper_info = query_daemon_info_blocking(Environment::Paper, &ns).unwrap();
    let replay_info = query_daemon_info_blocking(Environment::Replay, &ns).unwrap();
    assert_ne!(paper_info.pid, replay_info.pid);
    assert_eq!(
        paper_info.max_order_submit_rate.as_deref(),
        Some("100/00:00:01")
    );
    assert_eq!(
        paper_info.max_order_modify_rate.as_deref(),
        Some("100/00:00:01")
    );
    assert_eq!(replay_info.max_order_submit_rate, None);
    assert_eq!(replay_info.max_order_modify_rate, None);

    // Two concurrent interactive paper clients share risk pause state & strategy list.
    let mut cli_a = InteractiveCli::spawn(&ns, data_dir.path(), &["--environment", "paper"]);
    let mut cli_b = InteractiveCli::spawn(&ns, data_dir.path(), &["--environment", "paper"]);

    cli_a.send("halt");
    cli_a.wait_stdout_contains("Trading Pause");
    cli_b.send("query risk");
    let risk_b = cli_b.wait_stdout_contains("On");
    assert!(risk_b.contains("Trading Pause"), "{risk_b}");

    cli_b.send("resume");
    cli_b.wait_stdout_contains("Off");
    cli_a.send("query risk");
    cli_a.wait_stdout_contains("Off");

    // Client A starts a strategy -> Client B immediately observes it in `strat status`.
    cli_a.send("strat start observe_btc for btc");
    cli_a.wait_stdout_contains("observe_btc");
    cli_b.send("strat status");
    cli_b.wait_stdout_contains("observe_btc");

    // Independent local `use` + REPL does NOT intercept `stop` as daemon stop.
    cli_a.send("use btc");
    cli_a.wait_stdout_contains("BTC-USD-PERP.HYPERLIQUID");
    cli_a.send("stop");
    // Daemon must still be running after typing `stop` inside REPL!
    cli_b.send("query instruments");
    cli_b.wait_stdout_contains("BTC-USD-PERP.HYPERLIQUID");
    assert_eq!(
        query_daemon_info_blocking(Environment::Paper, &ns)
            .unwrap()
            .pid,
        paper_info.pid
    );

    let (_status_a, stderr_a) = cli_a.close();
    assert!(
        stderr_a.contains("incomplete_input") || stderr_a.contains("unknown_action"),
        "expected REPL `stop` to be treated as DSL, got: {stderr_a}"
    );
    let (status_b, stderr_b) = cli_b.close();
    assert!(status_b.success(), "{stderr_b}");

    // `velo stop` without `--environment` defaults to paper and must NOT touch replay.
    let stop_default = run_velo(&ns, data_dir.path(), &["stop"]);
    assert!(
        stop_default.status.success(),
        "{}",
        String::from_utf8_lossy(&stop_default.stderr)
    );
    assert!(query_daemon_info_blocking(Environment::Paper, &ns).is_none());
    assert_eq!(
        query_daemon_info_blocking(Environment::Replay, &ns)
            .unwrap()
            .pid,
        replay_info.pid,
        "default `velo stop` must never stop non-paper environments"
    );

    // Immediate restart of paper succeeds without endpoint race.
    let restart_paper = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--offline"],
    );
    assert!(
        restart_paper.status.success(),
        "{}",
        String::from_utf8_lossy(&restart_paper.stderr)
    );
    let offline_paper_info = query_daemon_info_blocking(Environment::Paper, &ns).unwrap();
    assert_eq!(offline_paper_info.max_order_submit_rate, None);
    assert_eq!(offline_paper_info.max_order_modify_rate, None);
}

#[test]
fn mainnet_auto_start_never_passes_execute_and_offline_mainnet_reports_readonly() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("mainnet-readonly");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Mainnet]);

    // 1. Intercept auto-start argv via a tiny platform shim to prove `--execute` is never passed.
    let recorded_argv = data_dir.path().join("recorded-argv.txt");
    #[cfg(windows)]
    let shim_path = {
        let path = data_dir.path().join("fake-velod.cmd");
        fs::write(
            &path,
            format!(
                "@echo off\r\necho %* > \"{}\"\r\necho shim-sentinel >&2\r\nexit /b 1\r\n",
                recorded_argv.display()
            ),
        )
        .unwrap();
        path
    };
    #[cfg(unix)]
    let shim_path = {
        use std::os::unix::fs::PermissionsExt;
        let path = data_dir.path().join("fake-velod.sh");
        fs::write(
            &path,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"{}\"\necho shim-sentinel >&2\nexit 1\n",
                recorded_argv.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    };

    let started = Instant::now();
    let auto = velo_cmd(&ns, data_dir.path())
        .env("VELO_DAEMON_BIN", &shim_path)
        .args(["--environment", "mainnet", "query quote"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!auto.status.success());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "failed auto-start should fail fast instead of waiting 25s"
    );
    let argv_text = fs::read_to_string(&recorded_argv).expect("shim should have recorded argv");
    assert!(argv_text.contains("--environment mainnet"), "{argv_text}");
    assert!(
        !argv_text.contains("--execute"),
        "mainnet auto-start must NEVER pass --execute: {argv_text}"
    );
    let stderr = String::from_utf8_lossy(&auto.stderr);
    assert!(stderr.contains("shim-sentinel"), "{stderr}");

    // 2. Real mainnet velod in offline read-only mode reports execute_enabled=false.
    let start_ro = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "mainnet", "--offline"],
    );
    assert!(
        start_ro.status.success(),
        "{}",
        String::from_utf8_lossy(&start_ro.stderr)
    );
    let info = query_daemon_info_blocking(Environment::Mainnet, &ns).unwrap();
    assert_eq!(info.environment, Environment::Mainnet);
    assert!(!info.execute_enabled);
    assert!(info.offline);
    assert_eq!(info.max_order_submit_rate, None);
    assert_eq!(info.max_order_modify_rate, None);
}

#[test]
fn conflicting_velo_start_refuses_without_killing_existing_daemon() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("conflict");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Testnet]);

    let initial = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "testnet", "--offline"],
    );
    assert!(
        initial.status.success(),
        "{}",
        String::from_utf8_lossy(&initial.stderr)
    );
    let original = query_daemon_info_blocking(Environment::Testnet, &ns).unwrap();
    assert!(!original.execute_enabled);
    assert!(original.offline);
    assert_eq!(original.book_feed, "l2Book");

    // 1. Different execute/offline -> refuse cleanly.
    let diff_execute = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "testnet", "--execute"],
    );
    assert!(!diff_execute.status.success());
    let stderr = String::from_utf8_lossy(&diff_execute.stderr);
    assert!(
        stderr.contains("velo stop --environment testnet"),
        "{stderr}"
    );

    // 2. Different book_feed -> refuse cleanly.
    let diff_feed = run_velo(
        &ns,
        data_dir.path(),
        &[
            "start",
            "--environment",
            "testnet",
            "--offline",
            "--book-feed",
            "l2",
        ],
    );
    assert!(!diff_feed.status.success());
    let stderr = String::from_utf8_lossy(&diff_feed.stderr);
    assert!(
        stderr.contains("velo stop --environment testnet"),
        "{stderr}"
    );

    // 3. Different offline flag -> refuse cleanly.
    let diff_offline = run_velo(&ns, data_dir.path(), &["start", "--environment", "testnet"]);
    assert!(!diff_offline.status.success());
    let stderr = String::from_utf8_lossy(&diff_offline.stderr);
    assert!(
        stderr.contains("velo stop --environment testnet"),
        "{stderr}"
    );

    // Original daemon must still be alive with the exact same PID!
    let still_running = query_daemon_info_blocking(Environment::Testnet, &ns).unwrap();
    assert_eq!(still_running.pid, original.pid);

    // Matching start succeeds cleanly and reports already running.
    let matching = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "testnet", "--offline"],
    );
    assert!(
        matching.status.success(),
        "{}",
        String::from_utf8_lossy(&matching.stderr)
    );
    assert!(
        String::from_utf8_lossy(&matching.stdout).contains("already running"),
        "{}",
        String::from_utf8_lossy(&matching.stdout)
    );
    assert_eq!(
        query_daemon_info_blocking(Environment::Testnet, &ns)
            .unwrap()
            .pid,
        original.pid
    );
}

#[test]
fn concurrent_cold_start_converges_on_a_single_velod() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("cold-race");
    let _cleanup = DaemonCleanup::new(
        &ns,
        data_dir.path(),
        &[Environment::Replay, Environment::Paper],
    );

    // 1. Concurrent cold-start via auto-start (`velo --environment replay replay status`).
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let barrier = Arc::clone(&barrier);
        let ns = ns.clone();
        let data_dir = data_dir.path().to_path_buf();
        handles.push(thread::spawn(move || {
            barrier.wait();
            run_velo(
                &ns,
                &data_dir,
                &["--environment", "replay", "replay status"],
            )
        }));
    }
    for handle in handles {
        let out = handle.join().unwrap();
        assert!(
            out.status.success(),
            "concurrent auto-start failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("Replay idle"),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    let winner = query_daemon_info_blocking(Environment::Replay, &ns).unwrap();
    assert!(winner.pid > 0);

    // 2. Concurrent cold-start via `velo start --environment paper --offline`.
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let mut start_handles = Vec::new();
    for _ in 0..3 {
        let barrier = Arc::clone(&barrier);
        let ns = ns.clone();
        let data_dir = data_dir.path().to_path_buf();
        start_handles.push(thread::spawn(move || {
            barrier.wait();
            run_velo(
                &ns,
                &data_dir,
                &["start", "--environment", "paper", "--offline"],
            )
        }));
    }
    let mut outputs = Vec::new();
    for handle in start_handles {
        let out = handle.join().unwrap();
        assert!(
            out.status.success(),
            "concurrent velo start failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        outputs.push(String::from_utf8_lossy(&out.stdout).into_owned());
    }
    let paper_winner = query_daemon_info_blocking(Environment::Paper, &ns).unwrap();
    let expected_pid = format!("pid={}", paper_winner.pid);
    let mut started_count = 0;
    let mut already_running_count = 0;
    for out in &outputs {
        assert!(
            out.contains(&expected_pid),
            "every concurrent starter should converge on {expected_pid}, got: {out}"
        );
        if out.contains("started velod") {
            started_count += 1;
        }
        if out.contains("is already running") {
            already_running_count += 1;
        }
    }
    assert_eq!(
        started_count, 1,
        "exactly one concurrent launcher should report starting the daemon: {outputs:?}"
    );
    assert_eq!(
        already_running_count, 2,
        "remaining concurrent launchers should converge as already running: {outputs:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_under_concurrent_active_connections_completes_without_deadlock() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("shutdown-concurrent");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Paper]);

    let start = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--offline"],
    );
    assert!(
        start.status.success(),
        "{}",
        String::from_utf8_lossy(&start.stderr)
    );

    let endpoint = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
    let mut idle_streams = Vec::new();
    for _ in 0..8 {
        idle_streams.push(connect(&endpoint).await.unwrap());
    }

    // Also run an active command connection right before stopping.
    let mut active = connect(&endpoint).await.unwrap();
    write_frame(
        &mut active,
        &Request {
            expression: "query instruments".into(),
            instrument: None,
            workdir: None,
        },
    )
    .await
    .unwrap();
    let reply: Reply = timeout(WAIT, read_frame(&mut active))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(reply, Reply::CommandResult { .. }));

    // Trigger `velo stop` while 8 idle connections still hold handles.
    let ns_stop = ns.clone();
    let data_dir_stop = data_dir.path().to_path_buf();
    let stop_handle = thread::spawn(move || {
        let started = Instant::now();
        let output = run_velo(
            &ns_stop,
            &data_dir_stop,
            &["stop", "--environment", "paper"],
        );
        (output, started.elapsed())
    });

    let (stop_out, elapsed) = stop_handle.join().unwrap();
    assert!(
        stop_out.status.success(),
        "velo stop failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&stop_out.stdout),
        String::from_utf8_lossy(&stop_out.stderr)
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "shutdown under concurrent connections took too long: {elapsed:?}"
    );
    assert!(!endpoint_in_use(&endpoint).await.unwrap());
    drop((idle_streams, active));
}

#[test]
fn log_rotation_fast_crash_diagnosis_and_legacy_cwd_db_guard() {
    // 1. >10 MiB log rotates to `.1` on spawn.
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("log-rotate");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Replay]);

    let log_path = daemon_log_path_in(data_dir.path(), Environment::Replay, Some(&ns)).unwrap();
    fs::create_dir_all(log_path.parent().unwrap()).unwrap();
    let oversize = vec![b'A'; (DEFAULT_LOG_ROTATE_BYTES + 1024) as usize];
    fs::write(&log_path, &oversize).unwrap();

    let started = run_velo(
        &ns,
        data_dir.path(),
        &["--environment", "replay", "replay status"],
    );
    assert!(
        started.status.success(),
        "{}",
        String::from_utf8_lossy(&started.stderr)
    );
    let backup = rotated_log_path(&log_path);
    assert!(
        backup.is_file(),
        "expected rotated backup at {}",
        backup.display()
    );
    assert_eq!(fs::metadata(&backup).unwrap().len(), oversize.len() as u64);
    assert!(
        fs::metadata(&log_path).unwrap().len() < DEFAULT_LOG_ROTATE_BYTES,
        "new log file should be freshly created after rotation"
    );

    // 2. Misconfigured `velod` startup fails fast with log tail (does not wait 25s).
    let fail_ns = next_namespace("fast-fail");
    let started_at = Instant::now();
    let failed = run_velo(
        &fail_ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--execute"],
    );
    assert!(!failed.status.success());
    assert!(
        started_at.elapsed() < Duration::from_secs(5),
        "misconfigured velod startup should fail fast, took {:?}",
        started_at.elapsed()
    );
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(
        stderr.contains("invalid_execution_environment") && stderr.contains("--execute requires"),
        "expected log tail in error, got:\n{stderr}"
    );

    // 3. Legacy cwd `.velo-testnet.sqlite3` guard refuses silent empty DB creation.
    let legacy_cwd = TempDir::new().unwrap();
    let legacy_data = TempDir::new().unwrap();
    fs::write(
        legacy_cwd.path().join(".velo-testnet.sqlite3"),
        b"legacy-db",
    )
    .unwrap();

    let legacy_out = Command::new(env!("CARGO_BIN_EXE_velod"))
        .current_dir(legacy_cwd.path())
        .env("VELO_DATA_DIR", legacy_data.path())
        .env_remove("VELO_IPC_NAMESPACE")
        .env(
            "HYPERLIQUID_TESTNET_PK",
            "0x1111111111111111111111111111111111111111111111111111111111111111",
        )
        .env(
            "HYPERLIQUID_ACCOUNT_ADDRESS",
            "0x0000000000000000000000000000000000000001",
        )
        .args(["--environment", "testnet", "--execute"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!legacy_out.status.success());
    let legacy_stderr = String::from_utf8_lossy(&legacy_out.stderr);
    assert!(
        legacy_stderr.contains("legacy_intent_db_migration_required")
            && legacy_stderr.contains(".velo-testnet.sqlite3")
            && legacy_stderr.contains("velo-testnet.sqlite3"),
        "{legacy_stderr}"
    );
    assert!(
        !legacy_data
            .path()
            .join("state")
            .join("velo-testnet.sqlite3")
            .exists(),
        "must not silently create an empty DB when legacy cwd DB is present"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn delayed_bound_listener_converges_for_velo_start_and_enforces_compatibility() {
    use velo_command::ipc::LocalListener;

    let data_dir = TempDir::new().unwrap();

    // Helper: bind a LocalListener, sleep 750ms (> 500ms PROBE_ATTEMPT_TIMEOUT), then serve DaemonInfo.
    async fn spawn_delayed_server(
        endpoint: Endpoint,
        info: DaemonInfo,
    ) -> tokio::task::JoinHandle<()> {
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(750)).await;
            let reply = Reply::DaemonInfo { info };
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                let Ok(Ok(mut stream)) = timeout(Duration::from_secs(2), listener.accept()).await
                else {
                    break;
                };
                if let Ok(Some(IpcRequest::Control(ControlRequest::DaemonInfo))) =
                    read_frame::<_, IpcRequest>(&mut stream).await
                    && write_frame(&mut stream, &reply).await.is_ok()
                {
                    return;
                }
            }
            panic!("delayed listener never served DaemonInfo to velo start");
        })
    }

    // 1. Compatible `velo start` waits past 500ms and converges cleanly.
    let ns_ok = next_namespace("delayed-start-ok");
    let endpoint_ok = Endpoint::with_namespace(Environment::Testnet, &ns_ok).unwrap();
    let info_ok = DaemonInfo {
        pid: 424242,
        environment: Environment::Testnet,
        execute_enabled: false,
        offline: true,
        book_feed: "l2Book".into(),
        log_path: None,
        max_order_notional: None,
        max_market_exposure: None,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
        ws_action_inflight: None,
        db_health: None,
    };
    let server_ok = spawn_delayed_server(endpoint_ok, info_ok).await;
    let ns_ok_cli = ns_ok.clone();
    let dir_ok = data_dir.path().to_path_buf();
    let start_ok = tokio::task::spawn_blocking(move || {
        run_velo(
            &ns_ok_cli,
            &dir_ok,
            &["start", "--environment", "testnet", "--offline"],
        )
    })
    .await
    .unwrap();
    server_ok.await.unwrap();
    assert!(
        start_ok.status.success(),
        "compatible velo start against delayed listener failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&start_ok.stdout),
        String::from_utf8_lossy(&start_ok.stderr)
    );
    let stdout_ok = String::from_utf8_lossy(&start_ok.stdout);
    assert!(
        stdout_ok.contains("already running") && stdout_ok.contains("pid=424242"),
        "{stdout_ok}"
    );

    // 2. Incompatible `velo start` waits past 500ms, converges, and refuses cleanly.
    let ns_bad = next_namespace("delayed-start-conflict");
    let endpoint_bad = Endpoint::with_namespace(Environment::Testnet, &ns_bad).unwrap();
    let info_bad = DaemonInfo {
        pid: 434343,
        environment: Environment::Testnet,
        execute_enabled: false,
        offline: true,
        book_feed: "l2Book".into(),
        log_path: None,
        max_order_notional: None,
        max_market_exposure: None,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
        ws_action_inflight: None,
        db_health: None,
    };
    let server_bad = spawn_delayed_server(endpoint_bad, info_bad).await;
    let ns_bad_cli = ns_bad.clone();
    let dir_bad = data_dir.path().to_path_buf();
    let start_bad = tokio::task::spawn_blocking(move || {
        run_velo(
            &ns_bad_cli,
            &dir_bad,
            &["start", "--environment", "testnet", "--execute"],
        )
    })
    .await
    .unwrap();
    server_bad.await.unwrap();
    assert!(!start_bad.status.success());
    let stderr_bad = String::from_utf8_lossy(&start_bad.stderr);
    assert!(
        stderr_bad.contains("velo stop --environment testnet"),
        "{stderr_bad}"
    );

    // 3. Normal DSL command (`replay status`) against a listener delayed >600ms past
    //    `PROBE_ATTEMPT_TIMEOUT` waits cleanly via DaemonInfo and succeeds without timing out.
    let ns_dsl = next_namespace("delayed-dsl");
    let endpoint_dsl = Endpoint::with_namespace(Environment::Replay, &ns_dsl).unwrap();
    let mut dsl_listener = LocalListener::bind(&endpoint_dsl).unwrap();
    let dsl_server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(750)).await;
        let info_reply = Reply::DaemonInfo {
            info: DaemonInfo {
                pid: 444444,
                environment: Environment::Replay,
                execute_enabled: false,
                offline: false,
                book_feed: "l2Book".into(),
                log_path: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
                ws_action_inflight: None,
                db_health: None,
            },
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut served_info = false;
        while Instant::now() < deadline {
            let Ok(Ok(mut stream)) = timeout(Duration::from_secs(2), dsl_listener.accept()).await
            else {
                break;
            };
            match read_frame::<_, IpcRequest>(&mut stream).await {
                Ok(Some(IpcRequest::Control(ControlRequest::DaemonInfo))) => {
                    if write_frame(&mut stream, &info_reply).await.is_ok() {
                        served_info = true;
                    }
                }
                Ok(Some(IpcRequest::Command(req))) => {
                    assert_eq!(req.expression, "replay status");
                    let reply = Reply::CommandResult {
                        simulated: false,
                        result: velo_command::protocol::CommandResult {
                            command: velo_command::dsl::compile("replay status").unwrap(),
                            limit: None,
                            quote: None,
                            market_estimate: None,
                            exchange: Some(velo_command::protocol::ExchangeResult::ReplayStatus(
                                velo_command::protocol::ReplayStatus::default(),
                            )),
                        },
                    };
                    write_frame(&mut stream, &reply).await.unwrap();
                    assert!(
                        served_info,
                        "DSL command should wait for DaemonInfo readiness first"
                    );
                    return;
                }
                _ => {}
            }
        }
        panic!("delayed listener never served both DaemonInfo and replay status");
    });
    let ns_dsl_cli = ns_dsl.clone();
    let dir_dsl = data_dir.path().to_path_buf();
    let dsl_out = tokio::task::spawn_blocking(move || {
        run_velo(
            &ns_dsl_cli,
            &dir_dsl,
            &["--environment", "replay", "replay status"],
        )
    })
    .await
    .unwrap();
    dsl_server.await.unwrap();
    assert!(
        dsl_out.status.success(),
        "normal DSL command against delayed listener failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&dsl_out.stdout),
        String::from_utf8_lossy(&dsl_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&dsl_out.stdout).contains("Replay idle"),
        "{}",
        String::from_utf8_lossy(&dsl_out.stdout)
    );
}

#[test]
fn concurrent_cold_start_serializes_log_rotation_with_existing_backup() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("concurrent-rotate");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Replay]);

    let log_path = daemon_log_path_in(data_dir.path(), Environment::Replay, Some(&ns)).unwrap();
    let backup_path = rotated_log_path(&log_path);
    fs::create_dir_all(log_path.parent().unwrap()).unwrap();

    // Pre-populate both an existing `.1` backup and an oversized (>10 MiB) active log.
    fs::write(&backup_path, b"previous-backup-content").unwrap();
    let oversize = vec![b'R'; (DEFAULT_LOG_ROTATE_BYTES + 2048) as usize];
    fs::write(&log_path, &oversize).unwrap();

    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let barrier = Arc::clone(&barrier);
        let ns = ns.clone();
        let data_dir = data_dir.path().to_path_buf();
        handles.push(thread::spawn(move || {
            barrier.wait();
            run_velo(
                &ns,
                &data_dir,
                &["--environment", "replay", "replay status"],
            )
        }));
    }
    for handle in handles {
        let out = handle.join().unwrap();
        assert!(
            out.status.success(),
            "concurrent cold-start with log rotation failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("Replay idle"),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }

    assert!(backup_path.is_file(), "rotated backup must be preserved");
    assert_eq!(
        fs::metadata(&backup_path).unwrap().len(),
        oversize.len() as u64,
        "rotated .1 backup must contain the exact pre-rotation >10 MiB log without clobbering"
    );
    assert!(
        fs::metadata(&log_path).unwrap().len() < DEFAULT_LOG_ROTATE_BYTES,
        "active log file should be freshly created after serialized rotation"
    );
}

#[test]
fn separate_argv_stop_order_dsl_routes_to_dsl_without_stopping_daemon() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("stop-dsl");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Paper]);

    let started = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--offline"],
    );
    assert!(
        started.status.success(),
        "{}",
        String::from_utf8_lossy(&started.stderr)
    );
    let original_pid = query_daemon_info_blocking(Environment::Paper, &ns)
        .unwrap()
        .pid;

    for argv in [
        &[
            "--environment",
            "paper",
            "--instrument",
            "BTC",
            "stop",
            "sell",
            "0.01",
            "at",
            "49000",
        ][..],
        &[
            "--environment",
            "paper",
            "--instrument",
            "BTC",
            "stop",
            "buy",
            "0.01",
            "at",
            "51000",
        ][..],
    ] {
        let out = run_velo(&ns, data_dir.path(), argv);
        assert!(
            out.status.success(),
            "DSL stop order {argv:?} failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("ok (simulated)") && stdout.contains("stop "),
            "expected simulated DSL stop order output for {argv:?}, got:\n{stdout}"
        );
    }

    // Daemon must remain alive with the exact same PID after DSL stop orders!
    assert_eq!(
        query_daemon_info_blocking(Environment::Paper, &ns)
            .unwrap()
            .pid,
        original_pid
    );
}

#[test]
fn concurrent_cold_start_spawns_only_one_daemon_process() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("single-spawn");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Replay]);

    let spawn_log = data_dir.path().join("spawn-count.log");
    let real_velod = env!("CARGO_BIN_EXE_velod");
    #[cfg(windows)]
    let wrapper_path = {
        let path = data_dir.path().join("count-velod.cmd");
        fs::write(
            &path,
            format!(
                "@echo off\r\necho spawn>>\"{}\"\r\n\"{}\" %*\r\n",
                spawn_log.display(),
                real_velod
            ),
        )
        .unwrap();
        path
    };
    #[cfg(unix)]
    let wrapper_path = {
        use std::os::unix::fs::PermissionsExt;
        let path = data_dir.path().join("count-velod.sh");
        fs::write(
            &path,
            format!(
                "#!/bin/sh\necho spawn >> \"{}\"\nexec \"{}\" \"$@\"\n",
                spawn_log.display(),
                real_velod
            ),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    };

    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let barrier = Arc::clone(&barrier);
        let ns = ns.clone();
        let data_dir = data_dir.path().to_path_buf();
        let wrapper = wrapper_path.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            velo_cmd(&ns, &data_dir)
                .env("VELO_DAEMON_BIN", &wrapper)
                .args(["--environment", "replay", "replay status"])
                .stdin(Stdio::null())
                .output()
                .expect("run velo")
        }));
    }
    for handle in handles {
        let out = handle.join().unwrap();
        assert!(
            out.status.success(),
            "concurrent cold-start failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("Replay idle"));
    }

    let spawns: Vec<String> = fs::read_to_string(&spawn_log)
        .expect("spawn count log should exist")
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(str::to_owned)
        .collect();
    assert_eq!(
        spawns.len(),
        1,
        "holding the launch lock until bind must spawn exactly 1 daemon across concurrent launchers, got: {spawns:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn mid_wait_disappearing_listener_falls_through_to_fresh_velod_without_25s_wait() {
    use velo_command::ipc::LocalListener;

    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("disappear-fallthrough");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Replay]);

    let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
    let listener = LocalListener::bind(&endpoint).unwrap();
    let dropper = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(listener);
    });

    let started_at = Instant::now();
    let ns_cli = ns.clone();
    let dir_cli = data_dir.path().to_path_buf();
    let out = tokio::task::spawn_blocking(move || {
        run_velo(&ns_cli, &dir_cli, &["start", "--environment", "replay"])
    })
    .await
    .unwrap();
    dropper.await.unwrap();

    assert!(
        out.status.success(),
        "velo start should fall through to spawn after disappearing listener:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        started_at.elapsed() < Duration::from_secs(5),
        "disappearing listener must not cause a 25s wait; took {:?}",
        started_at.elapsed()
    );
    let mut stream = connect(&endpoint)
        .await
        .expect("fresh velod should be running after fallthrough");
    write_frame(
        &mut stream,
        &IpcRequest::Control(ControlRequest::DaemonInfo),
    )
    .await
    .unwrap();
    let Reply::DaemonInfo { info } = read_frame::<_, Reply>(&mut stream).await.unwrap().unwrap()
    else {
        panic!("expected daemon_info reply from fresh velod");
    };
    assert_eq!(info.environment, Environment::Replay);
}

#[test]
fn slow_pre_bind_concurrent_velo_start_holds_lock_past_3s_and_spawns_once() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("slow-prebind-start");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Replay]);

    let log_path = daemon_log_path_in(data_dir.path(), Environment::Replay, Some(&ns)).unwrap();
    let backup_path = rotated_log_path(&log_path);
    fs::create_dir_all(log_path.parent().unwrap()).unwrap();
    fs::write(&backup_path, b"old-backup").unwrap();
    let oversize = vec![b'S'; (DEFAULT_LOG_ROTATE_BYTES + 1536) as usize];
    fs::write(&log_path, &oversize).unwrap();

    let spawn_log = data_dir.path().join("slow-spawn-count.log");
    let real_velod = env!("CARGO_BIN_EXE_velod");
    #[cfg(windows)]
    let wrapper_path = {
        let path = data_dir.path().join("slow-bind-velod.cmd");
        // `ping -n 5 127.0.0.1` delays ~4s (>3.5s) before launching velod and binding IPC.
        fs::write(
            &path,
            format!(
                "@echo off\r\necho spawn>>\"{}\"\r\nping -n 5 127.0.0.1 >nul\r\n\"{}\" %*\r\n",
                spawn_log.display(),
                real_velod
            ),
        )
        .unwrap();
        path
    };
    #[cfg(unix)]
    let wrapper_path = {
        use std::os::unix::fs::PermissionsExt;
        let path = data_dir.path().join("slow-bind-velod.sh");
        fs::write(
            &path,
            format!(
                "#!/bin/sh\necho spawn >> \"{}\"\nsleep 3.6\nexec \"{}\" \"$@\"\n",
                spawn_log.display(),
                real_velod
            ),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    };

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let barrier = Arc::clone(&barrier);
        let ns = ns.clone();
        let data_dir = data_dir.path().to_path_buf();
        let wrapper = wrapper_path.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            velo_cmd(&ns, &data_dir)
                .env("VELO_DAEMON_BIN", &wrapper)
                .args(["start", "--environment", "replay"])
                .stdin(Stdio::null())
                .output()
                .expect("run velo start")
        }));
    }

    let mut outputs = Vec::new();
    for handle in handles {
        let out = handle.join().unwrap();
        assert!(
            out.status.success(),
            "concurrent slow-prebind velo start failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        outputs.push(String::from_utf8_lossy(&out.stdout).into_owned());
    }

    let winner = query_daemon_info_blocking(Environment::Replay, &ns).unwrap();
    let expected_pid = format!("pid={}", winner.pid);
    for out in &outputs {
        assert!(
            out.contains(&expected_pid),
            "every concurrent starter must converge on {expected_pid}, got: {out}"
        );
    }

    let spawns: Vec<String> = fs::read_to_string(&spawn_log)
        .expect("spawn count log should exist")
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(str::to_owned)
        .collect();
    assert_eq!(
        spawns.len(),
        1,
        "launch lock must remain held past 3s until slow child binds IPC, got: {spawns:?}"
    );
    assert_eq!(
        fs::metadata(&backup_path).unwrap().len(),
        oversize.len() as u64,
        "slow pre-bind concurrent start must not double-rotate or clobber the .1 backup"
    );
    assert!(fs::metadata(&log_path).unwrap().len() < DEFAULT_LOG_ROTATE_BYTES);
}

#[tokio::test(flavor = "current_thread")]
async fn failed_ipc_bind_does_not_create_empty_intent_db_or_bypass_legacy_guard() {
    use velo_command::data_dir::intent_db_path_in;
    use velo_command::ipc::LocalListener;

    let data_dir = TempDir::new().unwrap();
    let clean_cwd = TempDir::new().unwrap();
    let legacy_cwd = TempDir::new().unwrap();
    let ns = next_namespace("bind-fail-no-db");
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();

    // Occupy the testnet IPC endpoint so `velod` fails at LocalListener::bind.
    let listener = LocalListener::bind(&endpoint).unwrap();
    let expected_db = intent_db_path_in(data_dir.path(), Environment::Testnet, Some(&ns)).unwrap();

    let ns_run = ns.clone();
    let data_path = data_dir.path().to_path_buf();
    let cwd_path = clean_cwd.path().to_path_buf();
    let failed_bind = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_velod"))
            .current_dir(&cwd_path)
            .env("VELO_DATA_DIR", &data_path)
            .env("VELO_IPC_NAMESPACE", &ns_run)
            .env(
                "HYPERLIQUID_TESTNET_PK",
                "0x1111111111111111111111111111111111111111111111111111111111111111",
            )
            .env(
                "HYPERLIQUID_ACCOUNT_ADDRESS",
                "0x0000000000000000000000000000000000000001",
            )
            .args(["--environment", "testnet", "--execute"])
            .stdin(Stdio::null())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(!failed_bind.status.success());
    let stderr = String::from_utf8_lossy(&failed_bind.stderr);
    assert!(
        stderr.contains("ipc_setup_failed"),
        "expected ipc_setup_failed when endpoint is occupied, got:\n{stderr}"
    );
    assert!(
        !expected_db.exists(),
        "failed IPC bind must NOT create a placeholder target DB at {}",
        expected_db.display()
    );
    assert!(
        !data_dir.path().join("state").exists(),
        "failed IPC bind must NOT create the state directory"
    );

    // Release the occupied endpoint, place a legacy DB in legacy_cwd, and verify the guard still trips.
    drop(listener);
    tokio::time::timeout(Duration::from_secs(2), async {
        while endpoint_in_use(&endpoint).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    fs::write(
        legacy_cwd.path().join(".velo-testnet.sqlite3"),
        b"legacy-sqlite",
    )
    .unwrap();
    let ns_run2 = ns.clone();
    let data_path2 = data_dir.path().to_path_buf();
    let legacy_path = legacy_cwd.path().to_path_buf();
    let guarded = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_velod"))
            .current_dir(&legacy_path)
            .env("VELO_DATA_DIR", &data_path2)
            .env("VELO_IPC_NAMESPACE", &ns_run2)
            .env(
                "HYPERLIQUID_TESTNET_PK",
                "0x1111111111111111111111111111111111111111111111111111111111111111",
            )
            .env(
                "HYPERLIQUID_ACCOUNT_ADDRESS",
                "0x0000000000000000000000000000000000000001",
            )
            .args(["--environment", "testnet", "--execute"])
            .stdin(Stdio::null())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(!guarded.status.success());
    let guarded_stderr = String::from_utf8_lossy(&guarded.stderr);
    assert!(
        guarded_stderr.contains("legacy_intent_db_migration_required"),
        "expected legacy DB migration guard after failed bind, got:\n{guarded_stderr}"
    );
    assert!(!expected_db.exists());
}

#[test]
fn paper_sim_startup_normalizes_and_enforces_60s_submit_rate_limit() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("paper-rate-60s");
    let _cleanup = DaemonCleanup::new(&ns, data_dir.path(), &[Environment::Paper]);

    // 1. Exact reproduction path: `velo start --offline --max-order-submit-rate 100/00:00:60`
    //    with `VELO_PAPER_SIM=1`, fresh `VELO_DATA_DIR`, and unique `VELO_IPC_NAMESPACE`.
    let start_100 = velo_cmd(&ns, data_dir.path())
        .env("VELO_PAPER_SIM", "1")
        .args([
            "start",
            "--offline",
            "--max-order-submit-rate",
            "100/00:00:60",
            "--max-order-modify-rate",
            "100/00:60:00",
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        start_100.status.success(),
        "60s paper sim start failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&start_100.stdout),
        String::from_utf8_lossy(&start_100.stderr)
    );

    let info = query_daemon_info_blocking(Environment::Paper, &ns).unwrap();
    assert_eq!(info.max_order_submit_rate.as_deref(), Some("100/00:01:00"));
    assert_eq!(info.max_order_modify_rate.as_deref(), Some("100/01:00:00"));

    let status = run_velo(&ns, data_dir.path(), &["status"]);
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status_stdout = String::from_utf8_lossy(&status.stdout);
    assert!(
        status_stdout.contains("Max Order Submit Rate") && status_stdout.contains("100/00:01:00"),
        "expected canonical submit rate in `velo status`, got:\n{status_stdout}"
    );
    assert!(
        status_stdout.contains("Max Order Modify Rate") && status_stdout.contains("100/01:00:00"),
        "expected canonical modify rate in `velo status`, got:\n{status_stdout}"
    );

    // 2. Equivalent rate limits (`100/00:01:00` and `100/00:00:60`) converge idempotently on the
    //    running daemon without false conflict errors.
    for equiv_args in [
        [
            "start",
            "--offline",
            "--max-order-submit-rate",
            "100/00:01:00",
            "--max-order-modify-rate",
            "100/01:00:00",
        ],
        [
            "start",
            "--offline",
            "--max-order-submit-rate",
            "100/00:00:60",
            "--max-order-modify-rate",
            "100/00:60:00",
        ],
    ] {
        let repeat = velo_cmd(&ns, data_dir.path())
            .env("VELO_PAPER_SIM", "1")
            .args(equiv_args)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(
            repeat.status.success(),
            "equivalent rate start {:?} failed:\nstdout={}\nstderr={}",
            equiv_args,
            String::from_utf8_lossy(&repeat.stdout),
            String::from_utf8_lossy(&repeat.stderr)
        );
        assert_eq!(
            query_daemon_info_blocking(Environment::Paper, &ns)
                .unwrap()
                .pid,
            info.pid
        );
    }

    // Genuine mismatch must still be rejected cleanly.
    let conflict = velo_cmd(&ns, data_dir.path())
        .env("VELO_PAPER_SIM", "1")
        .args([
            "start",
            "--offline",
            "--max-order-submit-rate",
            "200/00:00:60",
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!conflict.status.success());
    let conflict_stderr = String::from_utf8_lossy(&conflict.stderr);
    assert!(
        conflict_stderr.contains("running=100/00:01:00, requested=200/00:01:00"),
        "expected canonical conflict diagnostic, got:\n{conflict_stderr}"
    );

    let stop_100 = run_velo(&ns, data_dir.path(), &["stop"]);
    assert!(
        stop_100.status.success(),
        "{}",
        String::from_utf8_lossy(&stop_100.stderr)
    );
    assert!(query_daemon_info_blocking(Environment::Paper, &ns).is_none());

    // 3. Prove the 60-second order submit window is actually enforced by the running paper daemon
    //    when configured with non-canonical `1/00:00:60`.
    let start_1 = velo_cmd(&ns, data_dir.path())
        .env("VELO_PAPER_SIM", "1")
        .args([
            "start",
            "--offline",
            "--max-order-submit-rate",
            "1/00:00:60",
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        start_1.status.success(),
        "1/00:00:60 paper sim start failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&start_1.stdout),
        String::from_utf8_lossy(&start_1.stderr)
    );
    let info_1 = query_daemon_info_blocking(Environment::Paper, &ns).unwrap();
    assert_eq!(info_1.max_order_submit_rate.as_deref(), Some("1/00:01:00"));

    let first_order = run_velo(
        &ns,
        data_dir.path(),
        &["--instrument", "btc", "limit", "buy", "0.01", "at", "48000"],
    );
    assert!(
        first_order.status.success(),
        "first order within 1/00:01:00 window must succeed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&first_order.stdout),
        String::from_utf8_lossy(&first_order.stderr)
    );

    let second_order = run_velo(
        &ns,
        data_dir.path(),
        &["--instrument", "btc", "limit", "buy", "0.01", "at", "48010"],
    );
    assert!(
        !second_order.status.success(),
        "second order within 60s window must be denied:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&second_order.stdout),
        String::from_utf8_lossy(&second_order.stderr)
    );
    let second_stderr = String::from_utf8_lossy(&second_order.stderr);
    assert!(
        second_stderr.contains("order_denied") && second_stderr.contains("1/00:01:00"),
        "expected rate-limit denial citing canonical 1/00:01:00, got:\n{second_stderr}"
    );

    let stop_1 = run_velo(&ns, data_dir.path(), &["stop"]);
    assert!(
        stop_1.status.success(),
        "{}",
        String::from_utf8_lossy(&stop_1.stderr)
    );
    assert!(query_daemon_info_blocking(Environment::Paper, &ns).is_none());

    // 4. Fresh startup with legacy leading-plus `VELO_MAX_ORDER_*_RATE` env vars normalizes cleanly
    //    and accepts idempotent attach with canonical or signed-positive CLI flags.
    let start_env_signed = velo_cmd(&ns, data_dir.path())
        .env("VELO_PAPER_SIM", "1")
        .env("VELO_MAX_ORDER_SUBMIT_RATE", "100/+00:00:01")
        .env("VELO_MAX_ORDER_MODIFY_RATE", "+100/+00:+00:+60")
        .args(["start", "--offline"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        start_env_signed.status.success(),
        "signed-positive env start failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&start_env_signed.stdout),
        String::from_utf8_lossy(&start_env_signed.stderr)
    );
    let info_signed = query_daemon_info_blocking(Environment::Paper, &ns).unwrap();
    assert_eq!(
        info_signed.max_order_submit_rate.as_deref(),
        Some("100/00:00:01")
    );
    assert_eq!(
        info_signed.max_order_modify_rate.as_deref(),
        Some("100/00:01:00")
    );

    let attach_signed = velo_cmd(&ns, data_dir.path())
        .env("VELO_PAPER_SIM", "1")
        .args([
            "start",
            "--offline",
            "--max-order-submit-rate",
            "100/+00:00:01",
            "--max-order-modify-rate",
            "100/00:01:00",
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        attach_signed.status.success(),
        "signed-positive attach failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&attach_signed.stdout),
        String::from_utf8_lossy(&attach_signed.stderr)
    );
    assert_eq!(
        query_daemon_info_blocking(Environment::Paper, &ns)
            .unwrap()
            .pid,
        info_signed.pid
    );

    let stop_signed = run_velo(&ns, data_dir.path(), &["stop"]);
    assert!(
        stop_signed.status.success(),
        "{}",
        String::from_utf8_lossy(&stop_signed.stderr)
    );
    assert!(query_daemon_info_blocking(Environment::Paper, &ns).is_none());
}
