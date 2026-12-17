//! Single-entry singleton `velod` lifecycle, concurrent cold-start lock, persistent IPC v8.0
//! shutdown without deadlock, and typed `Command` routing tests.

use std::{
    path::{Path, PathBuf},
    process::{Command as ProcessCommand, Output, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

use tokio::time::timeout;
use velo_command::{
    command::Command,
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{ControlRequest, DaemonInfo, Environment, IpcRequest, Reply, Request},
};

const WAIT: Duration = Duration::from_secs(20);
static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

fn next_namespace(prefix: &str) -> String {
    let seq = NEXT_NS.fetch_add(1, Ordering::Relaxed);
    format!("pr4-{prefix}-{}-{seq}", std::process::id())
}

fn velo_bin() -> PathBuf {
    let velod = PathBuf::from(env!("CARGO_BIN_EXE_velod"));
    let dir = velod.parent().expect("velod parent dir");
    let velo = dir.join(format!("velo{}", std::env::consts::EXE_SUFFIX));
    assert!(
        velo.is_file(),
        "expected sibling velo binary at {}; build workspace bins first",
        velo.display()
    );
    velo
}

fn velo_cmd(namespace: &str, data_dir: &Path) -> ProcessCommand {
    let mut cmd = ProcessCommand::new(velo_bin());
    cmd.env("VELO_IPC_NAMESPACE", namespace)
        .env("VELO_DATA_DIR", data_dir)
        .env("VELO_DAEMON_BIN", env!("CARGO_BIN_EXE_velod"))
        .env("VELO_PAPER_SIM", "1")
        .env("VELO_CI_LOOPBACK_ONLY", "1")
        .stdin(Stdio::null());
    cmd
}

fn run_velo(namespace: &str, data_dir: &Path, args: &[&str]) -> Output {
    velo_cmd(namespace, data_dir)
        .args(args)
        .output()
        .expect("run velo")
}

fn query_daemon_info(environment: Environment, namespace: &str) -> Option<DaemonInfo> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let ep = Endpoint::with_namespace(environment, namespace).ok()?;
        let mut conn = connect(&ep).await.ok()?;
        write_frame(&mut conn, &IpcRequest::Control(ControlRequest::DaemonInfo))
            .await
            .ok()?;
        match read_frame::<_, Reply>(&mut conn).await.ok()?? {
            Reply::DaemonInfo { info } => Some(info),
            _ => None,
        }
    })
}

#[test]
fn auto_start_replay_and_paper_multi_client_sharing_and_stop_restart() {
    let data_dir = tempfile::tempdir().unwrap();
    let ns = next_namespace("share");

    // 1. Auto-start replay via `replay status`.
    let out = run_velo(
        &ns,
        data_dir.path(),
        &["--environment", "replay", "replay", "status"],
    );
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let info1 = query_daemon_info(Environment::Replay, &ns).expect("replay daemon running");

    // 2. Second client attaches to the exact same singleton PID.
    let status = run_velo(&ns, data_dir.path(), &["status", "--environment", "replay"]);
    assert!(status.status.success());
    assert!(String::from_utf8_lossy(&status.stdout).contains(&format!("pid={}", info1.pid)));

    // 3. `velo stop` stops replay cleanly.
    let stop = run_velo(&ns, data_dir.path(), &["stop", "--environment", "replay"]);
    assert!(stop.status.success(), "{stop:?}");
    assert!(query_daemon_info(Environment::Replay, &ns).is_none());

    // 4. Paper start + risk set shared across independent CLI calls + stop.
    let start_paper = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--offline", "-d"],
    );
    assert!(
        start_paper.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&start_paper.stderr)
    );
    let halt = run_velo(&ns, data_dir.path(), &["--environment", "paper", "halt"]);
    assert!(halt.status.success(), "{halt:?}");
    let risk = run_velo(
        &ns,
        data_dir.path(),
        &["--environment", "paper", "query", "risk"],
    );
    assert!(risk.status.success());
    assert!(String::from_utf8_lossy(&risk.stdout).contains("paused=true"));

    let stop_paper = run_velo(&ns, data_dir.path(), &["stop"]);
    assert!(stop_paper.status.success());
    assert!(query_daemon_info(Environment::Paper, &ns).is_none());
}

#[test]
fn conflicting_velo_start_refuses_without_killing_existing_daemon() {
    let data_dir = tempfile::tempdir().unwrap();
    let ns = next_namespace("conflict");

    let start = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--offline", "-d"],
    );
    assert!(start.status.success(), "{start:?}");
    let pid_before = query_daemon_info(Environment::Paper, &ns)
        .expect("paper running")
        .pid;

    // Starting online against an offline daemon fails cleanly without killing it.
    let conflict = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "-d"],
    );
    assert!(!conflict.status.success());
    assert!(
        String::from_utf8_lossy(&conflict.stderr).contains("velo stop --environment paper"),
        "{}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    let pid_after = query_daemon_info(Environment::Paper, &ns)
        .expect("paper still running")
        .pid;
    assert_eq!(pid_before, pid_after);

    assert!(run_velo(&ns, data_dir.path(), &["stop"]).status.success());
}

#[test]
fn concurrent_cold_start_converges_on_single_velod() {
    let data_dir = tempfile::tempdir().unwrap();
    let ns = next_namespace("concurrent");

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let ns = ns.clone();
            let dir = data_dir.path().to_path_buf();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                run_velo(
                    &ns,
                    &dir,
                    &[
                        "--json",
                        "start",
                        "--environment",
                        "paper",
                        "--offline",
                        "-d",
                    ],
                )
            })
        })
        .collect();

    let mut pids = Vec::new();
    for h in handles {
        let out = h.join().unwrap();
        assert!(
            out.status.success(),
            "stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        pids.push(
            serde_json::from_slice::<DaemonInfo>(&out.stdout)
                .unwrap()
                .pid,
        );
    }

    let info = query_daemon_info(Environment::Paper, &ns).expect("paper running");
    assert!(run_velo(&ns, data_dir.path(), &["stop"]).status.success());
    assert_eq!(pids, [info.pid; 4]);
    let log = std::fs::read_to_string(info.log_path.unwrap()).unwrap();
    assert_eq!(
        log.matches(r#""event":"process_ready""#).count(),
        1,
        "{log}"
    );
    assert!(
        !log.contains("could not start local command service"),
        "{log}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_under_idle_persistent_connections_completes_without_deadlock() {
    let data_dir = tempfile::tempdir().unwrap();
    let ns = next_namespace("shutdown-idle");

    let start = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--offline", "-d"],
    );
    assert!(start.status.success(), "{start:?}");

    let endpoint = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
    let mut idle_streams = Vec::new();
    for _ in 0..8 {
        idle_streams.push(connect(&endpoint).await.unwrap());
    }

    let mut active = connect(&endpoint).await.unwrap();
    write_frame(
        &mut active,
        &IpcRequest::Command(Request {
            command: Command::parse_repl("query instruments").unwrap(),
            instrument: None,
            workdir: None,
        }),
    )
    .await
    .unwrap();
    let reply: Reply = timeout(WAIT, read_frame(&mut active))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(reply, Reply::CommandResult { .. }));

    // Trigger `velo stop` while 8 idle connections + 1 persistent connection remain open.
    let ns_stop = ns.clone();
    let dir_stop = data_dir.path().to_path_buf();
    let stop_handle = thread::spawn(move || {
        let started = Instant::now();
        let output = run_velo(&ns_stop, &dir_stop, &["stop", "--environment", "paper"]);
        (output, started.elapsed())
    });

    let (stop_out, elapsed) = tokio::task::spawn_blocking(move || stop_handle.join().unwrap())
        .await
        .unwrap();
    assert!(
        stop_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&stop_out.stderr)
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "shutdown stalled on idle persistent connections: {elapsed:?}"
    );
    drop((idle_streams, active));
}

#[test]
fn separate_argv_stop_order_routes_to_trading_command_without_stopping_daemon() {
    let data_dir = tempfile::tempdir().unwrap();
    let ns = next_namespace("stop-order");

    let start = run_velo(
        &ns,
        data_dir.path(),
        &["start", "--environment", "paper", "--offline", "-d"],
    );
    assert!(start.status.success(), "{start:?}");
    let pid_before = query_daemon_info(Environment::Paper, &ns).unwrap().pid;

    // `velo --environment paper --instrument BTC stop sell 48000 --amount 0.01` is a stop order, NOT `velo stop`!
    let order = run_velo(
        &ns,
        data_dir.path(),
        &[
            "--environment",
            "paper",
            "--instrument",
            "BTC",
            "stop",
            "sell",
            "48000",
            "--amount",
            "0.01",
        ],
    );
    assert!(
        order.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&order.stdout),
        String::from_utf8_lossy(&order.stderr)
    );
    let pid_after = query_daemon_info(Environment::Paper, &ns).unwrap().pid;
    assert_eq!(pid_before, pid_after, "stop order must not kill daemon");

    assert!(run_velo(&ns, data_dir.path(), &["stop"]).status.success());
}
