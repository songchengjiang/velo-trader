//! IPC v8.0 framing resilience, blocked stdout isolation, persistent session reuse,
//! and typed `clap` `Command` CLI/REPL session integration tests.

use std::{
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, Command as ProcessCommand, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, time::timeout};
use velo_command::{
    command::Command,
    ipc::{self, Endpoint, FRAME_VERSION, FrameError, MAX_FRAME_BYTES, read_frame, write_frame},
    protocol::{ControlRequest, Environment, ExchangeResult, IpcRequest, Reply, Request},
};

const WAIT: Duration = Duration::from_secs(15);

fn velo_bin() -> PathBuf {
    let velod = PathBuf::from(env!("CARGO_BIN_EXE_velod"));
    velod
        .parent()
        .unwrap()
        .join(format!("velo{}", std::env::consts::EXE_SUFFIX))
}

struct RunningVelod {
    child: Child,
    namespace: String,
    _data_dir: tempfile::TempDir,
}

impl RunningVelod {
    fn start(namespace: &str, env_arg: &str, extra_args: &[&str]) -> Self {
        let data_dir = tempfile::tempdir().unwrap();
        let child = ProcessCommand::new(env!("CARGO_BIN_EXE_velod"))
            .args(["--environment", env_arg])
            .args(extra_args)
            .env("VELO_IPC_NAMESPACE", namespace)
            .env("VELO_DATA_DIR", data_dir.path())
            .env("VELO_PAPER_SIM", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self {
            child,
            namespace: namespace.to_owned(),
            _data_dir: data_dir,
        }
    }

    async fn wait_ready(&self, environment: Environment) -> Endpoint {
        let ep = Endpoint::with_namespace(environment, &self.namespace).unwrap();
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            if let Ok(mut conn) = ipc::connect(&ep).await
                && write_frame(&mut conn, &IpcRequest::Control(ControlRequest::DaemonInfo))
                    .await
                    .is_ok()
                && matches!(
                    read_frame::<_, Reply>(&mut conn).await,
                    Ok(Some(Reply::DaemonInfo { .. }))
                )
            {
                return ep;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "velod failed to become ready"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn stop(mut self, environment: Environment) {
        let ep = Endpoint::with_namespace(environment, &self.namespace).unwrap();
        if let Ok(mut conn) = ipc::connect(&ep).await {
            let _ = write_frame(&mut conn, &IpcRequest::Control(ControlRequest::Shutdown)).await;
            let _ = read_frame::<_, Reply>(&mut conn).await;
        }
        let _ = self.child.wait();
    }
}

#[test]
fn cli_help_and_subcommand_help_work_offline() {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        ProcessCommand::new(velo_bin())
            .args(args)
            .env("VELO_DATA_DIR", dir.path())
            .env("VELO_ALIASES_FILE", dir.path().join("aliases.json"))
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };

    let help = run(&["help"]);
    assert!(help.status.success(), "{help:?}");
    let text = String::from_utf8(help.stdout).unwrap();
    for expected in [
        "limit", "market", "cancel", "amend", "query", "risk", "strat", "nuke",
    ] {
        assert!(
            text.contains(expected),
            "{expected} missing from help:\n{text}"
        );
    }

    let sub = run(&["help", "limit"]);
    assert!(sub.status.success());
    assert!(String::from_utf8(sub.stdout).unwrap().contains("--tif"));

    let bad = run(&["help", "nonexistent"]);
    assert!(!bad.status.success());
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_ipc_v8_frames_do_not_interrupt_subsequent_commands() {
    let ns = format!("step02-malformed-{}", std::process::id());
    let daemon = RunningVelod::start(&ns, "paper", &["--offline"]);
    let endpoint = daemon.wait_ready(Environment::Paper).await;

    timeout(WAIT, async {
        // Empty EOF connection
        drop(ipc::connect(&endpoint).await.unwrap());

        // Truncated header
        let mut truncated = ipc::connect(&endpoint).await.unwrap();
        truncated
            .write_all(&FRAME_VERSION.0.to_le_bytes())
            .await
            .unwrap();
        drop(truncated);

        // Oversized length / wrong protocol versions
        for (length, major) in [
            (MAX_FRAME_BYTES as u32 + 1, FRAME_VERSION.0),
            (1, FRAME_VERSION.0 + 1),
            (1, FRAME_VERSION.0 - 1),
        ] {
            let mut invalid = ipc::connect(&endpoint).await.unwrap();
            let mut header = [0; ipc::FRAME_HEADER_BYTES];
            header[..4].copy_from_slice(&length.to_le_bytes());
            header[4..6].copy_from_slice(&major.to_le_bytes());
            header[6..].copy_from_slice(&FRAME_VERSION.1.to_le_bytes());
            invalid.write_all(&header).await.unwrap();
            let reply = read_frame::<_, Reply>(&mut invalid).await;
            assert!(
                matches!(
                    reply,
                    Ok(Some(Reply::CommandError { .. })) | Ok(None) | Err(FrameError::Io(_))
                ),
                "unexpected reply for invalid header: {reply:?}"
            );
        }

        // Wrong JSON schema
        let mut wrong_schema = ipc::connect(&endpoint).await.unwrap();
        write_frame(&mut wrong_schema, &json!({"expression": 42}))
            .await
            .unwrap();
        let reply: Reply = read_frame(&mut wrong_schema).await.unwrap().unwrap();
        assert!(matches!(reply, Reply::CommandError { .. }), "{reply:?}");

        // Healthy persistent connection handles multiple typed commands back-to-back!
        let mut healthy = ipc::connect(&endpoint).await.unwrap();
        for line in [
            "use BTC",
            "query book --symbol BTC",
            "limit buy 0.01 49000 --symbol BTC",
            "cancel-all --symbol BTC",
        ] {
            let req = IpcRequest::Command(Request {
                command: Command::parse_repl(line).unwrap(),
                instrument: Some("BTC".into()),
                project_scoped: false,
            });
            write_frame(&mut healthy, &req).await.unwrap();
            let reply: Reply = read_frame(&mut healthy).await.unwrap().unwrap();
            assert!(
                matches!(reply, Reply::CommandResult { .. }),
                "command {line:?} failed: {reply:?}"
            );
        }
    })
    .await
    .expect("IPC traffic timed out");

    daemon.stop(Environment::Paper).await;
}

#[tokio::test(flavor = "current_thread")]
async fn blocked_service_stdout_does_not_delay_order_replies() {
    let ns = format!("step02-stdout-{}", std::process::id());
    let data_dir = tempfile::tempdir().unwrap();
    let mut child = ProcessCommand::new(env!("CARGO_BIN_EXE_velod"))
        .args(["--environment", "paper", "--offline"])
        .env("VELO_IPC_NAMESPACE", &ns)
        .env("VELO_DATA_DIR", data_dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    // Pause reading stdout after first `process_ready` line so stdout pipe buffer fills up.
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let (ready_tx, ready_rx) = mpsc::channel::<()>();
    let stdout = child.stdout.take().unwrap();
    let reader = thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = ready_tx.send(());
        let _ = resume_rx.recv();
        let mut saw_dropped = false;
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Ok(v) = serde_json::from_str::<Value>(&line)
                && v.get("event").and_then(Value::as_str) == Some("output_dropped")
            {
                saw_dropped = true;
            }
            line.clear();
        }
        saw_dropped
    });
    ready_rx.recv_timeout(WAIT).unwrap();

    let endpoint = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
    timeout(WAIT, async {
        let mut conn = ipc::connect(&endpoint).await.unwrap();
        let req = IpcRequest::Command(Request {
            command: Command::parse_repl("query risk").unwrap(),
            instrument: None,
            project_scoped: false,
        });
        for _ in 0..300 {
            write_frame(&mut conn, &req).await.unwrap();
            let reply: Reply = read_frame(&mut conn).await.unwrap().unwrap();
            assert!(matches!(reply, Reply::CommandResult { .. }));
        }
        let limit_req = IpcRequest::Command(Request {
            command: Command::parse_repl("limit buy 500$ 50000 --symbol BTC").unwrap(),
            instrument: Some("BTC".into()),
            project_scoped: false,
        });
        write_frame(&mut conn, &limit_req).await.unwrap();
        let reply: Reply = read_frame(&mut conn).await.unwrap().unwrap();
        assert!(matches!(reply, Reply::CommandResult { .. }));

        let _ = write_frame(&mut conn, &IpcRequest::Control(ControlRequest::Shutdown)).await;
        let _ = read_frame::<_, Reply>(&mut conn).await;
    })
    .await
    .expect("blocked stdout delayed IPC replies");

    let _ = resume_tx.send(());
    let _ = child.wait();
    let _ = reader.join().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn cli_stdin_session_tracks_use_and_clear_over_single_daemon() {
    let ns = format!("step02-session-{}", std::process::id());
    let daemon = RunningVelod::start(&ns, "paper", &["--offline"]);
    let _ep = daemon.wait_ready(Environment::Paper).await;

    let mut cli = ProcessCommand::new(velo_bin())
        .args(["--environment", "paper", "--stdin"])
        .env("VELO_IPC_NAMESPACE", &ns)
        .env("VELO_DATA_DIR", daemon._data_dir.path())
        .env(
            "VELO_ALIASES_FILE",
            daemon._data_dir.path().join("aliases.json"),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = cli.stdin.as_mut().unwrap();
        writeln!(stdin, "use BTC").unwrap();
        writeln!(stdin, "query instrument").unwrap();
        writeln!(stdin, "use --clear").unwrap();
        writeln!(stdin, "query risk").unwrap();
        writeln!(stdin, "exit").unwrap();
    }
    let out = tokio::task::spawn_blocking(move || cli.wait_with_output().unwrap())
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("BTC-USD-PERP.HYPERLIQUID"), "{stdout}");
    assert!(stdout.contains("instrument cleared"), "{stdout}");
    assert!(stdout.contains("risk | paused=false"), "{stdout}");

    // Confirm `ExchangeResult` type stays clean.
    let _ = ExchangeResult::RiskStatus(velo_command::protocol::RiskStatus::default());
    daemon.stop(Environment::Paper).await;
}
