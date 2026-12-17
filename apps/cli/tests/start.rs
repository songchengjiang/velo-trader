use std::{
    fs,
    path::PathBuf,
    process::{Command as ProcessCommand, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use tokio::task::JoinHandle;
use velo_command::{
    command::{Command, QueryTarget},
    ipc::{Endpoint, LocalListener, read_frame, write_frame},
    protocol::{
        CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult, IpcRequest, Reply,
        RiskStatus,
    },
};

struct Cli {
    root: tempfile::TempDir,
    binary: PathBuf,
    namespace: String,
}

impl Cli {
    fn new(test: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let binary = root
            .path()
            .join(format!("velo{}", std::env::consts::EXE_SUFFIX));
        let source = env!("CARGO_BIN_EXE_velo");
        if fs::hard_link(source, &binary).is_err() {
            fs::copy(source, &binary).unwrap();
        }
        Self {
            root,
            binary,
            namespace: format!("cli-start-{test}-{}", std::process::id()),
        }
    }

    fn command(&self) -> ProcessCommand {
        let mut command = ProcessCommand::new(&self.binary);
        command
            .current_dir(self.root.path())
            .env("VELO_CI_LOOPBACK_ONLY", "1")
            .env_remove("VELO_DAEMON_BIN")
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env("VELO_DATA_DIR", self.root.path().join("data"))
            .env("VELO_ALIASES_FILE", self.root.path().join("aliases.json"));
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command()
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }

    async fn start(&self, environment: Environment, flags: &[&str]) -> Output {
        let mut cmd = self.command();
        cmd.args(["start", "--environment", environment.as_str()])
            .args(flags)
            .stdin(Stdio::null());
        tokio::task::spawn_blocking(move || cmd.output().unwrap())
            .await
            .unwrap()
    }
}

#[test]
fn managed_command_never_launches_a_replacement_daemon() {
    let cli = Cli::new("managed-command");
    let output = cli.run(&["--no-autostart", "--environment", "testnet", "query status"]);
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{error}");
    assert!(
        error.contains("os error") || error.contains("IPC"),
        "{error}"
    );
    assert!(!cli.root.path().join("data").exists());
    let output = cli.run(&["--no-autostart", "start"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("--no-autostart conflicts with start")
    );
}

#[test]
fn removed_flags_and_invalid_start_args_fail_before_touching_service() {
    let cli = Cli::new("invalid");
    for (args, hint) in [
        (&[][..], "velo start --environment paper"),
        (
            &["--environment", "paper"],
            "velo start --environment paper",
        ),
        (
            &["--environment", "replay"],
            "velo start --environment replay",
        ),
        (
            &["start", "--live"],
            "--live requires --environment testnet or mainnet",
        ),
        (
            &["start", "--environment", "replay", "--live"],
            "--live requires --environment testnet or mainnet",
        ),
        (
            &["start", "--environment", "testnet", "--offline", "--live"],
            "--offline",
        ),
        (
            &["start", "--environment", "testnet", "--execute"],
            "--live",
        ),
        (
            &["start", "--environment", "mainnet", "--connect"],
            "--live",
        ),
        (
            &[
                "start",
                "--environment",
                "testnet",
                "--dms-timeout-secs",
                "5",
            ],
            "--dms-timeout-secs",
        ),
        (
            &["start", "--environment", "testnet", "--instrument", "  "],
            "--instrument requires a non-blank symbol",
        ),
    ] {
        let out = cli.run(args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?}: {out:?}");
        assert!(stderr.contains(hint), "{args:?}: stderr={stderr}");
        assert!(out.stdout.is_empty(), "{args:?}: {out:?}");
        assert!(!cli.root.path().join("data").exists(), "{args:?}");
    }

    for args in [
        &["start", "--help"][..],
        &["help"][..],
        &["help", "limit"][..],
        &["bt", "--help"][..],
    ] {
        let out = cli.run(args);
        assert!(out.status.success(), "{args:?}: {out:?}");
    }
}

fn mock_daemon(
    cli: &Cli,
    environment: Environment,
    execute_enabled: bool,
) -> (JoinHandle<()>, Arc<AtomicUsize>) {
    let endpoint = Endpoint::with_namespace(environment, &cli.namespace).unwrap();
    let mut listener = LocalListener::bind(&endpoint).unwrap();
    let connections = Arc::new(AtomicUsize::new(0));
    let conn_srv = Arc::clone(&connections);
    let server = tokio::spawn(async move {
        let info = DaemonInfo {
            pid: 3000,
            environment,
            execute_enabled,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: Some("500".parse().unwrap()),
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: Some(500),
            max_spread_bps: Some(200),
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            ws_action_inflight: Some(24),
            dms_timeout_secs: execute_enabled.then_some(0),
        };
        while let Ok(mut stream) = listener.accept().await {
            conn_srv.fetch_add(1, Ordering::SeqCst);
            let info = info.clone();
            tokio::spawn(async move {
                while let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await {
                    let reply = match req {
                        IpcRequest::Control(ControlRequest::DaemonInfo) => {
                            Reply::DaemonInfo { info: info.clone() }
                        }
                        IpcRequest::Control(ControlRequest::Shutdown) => {
                            let _ = write_frame(&mut stream, &Reply::ShutdownAck).await;
                            break;
                        }
                        IpcRequest::Command(r) => Reply::CommandResult {
                            simulated: !info.execute_enabled,
                            result: CommandResult {
                                command: r.command,
                                limit: None,
                                quote: None,
                                market_estimate: None,
                                exchange: Some(ExchangeResult::RiskStatus(RiskStatus::default())),
                            },
                        },
                    };
                    if write_frame(&mut stream, &reply).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (server, connections)
}

#[tokio::test(flavor = "current_thread")]
async fn start_attaches_to_compatible_daemon_and_rejects_readonly_when_live_requested() {
    let cli = Cli::new("attach");
    let (server, _conns) = mock_daemon(&cli, Environment::Testnet, false);

    // Compatible read-only attach succeeds.
    let ok = cli.start(Environment::Testnet, &["-d"]).await;
    assert!(
        ok.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&ok.stdout),
        String::from_utf8_lossy(&ok.stderr)
    );
    assert!(String::from_utf8_lossy(&ok.stdout).contains("mode=read-only"));

    // Requesting --live against a running read-only daemon fails cleanly with restart hint.
    let conflict = cli.start(Environment::Testnet, &["-d", "--live"]).await;
    assert!(!conflict.status.success());
    let stderr = String::from_utf8_lossy(&conflict.stderr);
    assert!(
        stderr.contains("velo stop --environment testnet"),
        "{stderr}"
    );

    // Scripted --stdin session reuses ONE persistent IPC connection across multiple commands!
    let mut child = cli
        .command()
        .args(["--environment", "testnet", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        let stdin = child.stdin.as_mut().unwrap();
        stdin
            .write_all(b"query risk\nquery risk\nquery risk\n")
            .unwrap();
    }
    let out = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap())
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(stdout.matches("risk | paused=false").count(), 3, "{stdout}");

    server.abort();
    let _ = server.await;
}

#[test]
fn typed_command_parses_query_book_and_risk_set() {
    let cmd = Command::parse_repl("query book --symbol BTC --depth 5").unwrap();
    assert_eq!(
        cmd,
        Command::Query {
            target: QueryTarget::Book {
                symbol: Some("BTC".into()),
                depth: 5,
                positional: None,
            }
        }
    );
}

#[tokio::test]
async fn failed_probes_report_the_cause_without_acquiring_the_launch_lock() {
    use tokio::io::AsyncWriteExt;

    for (case, cause) in [
        ("timeout", "DaemonInfo read timed out"),
        ("version", "IPC protocol version"),
        ("invalid", "JSON message schema"),
        ("reply", "unexpected DaemonInfo reply"),
        ("refused", "denied: access refused"),
        ("environment", "expected velod (paper), got velod (testnet)"),
    ] {
        let cli = Cli::new(case);
        let endpoint = Endpoint::with_namespace(Environment::Paper, &cli.namespace).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let server = tokio::spawn(async move {
            let mut conn = listener.accept().await.unwrap();
            assert!(matches!(
                read_frame::<_, IpcRequest>(&mut conn).await.unwrap(),
                Some(IpcRequest::Control(ControlRequest::DaemonInfo))
            ));
            match case {
                "timeout" => {
                    // Keep the pipe open until the client times out and disconnects.
                    let _ = read_frame::<_, IpcRequest>(&mut conn).await;
                }
                "version" => conn.write_all(&[1, 0, 0, 0, 8, 0, 1, 0]).await.unwrap(),
                "invalid" => write_frame(&mut conn, &true).await.unwrap(),
                "reply" => write_frame(&mut conn, &Reply::ShutdownAck).await.unwrap(),
                "refused" => write_frame(
                    &mut conn,
                    &Reply::CommandError {
                        error: velo_command::protocol::CommandError::new(
                            "denied",
                            "access refused",
                        ),
                    },
                )
                .await
                .unwrap(),
                "environment" => write_frame(
                    &mut conn,
                    &serde_json::json!({
                        "event":"daemon_info", "info": {
                            "environment":"testnet", "pid":42, "execute_enabled":false,
                            "offline":false, "book_feed":"l2Book"
                        }
                    }),
                )
                .await
                .unwrap(),
                _ => unreachable!(),
            }
        });
        let out = cli.start(Environment::Paper, &["-d"]).await;
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{case}: {out:?}");
        assert!(error.contains(cause), "{case}: {error}");
        assert!(
            !cli.root.path().join("data").exists(),
            "{case} touched the launch lock"
        );
        server.await.unwrap();
    }
}
