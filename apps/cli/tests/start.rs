use std::{
    fs,
    path::PathBuf,
    process::{Command as ProcessCommand, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::task::JoinHandle;
use velo_command::{
    command::{Command, QueryTarget},
    ipc::{Endpoint, LocalListener, read_frame, write_frame},
    protocol::{
        CommandError, CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult,
        IpcRequest, Reply, Request, RiskStatus,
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
            .env("VELO_DAEMON_BIN", self.root.path().join("no-daemon"))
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
fn twap_help_is_available_without_a_daemon() {
    let cli = Cli::new("twap-help");
    for (args, expected) in [
        (&["help", "twap"][..], "query twap"),
        (&["twap", "buy", "--help"], "--minutes"),
        (&["twap", "buy", "108$", "--help"], "--randomize"),
        (&["help", "twap", "sell"], "--reduce-only"),
        (&["twap", "cancel", "-h"], "TWAP_ID"),
        (&["query", "twap", "--help"], "TWAP_ID"),
    ] {
        let output = cli.run(args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains(expected),
            "{output:?}"
        );
    }
    assert!(!cli.root.path().join("data").exists());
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
        (&["--environment", "replay"], "replay"),
        (
            &["start", "--live"],
            "--live requires --environment testnet or mainnet",
        ),
        (&["start", "--environment", "replay", "--live"], "replay"),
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
        &["strat", "bt", "--help"][..],
    ] {
        let out = cli.run(args);
        assert!(out.status.success(), "{args:?}: {out:?}");
    }
}

#[tokio::test]
async fn nuke_prints_the_report_and_only_verified_completion_succeeds() {
    for (i, (state, verified, success)) in [
        ("halted_for_manual_review", None, false),
        ("canceling", None, false),
        ("completed_latched", None, false),
        ("completed_latched", Some(2), false), // legacy reply without proof
        ("completed_latched", Some(2), false), // explicit Unverified
        ("completed_latched", Some(2), true),
    ]
    .into_iter()
    .enumerate()
    {
        let cli = Cli::new(&format!("nuke-{i}"));
        let mut body = serde_json::json!({
            "task_id":"nuke-check","account_id":"a","state":state,"latched":true,
            "created_at_ms":1,"updated_at_ms":2,"verified_at_ms":verified,
            "force_close_all":true,"scope":{"kind":"all"},
            "position_verification": if success { "verified_flat" } else {"unverified"},
            "failure_reasons":if i==0 { vec!["venue_positions_timeout"] } else { vec![] }
        });
        if i == 3 {
            body.as_object_mut()
                .unwrap()
                .remove("position_verification");
        }
        let report: velo_command::protocol::NukeReport = serde_json::from_value(body).unwrap();
        let exchange = ExchangeResult::Nuke(report.clone());
        let expected = serde_json::to_value(&exchange).unwrap();
        let (server, _) = mock_daemon(
            &cli,
            Environment::Paper,
            false,
            Duration::ZERO,
            move |req, simulated| Reply::CommandResult {
                simulated,
                result: CommandResult {
                    command: req.command,
                    limit: None,
                    quote: None,
                    market_estimate: None,
                    exchange: Some(ExchangeResult::Nuke(report.clone())),
                },
            },
        );
        for json in [false, true] {
            let mut cmd = cli.command();
            cmd.args(["--no-autostart", "--environment", "paper"]);
            if json {
                cmd.arg("--json");
            }
            let output =
                tokio::task::spawn_blocking(move || cmd.arg("nuke --force").output().unwrap())
                    .await
                    .unwrap();
            assert_eq!(output.status.success(), success, "{output:?}");
            let text = String::from_utf8(output.stdout).unwrap();
            if json {
                let result: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert!(output.stderr.is_empty());
                assert_eq!(result["ok"], success);
                assert_eq!(result["data"]["exchange"], expected);
                if !success {
                    assert_eq!(result["error"]["code"], "execution_incomplete");
                    assert_eq!(result["error"]["retryable"], false);
                    assert_eq!(output.status.code(), Some(1));
                }
            } else {
                assert_eq!(text.starts_with("velo: incomplete"), !success, "{text}");
                assert!(
                    text.contains("nuke-check") && text.contains("latched=true"),
                    "{text}"
                );
                if !success {
                    assert!(text.contains("残仓尚未核实"), "{text}");
                }
                if i == 0 {
                    assert!(text.contains("venue_positions_timeout"), "{text}");
                }
            }
        }
        server.abort();
    }
}

fn risk_reply(request: Request, simulated: bool) -> Reply {
    Reply::CommandResult {
        simulated,
        result: CommandResult {
            command: request.command,
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: Some(ExchangeResult::RiskStatus(RiskStatus::default())),
        },
    }
}

fn mock_daemon(
    cli: &Cli,
    environment: Environment,
    execute_enabled: bool,
    probe_delay: Duration,
    on_command: impl FnMut(Request, bool) -> Reply + Clone + Send + 'static,
) -> (JoinHandle<()>, Arc<AtomicUsize>) {
    let endpoint = Endpoint::with_namespace(environment, &cli.namespace).unwrap();
    let mut listener = LocalListener::bind(&endpoint).unwrap();
    let connections = Arc::new(AtomicUsize::new(0));
    let conn_srv = Arc::clone(&connections);
    let server = tokio::spawn(async move {
        let info = DaemonInfo {
            daemon_kind: velo_command::protocol::DaemonKind::Velod,
            daemon_version: env!("CARGO_PKG_VERSION").into(),
            ipc_schema_version: velo_command::protocol::IPC_SCHEMA_VERSION,
            engine_parity_version: velo_command::protocol::ENGINE_PARITY_VERSION,
            sdk_version: velo_command::sdk_assets::SDK_VERSION.into(),
            sdk_sha256: velo_command::sdk_assets::SDK_SHA256.clone(),
            capabilities: Vec::new(),
            server_instance_id: None,
            active_jobs: None,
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
            perp_dexes: None,
            ws_action_inflight: Some(24),
            dms_timeout_secs: execute_enabled.then_some(0),
        };
        while let Ok(mut stream) = listener.accept().await {
            conn_srv.fetch_add(1, Ordering::SeqCst);
            let info = info.clone();
            let mut on_command = on_command.clone();
            tokio::spawn(async move {
                while let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await {
                    let reply = match req {
                        IpcRequest::Backtest(_) => panic!("unexpected backtest job"),
                        IpcRequest::Control(ControlRequest::DaemonInfo) => {
                            if !probe_delay.is_zero() {
                                tokio::time::sleep(probe_delay).await;
                            }
                            Reply::DaemonInfo { info: info.clone() }
                        }
                        IpcRequest::Control(ControlRequest::Shutdown) => {
                            let _ = write_frame(&mut stream, &Reply::ShutdownAck).await;
                            break;
                        }
                        IpcRequest::Command(r) => on_command(r, !info.execute_enabled),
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
async fn start_waits_for_cold_daemon_on_the_original_connection() {
    let cli = Cli::new("cold");
    let (server, connections) = mock_daemon(
        &cli,
        Environment::Testnet,
        true,
        Duration::from_millis(900),
        risk_reply,
    );
    let out = cli.start(Environment::Testnet, &["-d", "--live"]).await;
    server.abort();
    assert!(out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("mode=live | pid=3000"));
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn start_attaches_to_compatible_daemon_and_rejects_readonly_when_live_requested() {
    let cli = Cli::new("attach");
    let (server, _conns) = mock_daemon(
        &cli,
        Environment::Testnet,
        false,
        Duration::ZERO,
        risk_reply,
    );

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

#[tokio::test(flavor = "current_thread")]
async fn use_clear_keeps_selection_until_the_daemon_acknowledges_it() {
    use std::io::Write;

    let cli = Cli::new("clear");
    let (tx, requests) = std::sync::mpsc::channel();
    let mut reject_first_clear = true;
    let (server, _) = mock_daemon(
        &cli,
        Environment::Testnet,
        false,
        Duration::ZERO,
        move |request, simulated| {
            let clear = matches!(request.command, Command::Use { clear: true, .. });
            tx.send((clear, request.instrument.clone())).unwrap();
            if clear && std::mem::take(&mut reject_first_clear) {
                return Reply::CommandError {
                    error: CommandError::new("too_many_requests", "retry later"),
                };
            }
            risk_reply(request, simulated)
        },
    );
    let mut child = cli
        .command()
        .args([
            "--environment",
            "testnet",
            "--stdin",
            "--instrument",
            "BTC",
            "--json",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"use --clear\nquery risk\nuse --clear\nquery risk\nexit\n")
        .unwrap();
    let out = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap())
        .await
        .unwrap();
    server.abort();
    assert!(!out.status.success(), "{out:?}");
    assert!(out.stderr.is_empty());
    assert_eq!(
        requests.try_iter().collect::<Vec<_>>(),
        [
            (true, Some("BTC".into())),
            (false, Some("BTC".into())),
            (true, Some("BTC".into())),
            (false, None)
        ]
    );
    let results: Vec<serde_json::Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(results.len(), 4);
    assert_eq!(results[0]["error"]["code"], "too_many_requests");
    assert_eq!(results[2]["data"]["cleared"], true);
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
