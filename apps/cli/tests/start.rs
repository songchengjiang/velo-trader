use std::{
    fs,
    path::PathBuf,
    process::{Command, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use tokio::task::JoinHandle;
use velo_command::{
    dsl::compile,
    ipc::{Endpoint, LocalListener, read_frame, write_frame},
    protocol::{
        AccountConnectionStatus, CommandError, CommandResult, ControlRequest, DaemonInfo,
        Environment, ExchangeResult, IpcRequest, Reply,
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
        // The CLI finds velod as a sibling. Only install velo so a regression cannot launch velod.
        if fs::hard_link(source, &binary).is_err() {
            fs::copy(source, &binary).unwrap();
        }
        Self {
            root,
            binary,
            namespace: format!("cli-start-{test}-{}", std::process::id()),
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command
            .current_dir(self.root.path())
            .env("VELO_CI_LOOPBACK_ONLY", "1")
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
fn removed_entries_and_incompatible_connect_flags_fail_before_touching_service() {
    use std::io::Write;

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
            &["--environment", "mainnet"],
            "velo start --environment mainnet",
        ),
        (
            &["--environment=testnet", "--instrument", "BTC"],
            "velo start --environment testnet",
        ),
        (&["--workdir", "missing"], "velo start --environment paper"),
        (
            &["connect"],
            "velo start --environment <testnet|mainnet> --connect",
        ),
        (
            &["--environment", "mainnet", "CoNnEcT", "max-notional", "500"],
            "velo start --environment mainnet --connect",
        ),
        (
            &["start", "--environment", "testnet", "connect"],
            "velo start --environment testnet --connect",
        ),
        (&["start", "--connect"], "--connect requires --environment"),
        (
            &["start", "--environment", "replay", "--connect"],
            "--connect requires --environment",
        ),
        (
            &[
                "start",
                "--environment",
                "testnet",
                "--connect",
                "--instrument=",
            ],
            "--instrument requires a non-blank symbol",
        ),
        (
            &[
                "start",
                "--environment",
                "mainnet",
                "--connect",
                "--instrument",
                " \t ",
            ],
            "--instrument requires a non-blank symbol",
        ),
        (
            &[
                "--environment",
                "testnet",
                "query",
                "instrument",
                "--connect",
            ],
            "velo start --environment testnet --connect",
        ),
        (
            &["--environment", "testnet", "stop", "--connect"],
            "velo start --environment testnet --connect",
        ),
        (
            &["--environment", "testnet", "disconnect --connect=true"],
            "velo start --environment testnet --connect",
        ),
        (
            &["--", "--connect"],
            "velo start --environment <testnet|mainnet> --connect",
        ),
        (
            &[
                "start",
                "--environment",
                "testnet",
                "--offline",
                "--connect",
            ],
            "--offline",
        ),
    ] {
        let out = cli.run(args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?}: {out:?}");
        assert!(stderr.contains(hint), "{args:?}: {stderr}");
        assert!(out.stdout.is_empty(), "{args:?}: {out:?}");
        assert!(!cli.root.path().join("data").exists(), "{args:?}");
    }

    fs::write(
        cli.root.path().join("aliases.json"),
        r#"{"trade":"connect max-notional 500"}"#,
    )
    .unwrap();
    let alias = cli.run(&["--environment", "mainnet", "trade"]);
    assert!(!alias.status.success(), "{alias:?}");
    assert!(
        String::from_utf8_lossy(&alias.stderr)
            .contains("velo start --environment mainnet --connect")
    );
    let mut script = cli
        .command()
        .args(["--environment", "testnet", "--stdin"])
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    script
        .stdin
        .take()
        .unwrap()
        .write_all(b"connect\n")
        .unwrap();
    let out = script.wait_with_output().unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("interactive testnet or mainnet prompt"));
    let quoted = cli.run(&[
        "alias",
        "echo_flag",
        r#"strat cmd demo echo message="--connect""#,
    ]);
    assert!(quoted.status.success(), "{quoted:?}");
    let listed = cli.run(&["alias", "list"]);
    assert!(listed.status.success(), "{listed:?}");
    assert!(String::from_utf8_lossy(&listed.stdout).contains(r#"message="--connect""#));
    assert!(!cli.root.path().join("data").exists());

    for args in [
        &["start", "--help"][..],
        &["help", "connect"],
        &["bt", "--help"],
    ] {
        let out = cli.run(args);
        assert!(out.status.success(), "{args:?}: {out:?}");
        if args[0] != "bt" {
            assert!(
                String::from_utf8_lossy(&out.stdout).contains("--connect"),
                "{out:?}"
            );
        }
    }
}

#[derive(Clone, Copy)]
enum Activation {
    Success,
    Denied,
    ReadOnlyAfterReply,
    ChangedRiskAfterReply,
}

fn account_connection(info: &DaemonInfo, already_in_state: bool) -> Reply {
    command_result(
        if info.execute_enabled {
            "connect"
        } else {
            "disconnect"
        },
        ExchangeResult::AccountConnection(AccountConnectionStatus {
            environment: info.environment,
            connected: info.execute_enabled,
            already_in_state,
            account_id: None,
            max_order_notional: info.max_order_notional,
            max_market_exposure: info.max_market_exposure,
            max_account_exposure: info.max_account_exposure,
            max_adverse_price_bps: info.max_adverse_price_bps,
            max_spread_bps: info.max_spread_bps,
            ws_action_inflight: info.ws_action_inflight,
            db: None,
        }),
    )
}

fn mock_daemon(
    cli: &Cli,
    environment: Environment,
    activation: Activation,
) -> (JoinHandle<()>, Arc<AtomicUsize>) {
    let endpoint = Endpoint::with_namespace(environment, &cli.namespace).unwrap();
    let mut listener = LocalListener::bind(&endpoint).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = Arc::clone(&attempts);
    let server = tokio::spawn(async move {
        let mut info = DaemonInfo {
            pid: 3000,
            environment,
            execute_enabled: false,
            offline: false,
            book_feed: "l2".into(),
            log_path: None,
            max_order_notional: Some("500".parse().unwrap()),
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: Some(24),
            db_health: None,
        };
        let mut ready_observed = false;
        loop {
            let mut stream = listener.accept().await.unwrap();
            let Some(request) = read_frame::<_, IpcRequest>(&mut stream).await.unwrap() else {
                continue;
            };
            let reply = match request {
                IpcRequest::Control(ControlRequest::DaemonInfo) => {
                    ready_observed = true;
                    Reply::DaemonInfo { info: info.clone() }
                }
                IpcRequest::Command(request) if request.expression == "connect" => {
                    assert!(ready_observed, "connect only after DaemonInfo readiness");
                    assert!(!info.execute_enabled, "reuse must be guarded");
                    assert!(request.instrument.is_none() && request.workdir.is_none());
                    server_attempts.fetch_add(1, Ordering::Relaxed);
                    match activation {
                        Activation::Denied => Reply::CommandError {
                            error: CommandError::new(
                                "active_strategies_present",
                                "mock rejected activation",
                            ),
                        },
                        Activation::Success
                        | Activation::ReadOnlyAfterReply
                        | Activation::ChangedRiskAfterReply => {
                            info.execute_enabled = true;
                            let reply = account_connection(&info, false);
                            if matches!(activation, Activation::ReadOnlyAfterReply) {
                                info.execute_enabled = false;
                            }
                            if matches!(activation, Activation::ChangedRiskAfterReply) {
                                info.max_order_notional = None;
                            }
                            reply
                        }
                    }
                }
                IpcRequest::GuardedCommand(request) => {
                    assert!(request.expected_execute_mode && info.execute_enabled);
                    match request.guarded_command.expression.as_str() {
                        "connect" => account_connection(&info, true),
                        "disconnect" => {
                            info.execute_enabled = false;
                            account_connection(&info, false)
                        }
                        other => panic!("unexpected guarded command: {other}"),
                    }
                }
                IpcRequest::Command(request) if request.expression == "query instrument" => {
                    use velo_command::protocol::{InstrumentInfo, MarketProduct};
                    if request.instrument.as_deref() == Some("BTC") {
                        assert!(
                            request
                                .workdir
                                .as_deref()
                                .is_some_and(|path| path.ends_with("workspace"))
                        );
                        command_result(
                            "query instrument",
                            ExchangeResult::Instrument(InstrumentInfo {
                                symbol: "BTC-USD-PERP.HYPERLIQUID".into(),
                                instrument: "BTC-USD-PERP.HYPERLIQUID".parse().unwrap(),
                                product: MarketProduct::Perpetual,
                                price_increment: "0.1".parse().unwrap(),
                                size_increment: "0.01".parse().unwrap(),
                            }),
                        )
                    } else {
                        Reply::CommandError {
                            error: CommandError::new(
                                "unknown_instrument",
                                "mock has no such instrument",
                            ),
                        }
                    }
                }
                other => panic!("unexpected request: {other:?}"),
            };
            write_frame(&mut stream, &reply).await.unwrap();
        }
    });
    (server, attempts)
}

fn command_result(expression: &str, exchange: ExchangeResult) -> Reply {
    Reply::CommandResult {
        simulated: false,
        result: CommandResult {
            command: compile(expression).unwrap(),
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: Some(exchange),
        },
    }
}

#[tokio::test]
async fn start_only_activates_on_request_and_reuses_live_daemons() {
    let cli = Cli::new("success");
    for environment in [Environment::Mainnet, Environment::Testnet] {
        let (server, attempts) = mock_daemon(&cli, environment, Activation::Success);
        let read_only = cli.start(environment, &[]).await;
        assert!(read_only.status.success(), "{read_only:?}");
        assert!(String::from_utf8_lossy(&read_only.stdout).contains("mode=read-only"));

        let conflict = cli
            .start(environment, &["--connect", "--max-order-notional", "600"])
            .await;
        assert!(!conflict.status.success(), "{conflict:?}");
        assert!(String::from_utf8_lossy(&conflict.stderr).contains("--max-order-notional"));
        assert_eq!(attempts.load(Ordering::Relaxed), 0);

        for extra in [
            &["--connect", "--instrument", "INVALID_123"][..],
            &["--connect", "--instrument", "INVALID_123", "-d"],
        ] {
            let invalid = cli.start(environment, extra).await;
            assert!(!invalid.status.success(), "{invalid:?}");
            assert!(String::from_utf8_lossy(&invalid.stderr).contains("unknown_instrument"));
            assert!(invalid.stdout.is_empty());
            assert_eq!(attempts.load(Ordering::Relaxed), 0);
        }

        for flags in [
            &["--connect", "-d", "--max-order-notional", "500"][..],
            &["--connect"],
            &[],
        ] {
            let live = cli.start(environment, flags).await;
            let stdout = String::from_utf8_lossy(&live.stdout);
            assert!(live.status.success(), "{live:?}");
            assert!(stdout.contains("pid=3000, mode=LIVE"), "{stdout}");
            assert!(
                !stdout.contains("velo["),
                "redirected stdio must skip the REPL: {stdout}"
            );
            assert_eq!(attempts.load(Ordering::Relaxed), 1);
        }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
}

#[tokio::test]
async fn start_connect_fails_when_denied_or_live_mode_is_unconfirmed() {
    for (test, activation, message) in [
        ("denied", Activation::Denied, "active_strategies_present"),
        (
            "unconfirmed",
            Activation::ReadOnlyAfterReply,
            "could not verify live execution",
        ),
        (
            "limits-drift",
            Activation::ChangedRiskAfterReply,
            "--max-order-notional",
        ),
    ] {
        let cli = Cli::new(test);
        let (server, attempts) = mock_daemon(&cli, Environment::Testnet, activation);
        let out = cli
            .start(
                Environment::Testnet,
                &["--connect", "--max-order-notional", "500"],
            )
            .await;
        assert!(!out.status.success(), "{out:?}");
        assert!(out.stdout.is_empty(), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(message),
            "{out:?}"
        );
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn interactive_start_keeps_workspace_instrument_and_live_prompt_in_same_session() {
    use std::{
        fs::File,
        io::{Read, Write},
        os::fd::{AsRawFd, FromRawFd},
        time::{Duration, Instant},
    };

    let cli = Cli::new("tty");
    let (server, attempts) = mock_daemon(&cli, Environment::Mainnet, Activation::Success);
    let (denied_server, denied_attempts) =
        mock_daemon(&cli, Environment::Testnet, Activation::Denied);
    let mut denied_cmd = cli.command();
    denied_cmd.args(["start", "--environment", "testnet"]);
    let workspace = cli.root.path().join("workspace");
    fs::create_dir_all(workspace.join("strategies")).unwrap();
    fs::write(workspace.join("strategies/fixture.ts"), "").unwrap();
    let mut invalid_cmd = cli.command();
    invalid_cmd.args([
        "start",
        "--environment",
        "mainnet",
        "--connect",
        "--instrument",
        "INVALID_123",
    ]);
    let session = || {
        let mut cmd = cli.command();
        cmd.args([
            "start",
            "--environment",
            "mainnet",
            "--instrument",
            "BTC",
            "--workdir",
        ])
        .arg(&workspace);
        cmd
    };
    let cmd = session();
    let mut startup_cmd = session();
    startup_cmd.arg("--connect");

    tokio::task::spawn_blocking(move || {
        let open_terminal = |mut cmd: Command| {
            let (mut master, mut slave) = (-1, -1);
            let opened = unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            };
            assert_eq!(opened, 0, "{}", std::io::Error::last_os_error());
            // openpty returned two owned descriptors. Keep the master outside the child.
            let master = unsafe { File::from_raw_fd(master) };
            let slave = unsafe { File::from_raw_fd(slave) };
            let child = cmd
                .stdin(slave.try_clone().unwrap())
                .stdout(slave.try_clone().unwrap())
                .stderr(slave)
                .spawn()
                .unwrap();
            (master, child)
        };
        let read_until = |master: &mut File, needles: &[&str]| {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut seen = Vec::new();
            while Instant::now() < deadline {
                let mut fd = libc::pollfd {
                    fd: master.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                let timeout_ms = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis() as i32;
                if unsafe { libc::poll(&mut fd, 1, timeout_ms) } <= 0 {
                    break;
                }
                let mut buf = [0; 512];
                match master.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => seen.extend_from_slice(&buf[..n]),
                }
                let output = String::from_utf8_lossy(&seen);
                if needles.iter().all(|&needle| output.contains(needle)) {
                    return true;
                }
            }
            eprintln!("missing {needles:?} in {}", String::from_utf8_lossy(&seen));
            false
        };
        let enter = |master: &mut File, line: &str, expected: &[&str]| {
            writeln!(master, "{line}").is_ok() && read_until(master, expected)
        };
        let wait_for_exit = |mut child: std::process::Child, expect_exit: bool| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while expect_exit && Instant::now() < deadline {
                if let Some(status) = child.try_wait().unwrap() {
                    return status;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let _ = child.kill();
            child.wait().unwrap();
            panic!("session did not complete");
        };
        let (mut invalid_master, invalid_child) = open_terminal(invalid_cmd);
        let rejected = read_until(&mut invalid_master, &["unknown_instrument"]);
        assert!(!wait_for_exit(invalid_child, rejected).success());
        let (mut denied, denied_child) = open_terminal(denied_cmd);
        let testnet = "velo[testnet:ro]> ";
        let stayed_read_only = read_until(&mut denied, &[testnet])
            && enter(
                &mut denied,
                "connect",
                &["active_strategies_present", testnet],
            )
            && enter(
                &mut denied,
                "help connect",
                &["interactive prompt", testnet],
            )
            && denied.write_all(b"exit\n").is_ok();
        assert!(wait_for_exit(denied_child, stayed_read_only).success());
        let (mut master, child) = open_terminal(cmd);
        let ro = "velo[mainnet:ro BTC-USD-PERP.HYPERLIQUID]> ";
        let live = "velo[mainnet:LIVE BTC-USD-PERP.HYPERLIQUID]> ";
        let reconnected = read_until(&mut master, &[ro])
            && enter(&mut master, "connect", &["Connected", live])
            && enter(
                &mut master,
                "strat list",
                &["fixture  strategies/fixture.ts", live],
            )
            && enter(&mut master, "connect", &["Already connected", live])
            && enter(&mut master, "disconnect", &["Disconnected", ro])
            && enter(&mut master, "CoNnEcT", &["Connected", live])
            && enter(&mut master, "use --clear", &["velo[mainnet:LIVE]> "])
            && master.write_all(b"exit\n").is_ok();
        assert!(wait_for_exit(child, reconnected).success());
        let (mut startup, startup_child) = open_terminal(startup_cmd);
        let reused = read_until(&mut startup, &[live])
            && enter(
                &mut startup,
                "strat list",
                &["fixture  strategies/fixture.ts", live],
            )
            && startup.write_all(b"exit\n").is_ok();
        assert!(wait_for_exit(startup_child, reused).success());
    })
    .await
    .unwrap();
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(denied_attempts.load(Ordering::Relaxed), 1);
    denied_server.abort();
    assert!(denied_server.await.unwrap_err().is_cancelled());
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}
