// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Real CLI processes, ephemeral TLS and private IPC. Only the daemon is simulated.

use std::{
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncWrite};
use velo_command::{
    data_dir::{daemon_lock_path_in, daemon_log_path_in},
    ipc::{Endpoint, LocalListener, read_frame, write_frame},
    protocol::{
        AccountSummary, CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult,
        IPC_SCHEMA_VERSION, IpcRequest, QuoteSnapshot, Reply,
    },
};
use velo_remote::gateway_stub::{GatewaySession, LoopbackGatewayServer};

const CLOUD: &str = "cloud-test";
const PAPER: Environment = Environment::Paper;
const QUOTE: &[&str] = &["--environment", "paper", "query", "quote", "-s", "BTC"];

fn token() -> String {
    let mut bytes = [0; 24];
    rustls::crypto::aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut bytes)
        .unwrap();
    use sha2::{Digest, Sha256};
    format!("velo_pat_{:x}", Sha256::digest(bytes))
}

fn paper_info(pid: u32) -> DaemonInfo {
    serde_json::from_value(json!({
        "daemon_kind":"velod", "daemon_version":"fixture", "ipc_schema_version":IPC_SCHEMA_VERSION,
        "engine_parity_version":velo_command::protocol::ENGINE_PARITY_VERSION,
        "sdk_version":velo_command::sdk_assets::SDK_VERSION,"sdk_sha256":*velo_command::sdk_assets::SDK_SHA256,
        "pid":pid, "environment":"paper", "execute_enabled":false, "offline":false,
        "book_feed":"l2Book"
    }))
    .unwrap()
}

#[derive(Default, Debug)]
struct Trace {
    // One entry per authenticated TLS connection, never retain the token.
    wakes: Vec<bool>,
    info: usize,
    shutdowns: usize,
    commands: Vec<&'static str>,
    withheld_since: Option<Instant>,
    unexpected: bool,
}

type Events = Arc<Mutex<Trace>>;

#[derive(Clone, Copy)]
enum Fault {
    None,
    Disconnect,
    PartialReply,
    WithholdReply,
    CloseAfterQuote,
    CloseAfterQuoteAndFailRetry,
    RejectRead,
}

// A second read remains active while withholding a reply. This catches a replay
// on the same stream as well as a replay on a new authenticated connection.
async fn serve(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    info: DaemonInfo,
    events: Events,
    fault: Fault,
) {
    let mut identified = false;
    while let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await {
        let mut close_after_reply = false;
        let reply = match req {
            IpcRequest::Control(ControlRequest::DaemonInfo) => {
                events.lock().unwrap().info += 1;
                identified = true;
                Reply::DaemonInfo { info: info.clone() }
            }
            IpcRequest::Control(ControlRequest::Shutdown) => {
                events.lock().unwrap().shutdowns += 1;
                close_after_reply = true;
                Reply::ShutdownAck
            }
            IpcRequest::Backtest(_) => {
                events.lock().unwrap().unexpected = true;
                return;
            }
            IpcRequest::Command(req) => {
                let name = req.command.canonical_name();
                {
                    let mut log = events.lock().unwrap();
                    log.unexpected |= !identified;
                    log.commands.push(name);
                }
                let mut result = CommandResult {
                    command: req.command,
                    limit: None,
                    market_estimate: None,
                    quote: None,
                    exchange: None,
                };
                match name {
                    "query.quote" => {
                        result.quote = Some(QuoteSnapshot {
                            instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
                            bid_price: 50000.into(),
                            ask_price: 50001.into(),
                            bid_size: 2.into(),
                            ask_size: 3.into(),
                            ts_event_ms: 1700000000123,
                        });
                        close_after_reply = matches!(
                            fault,
                            Fault::CloseAfterQuote | Fault::CloseAfterQuoteAndFailRetry
                        );
                    }
                    "query.balance" => {
                        if matches!(
                            fault,
                            Fault::CloseAfterQuoteAndFailRetry | Fault::RejectRead
                        ) {
                            return;
                        }
                        result.exchange = Some(ExchangeResult::Account(AccountSummary {
                            account_id: format!("mock-{}", info.pid),
                            account_type: "margin".into(),
                            base_currency: Some("USDC".into()),
                            balances: vec![],
                            margins: vec![],
                            ts_event_ms: 1700000000124,
                        }));
                    }
                    _ => match fault {
                        Fault::Disconnect => return,
                        Fault::PartialReply => {
                            // The header and part of a real reply arrive, but no
                            // complete business outcome can be decoded.
                            use tokio::io::AsyncWriteExt;
                            let mut frame = Vec::new();
                            write_frame(
                                &mut frame,
                                &Reply::CommandResult {
                                    simulated: true,
                                    result,
                                },
                            )
                            .await
                            .unwrap();
                            stream.write_all(&frame[..frame.len() - 1]).await.unwrap();
                            stream.flush().await.unwrap();
                            return;
                        }
                        Fault::WithholdReply => {
                            events.lock().unwrap().withheld_since = Some(Instant::now());
                            continue;
                        }
                        _ => {
                            events.lock().unwrap().unexpected = true;
                            return;
                        }
                    },
                }
                Reply::CommandResult {
                    simulated: true,
                    result,
                }
            }
        };
        if write_frame(&mut stream, &reply).await.is_err() || close_after_reply {
            return;
        }
    }
}

fn listen(namespace: &str, pid: u32, events: Events) -> Arc<Endpoint> {
    let endpoint = Arc::new(Endpoint::with_namespace(PAPER, namespace).unwrap());
    let mut listener = LocalListener::bind(&endpoint).unwrap();
    tokio::spawn(async move {
        while let Ok(stream) = listener.accept().await {
            tokio::spawn(serve(stream, paper_info(pid), events.clone(), Fault::None));
        }
    });
    endpoint
}

struct Fixture {
    root: TempDir,
    ns: String,
    secret: String,
    events: Events,
    server: LoopbackGatewayServer,
}

impl Fixture {
    async fn new(info: DaemonInfo, fault: Fault, bridge: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let ns = format!("pr08-{}-{}", std::process::id(), &token()[9..21]);
        let secret = token();
        let events = Events::default();
        let backend = bridge.then(|| listen(&format!("{ns}-backend"), info.pid, events.clone()));
        let trace = events.clone();
        let server =
            LoopbackGatewayServer::start(secret.clone(), move |session: GatewaySession| {
                let events = trace.clone();
                let endpoint = backend.clone();
                let info = info.clone();
                async move {
                    {
                        let hello = &session.handshake;
                        let mut log = events.lock().unwrap();
                        log.wakes.push(hello.wake_if_stopped);
                        let tls = session.stream.get_ref().1;
                        log.unexpected |= hello.environment != PAPER
                            || hello.version != 1
                            || hello.client_version.is_empty()
                            || tls.protocol_version() != Some(rustls::ProtocolVersion::TLSv1_3)
                            || tls.alpn_protocol() != Some(b"velo-rpc/v1".as_slice());
                    }
                    if let Some(endpoint) = endpoint {
                        // EOF from the CLI can also close the bidirectional copy.
                        let _ = session.bridge(&endpoint).await;
                    } else {
                        serve(session.stream, info, events, fault).await;
                    }
                }
            })
            .await
            .unwrap();
        fs::write(root.path().join("ca.pem"), server.ca_cert_pem()).unwrap();
        Self {
            root,
            ns,
            secret,
            events,
            server,
        }
    }

    fn data(&self) -> PathBuf {
        self.root.path().join("data")
    }

    fn cli(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_velo"));
        for (key, _) in std::env::vars_os() {
            if key
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("VELO_")
            {
                cmd.env_remove(key);
            }
        }
        cmd.current_dir(self.root.path())
            .env("VELO_DATA_DIR", self.data())
            .env("VELO_IPC_NAMESPACE", &self.ns)
            .env("VELO_CI_LOOPBACK_ONLY", "1")
            .env("VELO_ALIASES_FILE", self.root.path().join("aliases.json"))
            .env("VELO_DAEMON_BIN", self.root.path().join("no-velod"))
            .arg("--json")
            .args(args);
        cmd
    }

    async fn run(&self, mut cmd: Command, input: &str) -> Output {
        let input = input.to_owned();
        let output = tokio::task::spawn_blocking(move || {
            let mut child = cmd
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            // Drain both pipes even for large backtest reports. A runaway retry
            // loop must fail this case without leaving a blocked worker behind.
            fn drain(mut pipe: impl Read) -> Vec<u8> {
                let mut bytes = Vec::new();
                pipe.read_to_end(&mut bytes).unwrap();
                bytes
            }
            let stdout = child.stdout.take().unwrap();
            let stderr = child.stderr.take().unwrap();
            let stdout = std::thread::spawn(move || drain(stdout));
            let stderr = std::thread::spawn(move || drain(stderr));
            let sent = child.stdin.take().unwrap().write_all(input.as_bytes());
            let deadline = Instant::now() + Duration::from_secs(90);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("private CLI child exceeded the test deadline");
                }
                std::thread::sleep(Duration::from_millis(10));
            };
            sent.unwrap();
            Output {
                status,
                stdout: stdout.join().unwrap(),
                stderr: stderr.join().unwrap(),
            }
        })
        .await
        .unwrap();
        for bytes in [&output.stdout, &output.stderr] {
            assert!(
                !String::from_utf8_lossy(bytes).contains(&self.secret),
                "unredacted token in CLI output"
            );
        }
        output
    }

    async fn one(&self, args: &[&str], code: i32) -> Value {
        single(self.run(self.cli(args), "").await, code)
    }

    async fn batch(&self, input: &str, code: i32) -> Vec<Value> {
        decode(
            self.run(self.cli(&["--environment", "paper", "--stdin"]), input)
                .await,
            code,
        )
    }

    async fn login(&self) {
        self.login_at(&self.server.endpoint()).await;
    }

    async fn login_at(&self, endpoint: &str) {
        let mut cmd = self.cli(&[
            "auth",
            "login",
            "--token-stdin",
            "--profile",
            CLOUD,
            "--endpoint",
            endpoint,
            "--ca-cert",
        ]);
        cmd.arg(self.root.path().join("ca.pem"));
        let row = single(self.run(cmd, &format!("{}\n", self.secret)).await, 0);
        assert_eq!(row["command"], "auth.login");
        assert_eq!(row["data"]["active_profile"], CLOUD);
        assert_eq!(row["data"]["authenticated"], true);
        self.check_route(&[], &[]);
    }

    fn check_route(&self, wakes: &[bool], commands: &[&str]) {
        let trace = self.events.lock().unwrap();
        assert!(!trace.unexpected, "{trace:?}");
        assert_eq!(trace.wakes, wakes, "{trace:?}");
        assert_eq!(trace.commands, commands, "{trace:?}");
        for namespace in [None, Some(self.ns.as_str())] {
            assert!(
                !daemon_log_path_in(&self.data(), PAPER, namespace)
                    .unwrap()
                    .exists()
            );
            assert!(
                !daemon_lock_path_in(&self.data(), PAPER, namespace)
                    .unwrap()
                    .exists()
            );
        }
    }
}

fn decode(output: Output, code: i32) -> Vec<Value> {
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    assert!(output.stdout.ends_with(b"\n"));
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["schema_version"], 1);
            assert!(row["command"].is_string());
            if row["ok"].as_bool().unwrap() {
                assert!(row.get("data").is_some() && row.get("error").is_none());
            } else {
                assert!(row["error"]["code"].is_string());
            }
            row
        })
        .collect()
}

fn single(output: Output, code: i32) -> Value {
    let mut rows = decode(output, code);
    assert_eq!(rows.len(), 1);
    let row = rows.pop().unwrap();
    assert_eq!(row["ok"], code == 0, "{row}");
    row
}

fn assert_error(row: &Value, code: &str, category: &str) {
    assert_eq!(row["ok"], false, "{row}");
    assert_eq!(row["error"]["code"], code, "{row}");
    assert_eq!(row["error"]["category"], category);
    assert_eq!(row["error"]["retryable"], false);
}

fn assert_unknown(row: &Value, name: &str) {
    assert_eq!(row["command"], name);
    assert_error(row, "execution_incomplete", "execution_incomplete");
    let message = row["error"]["message"].as_str().unwrap().to_lowercase();
    assert!(
        message.contains("query") || message.contains("check") || message.contains("查询"),
        "{message}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn profile_persistence_precedence_redaction_and_logout() {
    let f = Fixture::new(paper_info(42), Fault::None, true).await;
    let local = Events::default();
    let _local = listen(&f.ns, 77, local.clone());
    let profiles = f.data().join("config/profiles.json");
    let credentials = f.data().join("config/credentials.json");
    let status = ["--environment", "paper", "status"];
    assert_eq!(f.one(&status, 0).await["data"]["pid"], 77);
    assert!(!profiles.exists() && !credentials.exists());
    f.login().await;

    let config = fs::read_to_string(&profiles).unwrap();
    assert!(!config.contains(&f.secret));
    let config: Value = serde_json::from_str(&config).unwrap();
    assert_eq!(config["schema_version"], 1);
    assert_eq!(config["active_profile"], CLOUD);
    assert_eq!(config["profiles"][CLOUD]["endpoint"], f.server.endpoint());
    assert!(
        fs::read_to_string(&credentials)
            .unwrap()
            .contains(&f.secret)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&credentials).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let auth = f.one(&["auth", "status"], 0).await;
    assert_eq!(auth["command"], "auth.status");
    assert_eq!(auth["data"]["credential_source"], "credentials_file");
    assert_eq!(auth["data"]["authenticated"], true);
    assert_eq!(
        auth["data"]["token_preview"],
        format!("velo_pat_...{}", &f.secret[f.secret.len() - 4..])
    );
    let ls = f.one(&["profile", "ls"], 0).await;
    assert_eq!(ls["command"], "profile.ls");
    for name in ["local-dev", CLOUD] {
        assert!(ls["data"].to_string().contains(name));
    }
    let show = f.one(&["profile", "show", CLOUD], 0).await;
    assert_eq!(show["command"], "profile.show");
    assert_eq!(show["data"]["endpoint"], f.server.endpoint());
    f.check_route(&[], &[]);

    let row = f
        .one(
            &[
                "--target",
                "local",
                "--profile",
                CLOUD,
                "--no-autostart",
                "query",
                "balance",
            ],
            0,
        )
        .await;
    assert_eq!(row["data"]["exchange"]["data"]["account_id"], "mock-77");
    assert_eq!(local.lock().unwrap().commands, ["query.balance"]);
    assert_eq!(
        f.one(&["--profile", "local-dev", "status"], 0).await["data"]["pid"],
        77
    );
    f.check_route(&[], &[]);
    assert_eq!(f.one(&status, 0).await["data"]["pid"], 42);
    let used = f.one(&["profile", "use", "local-dev"], 0).await;
    assert_eq!(used["command"], "profile.use");
    assert_eq!(f.one(&status, 0).await["data"]["pid"], 77);
    assert_eq!(
        f.one(&["--profile", CLOUD, "status"], 0).await["data"]["pid"],
        42
    );
    f.one(&["profile", "use", CLOUD], 0).await;
    assert_eq!(
        f.one(&["auth", "logout"], 0).await["command"],
        "auth.logout"
    );
    assert!(!credentials.exists() || !fs::read_to_string(credentials).unwrap().contains(&f.secret));
    assert_eq!(
        f.one(&["auth", "status"], 0).await["data"]["authenticated"],
        false
    );
    let denied = f.one(&["--no-autostart", "query", "balance"], 1).await;
    assert_error(&denied, "remote_auth_required", "policy_denied");
    f.check_route(&[false, false], &[]);
}

#[tokio::test(flavor = "current_thread")]
async fn transparent_bridge_preserves_frames_and_reuses_one_tls_session() {
    let f = Fixture::new(paper_info(42), Fault::None, true).await;
    f.login().await;
    let status = f.one(&["--environment", "paper", "status"], 0).await;
    assert_eq!(status["data"]["pid"], 42);
    assert_eq!(status["data"]["running"], true);
    assert_eq!(status["data"]["daemon_kind"], "velod");
    f.check_route(&[false], &[]);
    let quote = f.one(QUOTE, 0).await;
    assert_eq!(quote["command"], "query.quote");
    assert_eq!(quote["data"]["quote"]["bid_price"], "50000");
    assert_eq!(quote["data"]["command"]["target"]["symbol"], "BTC");
    f.check_route(&[false, true], &["query.quote"]);
    let rows = f
        .batch("query quote -s BTC\nquery balance\nquery quote -s BTC\n", 0)
        .await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], quote);
    assert_eq!(rows[1]["data"]["exchange"]["data"]["account_id"], "mock-42");
    assert_eq!(rows[2], quote);
    f.check_route(
        &[false, true, true],
        &["query.quote", "query.quote", "query.balance", "query.quote"],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn start_wakes_but_attach_status_and_stop_do_not() {
    let f = Fixture::new(paper_info(42), Fault::None, false).await;
    f.login().await;
    let start = f
        .one(
            &[
                "start",
                "--target",
                "cloud",
                "--environment",
                "paper",
                "--detach",
            ],
            0,
        )
        .await;
    assert_eq!(start["data"]["pid"], 42);
    f.check_route(&[true], &[]);
    f.one(&["--no-autostart", "query", "balance"], 0).await;
    f.check_route(&[true, false], &["query.balance"]);
    let status = f
        .one(&["status", "--profile", CLOUD, "--environment", "paper"], 0)
        .await;
    assert_eq!(status["data"], start["data"]);
    f.check_route(&[true, false, false], &["query.balance"]);
    // Trailing target must still select the lifecycle command, never a stop order.
    let stop = f
        .one(&["stop", "--target", "cloud", "--environment", "paper"], 0)
        .await;
    assert_eq!(stop["data"]["stopped"], true);
    assert_eq!(stop["data"]["was_running"], true);
    f.check_route(&[true, false, false, false], &["query.balance"]);
    assert_eq!(f.events.lock().unwrap().shutdowns, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn stopped_instance_is_not_woken_by_status_stop_or_attach() {
    use velo_remote::{
        RemoteHandshake, RemoteHandshakeErrorCode, RemoteInstanceState, SecretToken,
        gateway_stub::GatewayBackend,
    };

    struct Sleeping {
        expected: SecretToken,
        events: Events,
    }
    impl GatewayBackend for Sleeping {
        async fn authorize(
            &self,
            req: &RemoteHandshake,
        ) -> Result<RemoteInstanceState, RemoteHandshakeErrorCode> {
            self.expected.authorize(req).await?;
            self.events.lock().unwrap().wakes.push(req.wake_if_stopped);
            Ok(if req.wake_if_stopped {
                RemoteInstanceState::Woken
            } else {
                RemoteInstanceState::Stopped
            })
        }
    }

    let root = tempfile::tempdir().unwrap();
    let secret = token();
    let events = Events::default();
    let observed = events.clone();
    let server = LoopbackGatewayServer::with_backend(
        Sleeping {
            expected: SecretToken(secret.clone()),
            events: events.clone(),
        },
        move |session| {
            serve(
                session.stream,
                paper_info(42),
                observed.clone(),
                Fault::None,
            )
        },
    )
    .await
    .unwrap();
    fs::write(root.path().join("ca.pem"), server.ca_cert_pem()).unwrap();
    let f = Fixture {
        root,
        ns: format!("sleep-{}", std::process::id()),
        secret,
        events,
        server,
    };
    f.login().await;
    let status = f.one(&["status", "--target", "cloud"], 0).await;
    assert_eq!(status["data"]["running"], false);
    let stop = f.one(&["stop", "--target=cloud"], 0).await;
    assert_eq!(stop["data"]["was_running"], false);
    let attach = f.one(&["--no-autostart", "query", "balance"], 1).await;
    assert_eq!(attach["error"]["code"], "daemon_not_running");
    f.check_route(&[false, false, false], &[]);
    assert_eq!(f.events.lock().unwrap().info, 0);
    assert_eq!(f.events.lock().unwrap().shutdowns, 0);
    let row = f.one(QUOTE, 0).await;
    assert_eq!(row["data"]["quote"]["bid_price"], "50000");
    f.check_route(&[false, false, false, true], &["query.quote"]);
}

#[tokio::test(flavor = "current_thread")]
async fn post_write_disconnect_never_replays_even_on_a_reused_stream() {
    let f = Fixture::new(paper_info(42), Fault::Disconnect, false).await;
    f.login().await;
    f.one(&["strat", "init", "demo"], 0).await;
    for (name, expression) in [
        ("limit", "limit buy 0.01 50000 -s BTC"),
        ("amend", "amend 123 -s BTC --price 49000 --amount 0.005"),
        ("cancel", "cancel 123 -s BTC"),
        ("close", "close --all"),
        ("nuke", "nuke"),
        ("leverage", "leverage 2 --mode isolated -s BTC"),
        ("twap.buy", "twap buy 108$ --minutes 5 -s BTC"),
        ("halt", "halt"),
        ("resume", "resume"),
        ("risk.set", "risk set --max-order-notional 100"),
        ("strat.deploy", "strat deploy demo"),
        ("strat.start", "strat start demo -s BTC"),
        ("strat.stop", "strat stop run-1"),
    ] {
        *f.events.lock().unwrap() = Trace::default();
        // A preceding successful query makes the write eligible for the stale
        // connection branch if its idempotency classification ever regresses.
        let rows = f
            .batch(&format!("query quote -s BTC\n{expression}\n"), 1)
            .await;
        assert_eq!(rows.len(), 2, "{name}");
        assert_eq!(rows[0]["ok"], true);
        assert_unknown(&rows[1], name);
        f.check_route(&[true], &["query.quote", name]);
    }
    *f.events.lock().unwrap() = Trace::default();
    let row = f
        .one(
            &[
                "--environment",
                "paper",
                "limit",
                "buy",
                "0.01",
                "50000",
                "-s",
                "BTC",
            ],
            1,
        )
        .await;
    assert_unknown(&row, "limit");
    f.check_route(&[true], &["limit"]);
}

#[tokio::test(flavor = "current_thread")]
async fn truncated_reply_leaves_write_outcome_unknown() {
    let f = Fixture::new(paper_info(42), Fault::PartialReply, false).await;
    f.login().await;
    let row = f
        .one(&["--no-autostart", "cancel", "123", "-s", "BTC"], 1)
        .await;
    assert_unknown(&row, "cancel");
    f.check_route(&[false], &["cancel"]);
}

#[tokio::test(flavor = "current_thread")]
async fn write_timeout_discards_stream_before_next_explicit_query() {
    let f = Fixture::new(paper_info(42), Fault::WithholdReply, false).await;
    f.login().await;
    let rows = f
        .batch("query quote -s BTC\ncancel 123 -s BTC\nquery balance\n", 1)
        .await;
    // The server never closes or answers the cancel. Exercise the real paper deadline.
    let started = f.events.lock().unwrap().withheld_since.unwrap();
    assert!(started.elapsed() >= Duration::from_secs(9));
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["ok"], true);
    assert_unknown(&rows[1], "cancel");
    assert_eq!(rows[2]["ok"], true);
    assert_eq!(rows[2]["data"]["exchange"]["data"]["account_id"], "mock-42");
    f.check_route(&[true, true], &["query.quote", "cancel", "query.balance"]);
    assert_eq!(f.events.lock().unwrap().info, 2);
}

#[tokio::test(flavor = "current_thread")]
async fn stale_read_reconnects_once_and_revalidates_daemon_info() {
    for (fault, exit) in [
        (Fault::CloseAfterQuote, 0),
        (Fault::CloseAfterQuoteAndFailRetry, 1),
    ] {
        let f = Fixture::new(paper_info(42), fault, false).await;
        f.login().await;
        let rows = f.batch("query quote -s BTC\nquery balance\n", exit).await;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["ok"], true);
        assert_eq!(rows[1]["command"], "query.balance");
        assert_eq!(rows[1]["ok"], exit == 0);
        if exit == 0 {
            assert_eq!(rows[1]["data"]["exchange"]["data"]["account_id"], "mock-42");
        } else {
            assert_eq!(rows[1]["error"]["code"], "ipc_error");
        }
        f.check_route(&[true, true], &["query.quote", "query.balance"]);
        assert_eq!(f.events.lock().unwrap().info, 2);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn fresh_read_failure_does_not_consume_a_stale_retry() {
    let f = Fixture::new(paper_info(42), Fault::RejectRead, false).await;
    f.login().await;
    let row = f.one(&["--no-autostart", "query", "balance"], 1).await;
    assert_eq!(row["error"]["code"], "ipc_error");
    f.check_route(&[false], &["query.balance"]);
}

#[tokio::test(flavor = "current_thread")]
async fn mismatched_daemon_is_inspectable_but_never_receives_business_frames() {
    for (field, value) in [
        ("daemon_kind", json!("velot")),
        ("ipc_schema_version", json!(999)),
        ("daemon_version", json!("")),
        ("environment", json!("testnet")),
    ] {
        let mut info = serde_json::to_value(paper_info(42)).unwrap();
        info[field] = value.clone();
        let f = Fixture::new(serde_json::from_value(info).unwrap(), Fault::None, false).await;
        f.login().await;
        let row = f
            .one(
                &[
                    "--target",
                    "cloud",
                    "--environment",
                    "paper",
                    "query",
                    "balance",
                ],
                1,
            )
            .await;
        assert_error(&row, "daemon_version_mismatch", "daemon_unavailable");
        // A pre-write failure must never be reported as an unknown execution.
        let row = f.one(&["--no-autostart", "close", "--all"], 1).await;
        assert_error(&row, "daemon_version_mismatch", "daemon_unavailable");
        let status = f
            .one(
                &["--target", "cloud", "--environment", "paper", "status"],
                0,
            )
            .await;
        assert_eq!(status["data"]["running"], true);
        assert_eq!(status["data"][field], value);
        f.check_route(&[true, false, false], &[]);
        assert_eq!(f.events.lock().unwrap().info, 3);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_env_token_fails_before_any_write_and_is_not_printed() {
    let f = Fixture::new(paper_info(42), Fault::Disconnect, false).await;
    f.login().await;
    let bad = token();
    let mut cmd = f.cli(&["--no-autostart", "cancel", "123", "-s", "BTC"]);
    cmd.env("VELO_CLOUD_TOKEN", &bad);
    let output = f.run(cmd, "").await;
    for bytes in [&output.stdout, &output.stderr] {
        assert!(!String::from_utf8_lossy(bytes).contains(&bad));
    }
    assert_error(&single(output, 1), "remote_auth_failed", "policy_denied");
    f.check_route(&[], &[]);
}

// Count TCP accepts before authentication. A rejected backtest handshake would
// otherwise be invisible to the gateway handler. Forward the original TLS bytes.
async fn counted_endpoint(f: &Fixture) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::{TcpListener, TcpStream};

    let target = f
        .server
        .endpoint()
        .strip_prefix("tls://")
        .unwrap()
        .parse::<std::net::SocketAddr>()
        .unwrap();
    assert!(target.ip().is_loopback());
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let endpoint = format!("tls://{}", listener.local_addr().unwrap());
    let count = Arc::new(AtomicUsize::new(0));
    let accepts = count.clone();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            accepts.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                if let Ok(mut server) = TcpStream::connect(target).await {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                }
            });
        }
    });
    (endpoint, count)
}

fn historical(f: &Fixture, endpoint: &str, args: &[&str]) -> Command {
    let mut cmd = f.cli(&["--target", "cloud"]);
    cmd.args(args)
        .env("VELO_CLOUD_TOKEN", &f.secret)
        .env("VELO_REMOTE_CA_CERT", f.root.path().join("ca.pem"))
        .env("VELO_CLOUD_ENDPOINT", endpoint)
        .env(
            "VELO_VELOT_BIN",
            Path::new(env!("CARGO_BIN_EXE_velo"))
                .with_file_name(format!("velot{}", std::env::consts::EXE_SUFFIX)),
        );
    cmd
}

// A temporary substitute for both velot entry points. Only the mode is
// recorded, never the environment. Exit before processing a strategy.
fn probe(root: &Path) -> PathBuf {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = root.join("probe.sh");
        fs::write(
            &path,
            r#"#!/bin/sh
if [ "${VELO_CLOUD_TOKEN+x}${VELO_REMOTE_CA_CERT+x}${VELO_CLOUD_ENDPOINT+x}" = "" ]; then
    echo ok > "isolated-$1"
fi
exit 97
"#,
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    }
    #[cfg(windows)]
    {
        let path = root.join("probe.cmd");
        fs::write(
            &path,
            concat!(
                "@echo off\r\n",
                "if defined VELO_CLOUD_TOKEN exit /b 97\r\n",
                "if defined VELO_REMOTE_CA_CERT exit /b 97\r\n",
                "if defined VELO_CLOUD_ENDPOINT exit /b 97\r\n",
                "echo ok>isolated-%~1\r\n",
                "exit /b 97\r\n"
            ),
        )
        .unwrap();
        path
    }
}

#[tokio::test(flavor = "current_thread")]
async fn cloud_target_never_routes_source_or_backtest_lifecycle_off_machine() {
    let f = Fixture::new(paper_info(42), Fault::None, false).await;
    let (endpoint, accepts) = counted_endpoint(&f).await;
    f.login_at(&endpoint).await;
    let local = |args: &[&str]| historical(&f, &endpoint, args);
    let init = single(f.run(local(&["strat", "init", "demo"]), "").await, 0);
    assert_eq!(init["command"], "strat.init");
    fs::write(
        f.root.path().join("demo/tests/strategy.test.ts"),
        r#"
        import {test} from "@velo/strategy-sdk/testing";
        test("offline", () => { if (typeof process !== "undefined") throw Error("host"); });
    "#,
    )
    .unwrap();
    fs::write(
        f.root.path().join("demo/src/index.ts"),
        "export default {on_quote(ctx) {}};",
    )
    .unwrap();
    let test = ["strat", "test", "demo"];
    let bt = [
        "strat",
        "bt",
        "run",
        "--strategy",
        "demo",
        "--funding",
        "disabled",
        "--parquet",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../crates/velo-backtest/tests/fixtures/opt_l2.parquet"
        ),
        "--from",
        "1704083260000",
        "--to",
        "1704083278000",
    ];
    let binary = probe(f.root.path());
    for (args, marker) in [
        (test.as_slice(), f.root.path().join("isolated-test")),
        (bt.as_slice(), f.data().join("isolated-serve")),
    ] {
        let mut cmd = local(args);
        cmd.env("VELO_VELOT_BIN", &binary);
        assert!(!f.run(cmd, "").await.status.success());
        assert!(
            marker.is_file(),
            "velot did not run with a clean environment: {marker:?}"
        );
    }
    let tests = single(f.run(local(&test), "").await, 0);
    assert_eq!(tests["command"], "strat.test");
    assert!(tests["data"]["total"].as_u64().unwrap() > 0);

    // Always stop our private service before checking the backtest report.
    let report = f.run(local(&bt), "").await;
    let status = f
        .run(local(&["status", "--environment", "backtest"]), "")
        .await;
    let stopped = f
        .run(local(&["stop", "--environment", "backtest"]), "")
        .await;
    let stop = single(stopped, 0);
    assert_eq!(stop["data"]["was_running"], true);
    assert_eq!(stop["data"]["stopped"], true);
    let status = single(status, 0);
    assert_eq!(status["data"]["daemon_kind"], "velot");
    assert_eq!(status["data"]["environment"], "backtest");
    assert_eq!(status["data"]["running"], true);
    let report = single(report, 0);
    assert_eq!(report["command"], "strat.bt.run");
    assert!(report["data"]["summary"]["frames"].as_u64().unwrap() > 0);
    f.check_route(&[], &[]);
    assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 0);
    // Positive control: the very same endpoint and credentials are usable.
    let paper = f.one(&["status", "--environment", "paper"], 0).await;
    assert_eq!(paper["data"]["pid"], 42);
    assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn data_ls_uses_explicit_loopback_source_even_with_cloud_selected() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let f = Fixture::new(paper_info(42), Fault::None, false).await;
    let (endpoint, count) = counted_endpoint(&f).await;
    f.login_at(&endpoint).await;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let source = format!("http://{}/v1", listener.local_addr().unwrap());
    // A data operation must not depend on the remote credential store being readable.
    fs::write(f.data().join("config/credentials.json"), b"{").unwrap();
    let http = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("GET /v1/manifest.json "));
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        let body = json!({"version":1, "instruments":[{
            "instrument_id":"BTC-USD-PERP.HYPERLIQUID", "sz_decimals":5,
            "from":1704083260000_u64, "to":1704083260201_u64,
            "days":[{"day":"2024-01-01","sealed":true,"sha256":"a".repeat(64)}]
        }]})
        .to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(reply.as_bytes()).await.unwrap();
    });
    let row = f
        .one(
            &[
                "--target",
                "cloud",
                "--profile",
                CLOUD,
                "data",
                "ls",
                "--source",
                &source,
            ],
            0,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), http)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row["command"], "data.ls");
    assert_eq!(
        row["data"]["instruments"][0]["instrument_id"],
        "BTC-USD-PERP.HYPERLIQUID"
    );
    f.check_route(&[], &[]);
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn headless_credentials_respect_precedence_and_reject_argv_secrets() {
    let f = Fixture::new(paper_info(42), Fault::None, false).await;
    let mut command = f.cli(&["auth", "login", "--profile", CLOUD, "--no-activate"]);
    command
        .env("VELO_CLOUD_TOKEN", &f.secret)
        .env("VELO_CLOUD_ENDPOINT", f.server.endpoint());
    let login = single(f.run(command, "").await, 0);
    assert_eq!(login["data"]["active_profile"], "local-dev");
    assert_eq!(login["data"]["credential_source"], "credentials_file");
    assert_eq!(login["data"]["endpoint"], f.server.endpoint());
    let mut status = f.cli(&["--profile", CLOUD, "auth", "status"]);
    status.env("VELO_CLOUD_TOKEN", &f.secret);
    assert_eq!(
        single(f.run(status, "").await, 0)["data"]["credential_source"],
        "env"
    );
    let mut logout = f.cli(&["auth", "logout", "--all"]);
    logout.env("VELO_CLOUD_TOKEN", &f.secret);
    let response = single(f.run(logout, "").await, 0);
    assert_eq!(response["data"]["removed"], true);
    assert!(
        response["warnings"][0]
            .as_str()
            .unwrap()
            .contains("VELO_CLOUD_TOKEN")
    );
    let mut stdin = f.cli(&[
        "auth",
        "login",
        "--profile",
        CLOUD,
        "--token-stdin",
        "--ca-cert",
    ]);
    stdin
        .arg(f.root.path().join("ca.pem"))
        .env("VELO_CLOUD_TOKEN", token());
    single(f.run(stdin, &format!(" {} \n", f.secret)).await, 0);
    assert_eq!(f.one(&["status"], 0).await["data"]["pid"], 42);
    f.one(&["auth", "login", "--token", &f.secret], 2).await;
    f.one(&["auth", "login", &format!("--token={}", f.secret)], 2)
        .await;
    f.one(&["auth", "login", "--device", "--token-stdin"], 2)
        .await;
    f.check_route(&[false], &[]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_changed_endpoint_cannot_receive_a_saved_credential() {
    let f = Fixture::new(paper_info(42), Fault::None, false).await;
    f.login().await;
    let path = f.data().join("config/profiles.json");
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["profiles"][CLOUD]["endpoint"] = json!("tls://localhost:443");
    fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    assert_error(
        &f.one(&["status"], 1).await,
        "remote_auth_failed",
        "policy_denied",
    );
    assert_error(
        &f.one(&["--profile", "unknown", "status"], 1).await,
        "remote_profile_not_configured",
        "invalid_input",
    );
    f.check_route(&[], &[]);
}
