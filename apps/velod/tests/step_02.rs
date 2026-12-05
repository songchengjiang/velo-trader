use std::{
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Output, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver},
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, time::timeout};
use velo_command::{
    dsl::COMMAND_HELP,
    ipc::{self, Endpoint, FRAME_VERSION, FrameError, MAX_FRAME_BYTES, read_frame, write_frame},
    protocol::{Environment, Request},
};

const WAIT: Duration = Duration::from_secs(15);
const LIMIT: &str = "limit buy 500$ at 50000";
const INCOMPLETE: &str = "limit buy 500$ at 50000 if $spread_bps <";
static NEXT_NAMESPACE: AtomicUsize = AtomicUsize::new(0);

#[test]
fn cli_help_lists_commands_and_supports_offline_lookup() {
    let namespace = format!("step02-help-{}", std::process::id());
    let output = cli_command(&namespace).arg("help").output().unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let help = String::from_utf8(output.stdout).unwrap();
    for command in COMMAND_HELP {
        assert!(
            help.contains(command.syntax),
            "{} missing from help",
            command.name
        );
    }
    assert!(help.contains("help [command]"));
    assert!(help.contains("exit or quit"));

    let mut cli = RunningCli(
        cli_command(&namespace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    cli.send("help chase");
    cli.send("exit");
    assert!(wait_for_exit(&mut cli.0, "velo").success());
    let mut help = String::new();
    cli.0
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut help)
        .unwrap();
    let chase = COMMAND_HELP
        .iter()
        .find(|item| item.name == "chase")
        .unwrap();
    assert!(help.contains(chase.syntax));
    for example in chase.examples {
        assert!(help.contains(example));
    }
}

#[test]
fn cli_sends_commands_and_velod_prints_results_and_errors() {
    let service = RunningService::start();

    let output = service.cli(&["limit", "buy", "500$", "at", "50000"]);
    assert_cli_success(&output, LIMIT);
    assert_limit(&service.event("command_result"), "BUY");

    let output = service.cli(&[INCOMPLETE]);
    assert!(!output.status.success());
    assert!(
        output.stdout.is_empty(),
        "failed command printed a success log"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("incomplete_input"), "{stderr}");
    let error = service.event("command_error");
    assert_eq!(error["error"]["code"], "incomplete_input");
    assert_eq!(error["error"]["offset"], INCOMPLETE.len());

    assert_cli_success(&service.cli(&[LIMIT]), LIMIT);
    assert_limit(&service.event("command_result"), "BUY");
    service.stop();
}

#[test]
fn cli_simulates_every_dsl_action() {
    let service = RunningService::start();
    let cases = [
        (
            "limit buy 500$ at $click",
            "limit",
            "/dependencies",
            json!(["$click"]),
        ),
        (
            "cancel 12345678-9abc-42ef-8012-abcdef012345",
            "cancel",
            "/action/order_id",
            json!("12345678-9abc-42ef-8012-abcdef012345"),
        ),
        ("query orders", "query", "/action/target", json!("orders")),
        (
            "market buy risk 50$ stop $click",
            "market",
            "/action/risk",
            json!(true),
        ),
        (
            "stop sell at $entry - 1.5 * $atr(14)",
            "stop",
            "/dependencies",
            json!(["$atr(14)", "$entry"]),
        ),
        (
            "chase buy risk @risk_usd stop $click to @chase_bps --edge",
            "chase",
            "/required_capabilities",
            json!(["trade", "algorithms", "edge"]),
        ),
        (
            "scale buy 10000$ into 10 from -100 to -1.2% cubic 0.25",
            "scale",
            "/action/cubic/value/decimal",
            json!("0.25"),
        ),
        (
            "swarm sell 100% into 40 irregular reduce",
            "swarm",
            "/reduce_only",
            json!(true),
        ),
        (
            "twap buy 500$ into 4 over 60",
            "twap",
            "/action/duration/value/decimal",
            json!("60"),
        ),
        (
            "strat set hl_grid @skew=0.35 @max_inv=20000$",
            "strategy",
            "/action/command/operation",
            json!("set"),
        ),
        (
            "handover BTC-USDC to trailing_atr_exit",
            "handover",
            "/action/strategy",
            json!("trailing_atr_exit"),
        ),
        ("nuke --all", "nuke", "/action/all", json!(true)),
    ];

    for (expression, kind, property, expected) in cases {
        assert_cli_success(&service.cli(&[expression]), expression);
        let reply = service.event("command_result");
        assert_eq!(reply["simulated"], true, "{expression}: {reply}");
        let result = &reply["result"];
        assert!(result.get("limit").is_none(), "{expression}: {reply}");
        let command = &result["command"];
        assert_eq!(command["action"]["kind"], kind, "{expression}: {reply}");
        assert_eq!(command.pointer(property), Some(&expected), "{expression}");
    }
    service.stop();
}

#[test]
fn cli_session_accepts_more_commands_after_an_error() {
    let service = RunningService::start();
    let sell_limit = "limit sell 500$ at 50000";
    let mut cli = RunningCli(
        service
            .cli_command()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = lines(cli.0.stdout.take().unwrap());

    cli.send(LIMIT);
    assert_limit(&service.event("command_result"), "BUY");
    assert_eq!(stdout.recv_timeout(WAIT).unwrap(), cli_success_log(LIMIT));
    assert!(cli.0.try_wait().unwrap().is_none());

    cli.send(INCOMPLETE);
    assert_eq!(
        service.event("command_error")["error"]["code"],
        "incomplete_input"
    );
    assert!(cli.0.try_wait().unwrap().is_none());

    cli.send(sell_limit);
    assert_limit(&service.event("command_result"), "SELL");
    assert_eq!(
        stdout.recv_timeout(WAIT).unwrap(),
        cli_success_log(sell_limit)
    );
    cli.send("exit");
    assert_eq!(wait_for_exit(&mut cli.0, "velo").code(), Some(1));

    assert_eq!(
        stdout.recv_timeout(WAIT),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
    let mut stderr = String::new();
    cli.0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(stderr.contains("incomplete_input"), "{stderr}");
    service.stop();
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_frames_do_not_interrupt_following_commands() {
    let service = RunningService::start();
    let endpoint = Endpoint::with_namespace(Environment::Paper, &service.namespace).unwrap();

    timeout(WAIT, async {
        drop(ipc::connect(&endpoint).await.unwrap());

        let mut truncated = ipc::connect(&endpoint).await.unwrap();
        truncated.write_all(&[3, 0]).await.unwrap();
        drop(truncated);

        for (length, major) in [
            (MAX_FRAME_BYTES as u32 + 1, FRAME_VERSION.0),
            (1, FRAME_VERSION.0 + 1),
        ] {
            let mut invalid = ipc::connect(&endpoint).await.unwrap();
            let mut header = [0; ipc::FRAME_HEADER_BYTES];
            header[..4].copy_from_slice(&length.to_le_bytes());
            header[4..6].copy_from_slice(&major.to_le_bytes());
            header[6..].copy_from_slice(&FRAME_VERSION.1.to_le_bytes());
            invalid.write_all(&header).await.unwrap();
            assert_frame_rejected(read_frame(&mut invalid).await);
        }

        let mut wrong_schema = ipc::connect(&endpoint).await.unwrap();
        write_frame(&mut wrong_schema, &json!({"expression": 42}))
            .await
            .unwrap();
        assert_frame_rejected(read_frame(&mut wrong_schema).await);

        let mut healthy = ipc::connect(&endpoint).await.unwrap();
        write_frame(
            &mut healthy,
            &Request {
                expression: LIMIT.into(),
            },
        )
        .await
        .unwrap();
        let reply: Value = read_frame(&mut healthy).await.unwrap().unwrap();
        assert_limit(&reply, "BUY");
    })
    .await
    .expect("IPC traffic did not finish");

    assert_limit(&service.event("command_result"), "BUY");
    service.stop();
}

fn assert_frame_rejected(reply: Result<Option<Value>, FrameError>) {
    match reply {
        Ok(Some(reply)) => assert_eq!(reply["event"], "command_error", "{reply}"),
        Ok(None) | Err(FrameError::Io(_)) => {}
        Err(error) => panic!("service returned an invalid frame: {error}"),
    }
}

fn assert_limit(reply: &Value, side: &str) {
    assert_eq!(reply["event"], "command_result", "{reply}");
    assert_eq!(reply["simulated"], true, "{reply}");
    let result = &reply["result"];
    let action = &result["command"]["action"];
    assert_eq!(action["kind"], "limit");
    assert_eq!(action["side"], side);
    assert_eq!(action["amount"]["unit"], "quote_amount");
    assert_eq!(action["amount"]["value"]["decimal"], "500");
    assert_eq!(action["price"]["value"]["decimal"], "50000");
    let limit = &result["limit"];
    assert_eq!(limit["instrument"], "BTC-USD-PERP.HYPERLIQUID");
    assert_eq!(limit["quantity"], "0.010");
    assert_eq!(limit["limit_price"], "50000");
    assert_eq!(limit["notional"], "500.00000000 USDC");
}

fn assert_cli_success(output: &Output, expression: &str) {
    assert!(
        output.status.success(),
        "CLI exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .collect::<Vec<_>>(),
        [cli_success_log(expression).as_str()]
    );
}

fn cli_success_log(expression: &str) -> String {
    format!("velo: ok (simulated) | {expression}")
}

struct RunningService {
    child: Child,
    namespace: String,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
}

impl RunningService {
    fn start() -> Self {
        let namespace = format!(
            "step02-{}-{}",
            std::process::id(),
            NEXT_NAMESPACE.fetch_add(1, Ordering::Relaxed)
        );
        let mut child = Command::new(env!("CARGO_BIN_EXE_velod"))
            .env("VELO_IPC_NAMESPACE", &namespace)
            .arg("--shutdown-on-stdin-eof")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = lines(child.stdout.take().unwrap());
        let stderr = lines(child.stderr.take().unwrap());
        let service = Self {
            child,
            namespace,
            stdout,
            stderr,
        };
        assert_eq!(service.event("process_ready")["kernel_initialized"], true);
        service
    }

    fn cli(&self, arguments: &[&str]) -> Output {
        self.cli_command().args(arguments).output().unwrap()
    }

    fn cli_command(&self) -> Command {
        cli_command(&self.namespace)
    }

    fn event(&self, expected: &str) -> Value {
        let deadline = Instant::now() + WAIT;
        let mut observed = Vec::new();
        loop {
            let line = self
                .stdout
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    panic!(
                        "expected {expected}: {error}; stdout: {observed:?}; stderr: {:?}",
                        self.stderr.try_iter().collect::<Vec<_>>()
                    )
                });
            if let Ok(reply) = serde_json::from_str::<Value>(&line)
                && reply["event"] == expected
            {
                return reply;
            }
            observed.push(line);
        }
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        self.event("process_stopped");
        let status = wait_for_exit(&mut self.child, "velod");
        assert!(status.success(), "velod exited with {status}");
    }
}

fn cli_command(namespace: &str) -> Command {
    let name = format!("velo{}", std::env::consts::EXE_SUFFIX);
    let executable = std::env::var_os("VELO_TEST_CLI")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_BIN_EXE_velod")).with_file_name(name));
    assert!(
        executable.is_file(),
        "build velo-cli before the stage 02 tests"
    );
    let mut command = Command::new(executable);
    command.env("VELO_IPC_NAMESPACE", namespace);
    command
}

struct RunningCli(Child);

impl RunningCli {
    fn send(&mut self, expression: &str) {
        let stdin = self.0.stdin.as_mut().unwrap();
        writeln!(stdin, "{expression}").unwrap();
        stdin.flush().unwrap();
    }
}

impl Drop for RunningCli {
    fn drop(&mut self) {
        finish_child(&mut self.0);
    }
}

impl Drop for RunningService {
    fn drop(&mut self) {
        finish_child(&mut self.child);
    }
}

fn wait_for_exit(child: &mut Child, name: &str) -> ExitStatus {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(Instant::now() < deadline, "{name} did not exit");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn finish_child(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = child.kill();
        let _ = child.wait();
    }
}

fn lines(stream: impl Read + Send + 'static) -> Receiver<String> {
    let (send, receive) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stream).lines().map_while(Result::ok) {
            if send.send(line).is_err() {
                break;
            }
        }
    });
    receive
}
