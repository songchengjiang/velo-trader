use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use nautilus_model::identifiers::{InstrumentId, Symbol};
use nautilus_model::instruments::{CryptoPerpetual, Instrument};
use nautilus_model::types::{Currency, Money, Price, Quantity};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::{Builder, TempDir};

const WAIT_TIMEOUT: Duration = Duration::from_secs(20);
const ORDER_INPUT: &str = "VELO_STEP_01_ORDER_INPUT";
const ORDER_OUTPUT: &str = "VELO_STEP_01_ORDER_OUTPUT";
const EXACT_AMOUNT: &str = "0.9007199254740993 USDC";

#[test]
fn process_ready_endpoint_contention_graceful_stop_and_restart() {
    let namespace = format!("step01-{}", std::process::id());
    let mut paper = RunningService::start(&namespace, None);
    paper.assert_ready("paper");

    assert_rejected(
        velod(&namespace).args(["--environment", "paper"]),
        "ipc_setup_failed",
    );
    assert!(paper.child.try_wait().unwrap().is_none());

    let mut testnet = RunningService::start(&namespace, Some("testnet"));
    testnet.assert_ready("testnet");
    testnet.stop();
    paper.stop();

    let mut restarted = RunningService::start(&namespace, Some("paper"));
    restarted.assert_ready("paper");
    restarted.stop();
}

#[test]
fn invalid_configuration_never_becomes_ready() {
    assert_rejected(
        velod("step01-invalid").args(["--environment", "unknown"]),
        "unknown",
    );
    assert_rejected(
        velod("step01-invalid").arg("--environment"),
        "--environment",
    );
    let program = env!("CARGO_BIN_EXE_velod");
    assert_rejected(
        Command::new(program).args(["--environment", "paper", "--execute"]),
        "invalid_execution_environment",
    );
    let clean_directory = temp_directory();
    assert_rejected(
        Command::new(program)
            .current_dir(clean_directory.path())
            .env(
                "VELO_IPC_NAMESPACE",
                format!("step01-credentials-{}", std::process::id()),
            )
            .env_remove("HYPERLIQUID_TESTNET_PK")
            .args(["--environment", "testnet", "--execute"]),
        "Set HYPERLIQUID_TESTNET_PK",
    );
}

#[test]
fn testnet_execution_loads_local_credentials_and_prefers_environment_values() {
    let directory = temp_directory();
    let invalid_key = "invalid-testnet-key-sentinel";
    std::fs::write(
        directory.path().join(".env"),
        format!(
            "\u{feff}HYPERLIQUID_TESTNET_PK={invalid_key}\r\nHYPERLIQUID_ACCOUNT_ADDRESS=0x0000000000000000000000000000000000000000\r\n"
        ),
    )
    .unwrap();
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_velod"));
        command
            .current_dir(directory.path())
            .env(
                "VELO_IPC_NAMESPACE",
                format!("step01-dotenv-{}", std::process::id()),
            )
            .env_remove("HYPERLIQUID_TESTNET_PK")
            .env_remove("HYPERLIQUID_ACCOUNT_ADDRESS")
            .args(["--environment", "testnet", "--execute"]);
        command
    };
    let output = command().output().unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!output.status.success());
    assert!(
        stderr.contains("Invalid HYPERLIQUID_TESTNET_PK"),
        "{stderr}"
    );
    assert!(!stderr.contains(invalid_key));
    assert!(output.stdout.is_empty());

    assert_rejected(
        command().env("HYPERLIQUID_TESTNET_PK", ""),
        "Set HYPERLIQUID_TESTNET_PK",
    );
}

#[test]
fn mainnet_execution_never_loads_testnet_credentials() {
    let directory = temp_directory();
    std::fs::write(
        directory.path().join(".env"),
        "HYPERLIQUID_TESTNET_PK=testnet-sentinel\nHYPERLIQUID_ACCOUNT_ADDRESS=0x0000000000000000000000000000000000000000\n",
    ).unwrap();
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_velod"));
        command
            .current_dir(directory.path())
            .env(
                "VELO_IPC_NAMESPACE",
                format!("step01-mainnet-credentials-{}", std::process::id()),
            )
            .env_remove("HYPERLIQUID_PK")
            .env_remove("HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS")
            .args(["--environment", "mainnet", "--execute"]);
        command
    };
    assert_rejected(&mut command(), "Set HYPERLIQUID_PK in .env.mainnet");

    std::fs::write(
        directory.path().join(".env.mainnet"),
        "HYPERLIQUID_PK=mainnet-test-sentinel\nHYPERLIQUID_MAINNET_ACCOUNT_ADDRESS=0x0000000000000000000000000000000000000000\n",
    ).unwrap();
    let output = command().output().unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!output.status.success());
    assert!(
        stderr.contains("mainnet_execution_init_failed")
            && stderr.contains("Invalid HYPERLIQUID_PK"),
        "{stderr}"
    );
    assert!(!stderr.contains("mainnet-test-sentinel"));
    assert!(output.stdout.is_empty());
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct OrderFixture {
    instrument_id: InstrumentId,
    quantity: Quantity,
    limit_price: Price,
    notional: Money,
    fee: Money,
    exact_amount: Money,
}

#[test]
fn normalized_order_round_trips_across_processes() {
    if let Some(input) = std::env::var_os(ORDER_INPUT) {
        let output = std::env::var_os(ORDER_OUTPUT).unwrap();
        transcode_order(input.into(), output.into());
        return;
    }

    let root = temp_directory();
    let input = root.path().join("orders input.json");
    let output = root.path().join("orders output.json");

    let instrument = fixture_instrument();
    let quantity = instrument
        .try_normalize_qty("0.010".parse().unwrap())
        .unwrap();
    let limit_price = instrument
        .try_normalize_price("50000".parse().unwrap())
        .unwrap();
    let notional = instrument
        .try_calculate_notional_value(quantity, limit_price, None)
        .unwrap();
    assert_eq!(notional, Money::from_str_exact("500 USDC").unwrap());

    let fee = Money::from_str_exact("-0.02 USDC").unwrap();
    let exact_amount = Money::from_str_exact(EXACT_AMOUNT).unwrap();
    assert_eq!(exact_amount.raw(), 9_007_199_254_740_993);
    let order = OrderFixture {
        instrument_id: instrument.id(),
        quantity,
        limit_price,
        notional,
        fee,
        exact_amount,
    };
    let wire = serde_json::to_value(&order).unwrap();
    assert_eq!(wire["quantity"], json!("0.010"));
    assert_eq!(wire["limit_price"], json!("50000"));
    assert_eq!(wire["notional"], json!("500.00000000 USDC"));
    assert_eq!(wire["fee"], json!("-0.02000000 USDC"));
    assert_eq!(wire["exact_amount"], json!(EXACT_AMOUNT));
    serde_json::to_writer(File::create(&input).unwrap(), &wire).unwrap();

    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "normalized_order_round_trips_across_processes"])
        .env(ORDER_INPUT, input)
        .env(ORDER_OUTPUT, &output)
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "order codec exited with {}\n{}\n{}",
        child.status,
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    let returned_wire: Value = serde_json::from_reader(File::open(output).unwrap()).unwrap();
    assert_eq!(returned_wire, wire);
    let reloaded: OrderFixture = serde_json::from_value(returned_wire).unwrap();
    assert_eq!(reloaded, order);
}

#[test]
fn order_inputs_follow_nautilus_validation() {
    assert!(serde_json::from_value::<Price>(json!("50000 ETH")).is_err());
    assert!(serde_json::from_value::<Quantity>(json!("-0.010")).is_err());
    assert!(serde_json::from_value::<Money>(json!("9007199254740993 USDC")).is_err());

    let instrument = fixture_instrument();
    assert!(
        instrument
            .try_normalize_price("50001".parse().unwrap())
            .is_err()
    );
    assert!(
        instrument
            .try_normalize_qty("0.0101".parse().unwrap())
            .is_err()
    );
}

fn fixture_instrument() -> CryptoPerpetual {
    CryptoPerpetual::builder()
        .instrument_id(InstrumentId::from("BTCUSDC-PERP.OFFLINE"))
        .raw_symbol(Symbol::from("BTCUSDC"))
        .base_currency(Currency::BTC())
        .quote_currency(Currency::USDC())
        .settlement_currency(Currency::USDC())
        .is_inverse(false)
        .price_precision(0)
        .size_precision(3)
        .price_increment(Price::from("5"))
        .size_increment(Quantity::from("0.001"))
        .ts_event(0.into())
        .ts_init(0.into())
        .build()
        .unwrap()
}

fn transcode_order(input: PathBuf, output: PathBuf) {
    let mut order: OrderFixture = serde_json::from_reader(File::open(input).unwrap()).unwrap();
    let instrument = fixture_instrument();
    assert_eq!(instrument.id(), order.instrument_id);
    order.quantity = instrument.try_normalize_qty(order.quantity).unwrap();
    order.limit_price = instrument.try_normalize_price(order.limit_price).unwrap();
    let computed_notional = instrument
        .try_calculate_notional_value(order.quantity, order.limit_price, None)
        .unwrap();
    assert_eq!(computed_notional, order.notional);
    order.notional = computed_notional;
    serde_json::to_writer(File::create(output).unwrap(), &order).unwrap();
}

fn temp_directory() -> TempDir {
    Builder::new().prefix("Velo step 01 ").tempdir().unwrap()
}

fn velod(namespace: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_velod"));
    command
        .env("VELO_IPC_NAMESPACE", namespace)
        .arg("--offline")
        .arg("--shutdown-on-stdin-eof");
    command
}

fn assert_rejected(command: &mut Command, diagnostic: &str) {
    let output = command.stdin(Stdio::null()).output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "unexpected success: {stdout}");
    assert!(!stdout.contains("process_ready"), "{stdout}");
    assert!(stderr.contains(diagnostic), "{stderr}");
}

struct RunningService {
    child: Child,
    stdout: Receiver<io::Result<String>>,
    stderr: File,
}

impl RunningService {
    fn start(namespace: &str, environment: Option<&str>) -> Self {
        let mut command = velod(namespace);
        if let Some(environment) = environment {
            command.arg("--environment").arg(environment);
        }

        let stderr = tempfile::tempfile().unwrap();
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr.try_clone().unwrap())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (send, receive) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if send.send(line).is_err() {
                    break;
                }
            }
        });

        Self {
            child,
            stdout: receive,
            stderr,
        }
    }

    fn assert_ready(&mut self, environment: &str) {
        let ready = self.expect_event("process_ready");
        assert_eq!(ready["environment"], environment);
        assert_eq!(ready["engine_version"], "0.69.0");
        assert_eq!(ready["service_version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(ready["high_precision"], true);
        assert_eq!(ready["kernel_initialized"], true);
        assert!(!ready["engine_build_id"].as_str().unwrap().is_empty());
        assert!(ready.get("data_dir").is_none());
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        self.expect_event("process_stopped");
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "{status}: {}", self.diagnostics());
                return;
            }
            assert!(Instant::now() < deadline, "stop timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn expect_event(&mut self, expected: &str) -> Value {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        let mut transcript = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.stdout.recv_timeout(remaining) {
                Ok(Ok(line)) => {
                    if let Ok(message) = serde_json::from_str::<Value>(&line)
                        && message["event"] == expected
                    {
                        return message;
                    }
                    transcript.push(line);
                }
                result => panic!(
                    "expected {expected}, received {result:?}\nstdout: {transcript:?}\nstderr: {}",
                    self.diagnostics()
                ),
            }
        }
    }

    fn diagnostics(&mut self) -> String {
        let mut diagnostics = String::new();
        self.stderr
            .seek(SeekFrom::Start(0))
            .and_then(|_| self.stderr.read_to_string(&mut diagnostics))
            .unwrap();
        diagnostics
    }
}

impl Drop for RunningService {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
