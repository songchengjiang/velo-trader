//! The probe runs under the actual serve/test launch configuration. Do not
//! inspect or print the parent's environment, even on assertion failure.
use std::{env, fs, path::Path, process::Command};

const PRIVATE: &[&str] = &[
    "PATH",
    "HYPERLIQUID_PK",
    "HYPERLIQUID_TESTNET_PK",
    "HYPERLIQUID_ACCOUNT_ADDRESS",
    "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS",
    "VELO_DATA_TOKEN",
    "VELO_CLOUD_TOKEN",
    "VELO_REMOTE_CA_CERT",
    "VELO_CLOUD_ENDPOINT",
    "VELO_BUILDER_TEST",
    "AWS_SECRET_ACCESS_KEY",
    "GITHUB_TOKEN",
    "VELO_STEP_DECISION_TRACE",
];
const MARKER: &str = "velot-isolation-sentinel";

fn main() {
    let kind = env::args().nth(1);
    if let Some(kind @ ("serve" | "test")) = kind.as_deref() {
        for key in PRIVATE {
            assert!(env::var_os(key).is_none(), "inherited {key}");
        }
        assert!(env::vars_os().all(|(_, v)| v != MARKER));
        if kind == "serve" {
            assert_eq!(
                env::current_dir().unwrap().canonicalize().unwrap(),
                Path::new(&env::var_os("VELO_DATA_DIR").unwrap())
                    .canonicalize()
                    .unwrap()
            );
            assert!(!Path::new(".env").exists());
        }
        fs::write(format!("checked-{kind}"), b"ok").unwrap();
        // Deliberately exit before the handshake. The next launch exercises
        // the real binary, with the same parent and sandbox checks.
        std::process::exit(97);
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let data = root.join("data");
    let project = root.join("demo");
    let ipc = format!("isolate-{}", std::process::id());
    let cli = |args: &[&str], probe: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_velo"));
        cmd.current_dir(root)
            .args(args)
            .env("VELO_DATA_DIR", &data)
            .env("VELO_IPC_NAMESPACE", &ipc)
            .env_remove("VELO_DAEMON_BIN")
            .env_remove("VELO_VELOT_BIN");
        for key in PRIVATE {
            cmd.env(key, MARKER);
        }
        if probe {
            cmd.env("VELO_VELOT_BIN", env::current_exe().unwrap());
        }
        cmd.output().unwrap()
    };
    fs::write(root.join(".env"), "").unwrap();
    assert!(cli(&["strat", "init", "demo"], false).status.success());
    fs::write(project.join("tests/strategy.test.ts"),r#"
        import {test} from "@velo/strategy-sdk/testing";
        test("isolated",()=>{if(typeof process!=="undefined" || typeof Deno!=="undefined")throw Error("host environment");});
    "#).unwrap();
    let test = ["strat", "test", "demo", "--json"];
    assert!(!cli(&test, true).status.success());
    assert!(root.join("checked-test").exists());
    let output = cli(&test, false);
    assert!(output.status.success(), "{output:?}");

    fs::write(project.join("src/index.ts"),r#"
        export default {on_quote(ctx) {
            if(typeof process!=="undefined" || typeof Deno!=="undefined")throw Error("host environment");
        }};
    "#).unwrap();
    let bt = [
        "strat",
        "bt",
        "run",
        "--json",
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
    assert!(!cli(&bt, true).status.success());
    assert!(data.join("checked-serve").exists());
    let output = cli(&bt, false);
    let status = cli(&["status", "--environment", "backtest"], false);
    #[cfg(target_os = "linux")]
    let environ = {
        let info = cli(&["status", "--environment", "backtest", "--json"], false);
        let value: serde_json::Value = serde_json::from_slice(&info.stdout).unwrap();
        fs::read(format!("/proc/{}/environ", value["data"]["pid"]))
    };
    let stopped = cli(&["stop", "--environment", "backtest"], false);
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&status.stdout)
            .contains("velot: running | env=backtest | mode=offline")
    );
    assert!(String::from_utf8_lossy(&status.stdout).contains("active_jobs:"));
    assert!(String::from_utf8_lossy(&stopped.stdout).contains("stopped velot (backtest)"));
    #[cfg(target_os = "linux")]
    assert!(!String::from_utf8_lossy(&environ.unwrap()).contains(MARKER));
    assert!(!root.join(MARKER).exists());
    assert!(!data.join(MARKER).exists());
}
