use std::{
    fs,
    path::Path,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

use nautilus_core::{UnixNanos, datetime::unix_nanos_to_iso8601};
use velo_command::ipc::{Endpoint, LocalListener, namespace_hash};
use velod::Environment;

fn live(root: &Path, namespace: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_velod"));
    cmd.args(["--environment", "testnet", "--live"])
        .current_dir(root)
        .env("VELO_DATA_DIR", root)
        .env("VELO_IPC_NAMESPACE", namespace)
        .env("VELO_TESTNET_HTTP_URL", "http://127.0.0.1:1")
        .env("VELO_TESTNET_WS_URL", "ws://127.0.0.1:1")
        .env_remove("HYPERLIQUID_TESTNET_PK")
        .env_remove("HYPERLIQUID_ACCOUNT_ADDRESS")
        .env_remove("HYPERLIQUID_TESTNET_VAULT");
    cmd
}

#[test]
fn occupied_ipc_rejects_live_before_creating_or_repairing_an_audit_file() {
    let root = tempfile::tempdir().unwrap();
    let namespace = format!("occupied-{}", std::process::id());
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &namespace).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _entered = rt.enter();
    let _listener = LocalListener::bind(&endpoint).unwrap();
    let mut cmd = live(root.path(), &namespace);
    cmd.env("HYPERLIQUID_TESTNET_PK", random_key()).env(
        "HYPERLIQUID_ACCOUNT_ADDRESS",
        format!("0x{}", "22".repeat(20)),
    );
    let mut reject = || {
        let output = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("velod [ipc_setup_failed]"), "{stderr}");
    };
    let logs = root.path().join("logs");
    reject();
    assert!(!logs.exists());

    fs::create_dir(&logs).unwrap();
    let ns = namespace_hash(&namespace).unwrap();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let stamp = unix_nanos_to_iso8601(UnixNanos::from(now.as_nanos() as u64));
    let date = stamp[..10].replace('-', "");
    let path = logs.join(format!("audit-testnet.{ns}-{date}.jsonl"));
    // The first append would also repair this unfinished record with a newline.
    fs::write(&path, "partial").unwrap();
    reject();
    assert_eq!(fs::read(path).unwrap(), b"partial");
    assert_eq!(fs::read_dir(logs).unwrap().count(), 1);
}

#[test]
fn missing_live_credentials_fail_without_an_audit_file() {
    let root = tempfile::tempdir().unwrap();
    let namespace = format!("missing-{}", std::process::id());
    let output = live(root.path(), &namespace).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("velod [testnet_execution_init_failed]"),
        "{stderr}"
    );
    assert!(stderr.contains("Set HYPERLIQUID_TESTNET_PK"), "{stderr}");
    assert!(!root.path().join("logs").exists());
}

fn random_key() -> String {
    loop {
        let mut bytes = [0; 32];
        aws_lc_rs::rand::fill(&mut bytes).unwrap();
        let key = hex::encode(bytes);
        if velo_venues::credentials::derive_evm_signer_address(&key).is_ok() {
            return key;
        }
    }
}

#[test]
fn stdin_is_exclusive_bounded_and_rejects_master_before_audit() {
    use std::{io::Write, process::Stdio};
    let root = tempfile::tempdir().unwrap();
    let namespace = format!("stdin-{}", std::process::id());
    let key = random_key();
    let account = velo_venues::credentials::derive_evm_signer_address(&key)
        .unwrap()
        .to_string();
    let payload = serde_json::json!({"account_address":account,"agent_secret":key}).to_string();
    let mut local = live(root.path(), &namespace);
    let output = local
        .env("HYPERLIQUID_ACCOUNT_ADDRESS", &account)
        .env("HYPERLIQUID_TESTNET_PK", &key)
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains("master_wallet_forbidden"));
    for (body, reason) in [
        (payload, "master_wallet_forbidden"),
        (" ".repeat(16385), "credentials_invalid"),
        ("{}".into(), "credentials_invalid"),
    ] {
        let mut child = live(root.path(), &namespace)
            .arg("--credentials-stdin")
            .env("HYPERLIQUID_ACCOUNT_ADDRESS", &account)
            .env("HYPERLIQUID_TESTNET_PK", &key)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(body.as_bytes())
            .unwrap();
        let result = child.wait_with_output().unwrap();
        assert!(!result.status.success());
        let err = String::from_utf8_lossy(&result.stderr);
        assert!(!err.contains(&key));
        assert!(err.contains(reason), "{err}");
        assert!(!root.path().join("logs").exists());
        assert!(!root.path().join(".env").exists());
    }
    let result = live(root.path(), &namespace)
        .args(["--credentials-stdin", "--shutdown-on-stdin-eof"])
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(2));
}
