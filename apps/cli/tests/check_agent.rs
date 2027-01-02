// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    thread,
    time::Duration,
};
use velo_remote::agent_wallet::derive_evm_signer_address;

fn random_key() -> String {
    loop {
        let mut raw = [0; 32];
        aws_lc_rs::rand::fill(&mut raw).unwrap();
        let key = hex::encode(raw);
        if derive_evm_signer_address(&key).is_ok() {
            return key;
        }
    }
}
fn check(key: &str, account: &str, url: Option<&str>) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_velo"));
    cmd.env("VELO_CI_LOOPBACK_ONLY", "1")
        .env("VELO_DATA_DIR", dir.path())
        .env("VELO_IPC_NAMESPACE", "check-agent")
        .env("VELO_ALIASES_FILE", dir.path().join("aliases.json"))
        .args([
            "auth",
            "check-agent",
            "--account-address",
            account,
            "--json",
        ]);
    if let Some(url) = url {
        cmd.args(["--info-url", url]);
    } else {
        cmd.arg("--offline");
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "0x{key}").unwrap();
    let result = child.wait_with_output().unwrap();
    for data in [&result.stdout, &result.stderr] {
        assert!(!String::from_utf8_lossy(data).contains(&key[..16]));
    }
    let row: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(row["command"], "auth.check-agent");
    row
}
#[test]
fn check_agent_policy_and_transport() {
    let key = random_key();
    let account = derive_evm_signer_address(&random_key())
        .unwrap()
        .to_string();
    let signer = derive_evm_signer_address(&key).unwrap().to_string();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let denied = check(&key, &signer.to_uppercase(), Some(&url));
    assert_eq!(denied["error"]["code"], "master_wallet_forbidden");
    assert_eq!(denied["error"]["category"], "policy_denied");
    assert_eq!(denied["error"]["retryable"], false);
    listener.set_nonblocking(true).unwrap();
    assert!(listener.accept().is_err());
    assert_eq!(
        check(&key, &account, None)["data"]["authorization"],
        "not_checked"
    );
    assert_eq!(
        check(&key, &account, Some("https://example.invalid/info"))["error"]["code"],
        "daemon_unavailable"
    );
    listener.set_nonblocking(false).unwrap();
    for (status, body, expected) in [
        (200, json!([{"address":signer}]).to_string(), ""),
        (
            200,
            json!([{"address":signer,"validUntil":u64::MAX}]).to_string(),
            "",
        ),
        (200, "[]".into(), "agent_wallet_unauthorized"),
        (
            200,
            json!([{"address":account}]).to_string(),
            "agent_wallet_unauthorized",
        ),
        (
            200,
            json!([{"address":signer,"validUntil":0}]).to_string(),
            "agent_wallet_expired",
        ),
        (503, "[]".into(), "daemon_unavailable"),
        (200, "{".into(), "daemon_unavailable"),
        (0, "".into(), "daemon_unavailable"),
    ] {
        let socket = listener.try_clone().unwrap();
        let account_copy = account.clone();
        let server = thread::spawn(move || {
            let (mut s, _) = socket.accept().unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut data = Vec::new();
            let mut buf = [0; 1024];
            loop {
                let n = s.read(&mut buf).unwrap();
                assert!(n > 0);
                data.extend_from_slice(&buf[..n]);
                if data.ends_with(b"}") {
                    break;
                }
            }
            let request = String::from_utf8(data).unwrap();
            assert!(request.starts_with("POST /info "));
            let body_sent: Value =
                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(body_sent, json!({"type":"extraAgents","user":account_copy}));
            if status == 0 {
                thread::sleep(Duration::from_millis(3200));
                return;
            }
            write!(s,"HTTP/1.1 {status} response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        });
        let row = check(&key, &account, Some(&url));
        server.join().unwrap();
        if expected.is_empty() {
            assert_eq!(row["data"]["signer_address"], signer, "{row}");
        } else {
            assert_eq!(row["error"]["code"], expected, "{row}");
            assert_eq!(row["error"]["retryable"], expected == "daemon_unavailable");
        }
    }
}
