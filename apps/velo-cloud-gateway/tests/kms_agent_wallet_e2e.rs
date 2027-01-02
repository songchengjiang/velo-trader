// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
#[path = "support/live.rs"]
mod live;
mod support;
use base64::{Engine, engine::general_purpose::STANDARD};
use gateway::{
    config::GatewayConfig, kms::*, secrets::SecretInjectionError, server::GatewayServer,
};
use live::Fixture;
use std::{fs, path::Path, sync::atomic::Ordering::SeqCst};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
};
use velo_cloud_gateway as gateway;
use velo_command::protocol::Environment::{Mainnet, Paper, Testnet};
use zeroize::Zeroizing;

fn ensure_absent(data: &[u8], secret: &[u8]) {
    assert!(
        !data.windows(secret.len()).any(|w| w == secret),
        "secret material exposed"
    );
}
fn inspect(root: &Path, secrets: &[&[u8]]) {
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            inspect(&path, secrets)
        } else if path.is_file() {
            assert!(
                !path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(".env")
            );
            let bytes = fs::read(path).unwrap();
            for secret in secrets {
                ensure_absent(&bytes, secret);
            }
        }
    }
}
#[cfg(target_os = "linux")]
fn inspect_proc(pid: u32, secrets: &[&[u8]]) {
    for field in ["environ", "cmdline"] {
        let bytes = fs::read(format!("/proc/{pid}/{field}")).unwrap();
        for secret in secrets {
            ensure_absent(&bytes, secret);
        }
        ensure_absent(&bytes, b"HYPERLIQUID_TESTNET_PK");
        ensure_absent(&bytes, b"HYPERLIQUID_PK");
    }
    for id in [pid, std::process::id()] {
        for fd in fs::read_dir(format!("/proc/{id}/fd")).unwrap().flatten() {
            if let Ok(target) = fs::read_link(fd.path()) {
                assert!(!target.to_string_lossy().contains("memfd:velo-cred"));
            }
        }
    }
}

#[tokio::test]
async fn encrypted_testnet_and_paper_share_no_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let f = Fixture::new(root).await;
    let (server, cli) = f.server(root).await;
    let paper = support::Client::new(root, &server, &f.token);
    let addr = server.metrics_addr().unwrap().unwrap();
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(server.serve_until(async {
        let _ = rx.await;
    }));
    paper.session("query risk").await;
    assert_eq!(f.mock.calls.load(SeqCst), 0);
    let artifact = cli.deploy("demo").await;
    let status = cli.top(&["status"]).await;
    assert_eq!(status["execute_enabled"], true, "{status}");
    assert_eq!(f.mock.calls.load(SeqCst), 2);
    let run = cli.start(&artifact).await;
    let provider = LocalKekProvider::new("local".into(), f.kek.clone());
    let envelope = &f.secrets.envelopes["wallet"]["testnet"];
    let dek = provider
        .unwrap_dek(
            "local",
            &STANDARD.decode(&envelope.wrapped_dek_b64).unwrap(),
            format_dek_aad(1, &f.id, Testnet, "local").as_bytes(),
        )
        .unwrap();
    let kek_hex = Zeroizing::new(hex::encode(&f.kek[..]));
    let dek_hex = Zeroizing::new(hex::encode(&dek[..]));
    let secrets = [
        f.key.as_bytes(),
        &*f.kek,
        &*dek,
        kek_hex.as_bytes(),
        dek_hex.as_bytes(),
    ];
    #[cfg(target_os = "linux")]
    inspect_proc(status["pid"].as_u64().unwrap() as u32, &secrets);
    for command in [
        "query balance",
        "risk status",
        "audit logs",
        &format!("strat logs {run}"),
    ] {
        let output = cli.session(command).await.to_string();
        for key in secrets {
            ensure_absent(output.as_bytes(), key);
        }
    }
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut text = String::new();
    socket.read_to_string(&mut text).await.unwrap();
    assert!(text.contains("velo_gateway_secret_injections_total{outcome=\"succeeded\"} 1"));
    for key in secrets {
        ensure_absent(text.as_bytes(), key);
    }
    for value in [&f.token, &support::digest(&f.token), &f.id, &f.mock.signer] {
        assert!(!text.contains(value));
    }
    inspect(root, &secrets);
    tx.send(()).unwrap();
    task.await.unwrap().unwrap();
    inspect(root, &secrets);
}

#[tokio::test]
async fn aad_tampering_and_revocation_prevent_launch() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::new(dir.path()).await;
    let provider = LocalKekProvider::new("local".into(), f.kek.clone());
    let envelope = f.secrets.envelopes["wallet"]["testnet"].clone();
    let (payload, pair) = open_credential_envelope(&provider, &f.id, Testnet, &envelope).unwrap();
    assert_eq!(pair.signer_address.to_string(), f.mock.signer);
    assert!(!format!("{payload:?}").contains(&f.key[..]));
    assert!(!format!("{envelope:?}").contains(&envelope.ciphertext_b64));
    for env in [Mainnet, Paper] {
        assert!(open_credential_envelope(&provider, &f.id, env, &envelope).is_err());
    }
    // Re-wrap only the DEK for a different tenant: payload authentication
    // must independently reject the otherwise valid replacement.
    let aad = format_dek_aad(1, &f.id, Testnet, "local");
    let wrapped = STANDARD.decode(&envelope.wrapped_dek_b64).unwrap();
    let other_aad = format_dek_aad(1, "tenant-beta", Testnet, "local");
    assert!(
        provider
            .unwrap_dek("local", &wrapped, other_aad.as_bytes())
            .is_err()
    );
    let dek = provider
        .unwrap_dek("local", &wrapped, aad.as_bytes())
        .unwrap();
    let mut migrated = envelope.clone();
    migrated.wrapped_dek_b64 = STANDARD.encode(
        provider
            .wrap_dek("local", &dek, other_aad.as_bytes())
            .unwrap(),
    );
    assert!(open_credential_envelope(&provider, "tenant-beta", Testnet, &migrated).is_err());
    for i in 0..5 {
        let mut bad = envelope.clone();
        let flip = |field: &mut String| {
            let mut data = STANDARD.decode(&*field).unwrap();
            data[0] ^= 1;
            *field = STANDARD.encode(data);
        };
        match i {
            0 => bad.schema_version += 1,
            1 => bad.kek_id.push('x'),
            2 => flip(&mut bad.wrapped_dek_b64),
            3 => flip(&mut bad.ciphertext_b64),
            _ => flip(&mut bad.nonce_b64),
        }
        assert!(open_credential_envelope(&provider, &f.id, Testnet, &bad).is_err());
    }
    let master = || CredentialSecretPayload {
        agent_secret: f.key.to_string(),
        account_address: f.mock.signer.clone(),
        vault_address: None,
    };
    assert_eq!(
        seal_credential_envelope(&provider, "local", &f.id, Testnet, master()).unwrap_err(),
        SecretInjectionError::MasterWalletForbidden
    );
    let original = f.cfg.tenants[0].tenant_id.clone();
    for (state, expected) in [
        (4, "remote_credentials_unavailable"),
        (5, "master_wallet_forbidden"),
        (1, "agent_wallet_expired"),
        (2, "agent_wallet_unauthorized"),
        (3, "daemon_unavailable"),
    ] {
        f.cfg.tenants[0].tenant_id = if state == 4 {
            format!("beta-{}", &original[6..])
        } else {
            original.clone()
        };
        f.secrets.envelopes.get_mut("wallet").unwrap().insert(
            "testnet".into(),
            if state == 5 {
                unvalidated(&provider, &f.id, master())
            } else {
                envelope.clone()
            },
        );
        f.mock.state.store(state, SeqCst);
        let (server, cli) = f.server(dir.path()).await;
        let (tx, rx) = oneshot::channel();
        let task = tokio::spawn(server.serve_until(async {
            let _ = rx.await;
        }));
        let row = cli.raw(&["--stdin"], "query risk").await;
        assert_eq!(row["error"]["code"], expected, "{row}");
        assert_eq!(row["error"]["retryable"], state == 3);
        if state >= 4 {
            assert_eq!(f.mock.calls.load(SeqCst), 0);
        }
        assert!(!dir.path().join("server/tenants").exists());
        tx.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}

// Control-plane fault: bypass validation at issuance, retain both valid tags.
fn unvalidated(
    provider: &LocalKekProvider,
    id: &str,
    payload: CredentialSecretPayload,
) -> EncryptedCredentialEnvelope {
    use aws_lc_rs::{
        aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
        rand::fill,
    };
    let mut dek = Zeroizing::new([0; 32]);
    fill(&mut *dek).unwrap();
    let wrapped = provider
        .wrap_dek(
            "local",
            &dek,
            format_dek_aad(1, id, Testnet, "local").as_bytes(),
        )
        .unwrap();
    let key = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &*dek).unwrap());
    let mut nonce = [0; 12];
    fill(&mut nonce).unwrap();
    let mut bytes = Zeroizing::new(serde_json::to_vec(&payload).unwrap());
    key.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(format_payload_aad(1, id, Testnet, "local").as_bytes()),
        &mut *bytes,
    )
    .unwrap();
    EncryptedCredentialEnvelope {
        schema_version: 1,
        kek_id: "local".into(),
        wrapped_dek_b64: STANDARD.encode(wrapped),
        nonce_b64: STANDARD.encode(nonce),
        ciphertext_b64: STANDARD.encode(bytes.as_slice()),
    }
}
