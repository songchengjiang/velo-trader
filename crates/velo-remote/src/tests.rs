// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use crate::{
    gateway_stub::{GatewayBackend, LoopbackGatewayServer},
    loopback_cert::generate_loopback_cert_chain,
    *,
};
use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rustls::{ServerConfig, crypto::aws_lc_rs as provider};
use std::{fs, io, sync::Arc, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use velo_command::{
    ipc::{read_frame, write_frame},
    protocol::{CommandError, Environment},
};

pub fn random_token() -> String {
    let mut bytes = [0; 32];
    SystemRandom::new().fill(&mut bytes).unwrap();
    format!("velo_pat_{}", URL_SAFE_NO_PAD.encode(bytes))
}

fn client(
    server: &LoopbackGatewayServer,
    token: String,
) -> (RemoteClientConfig, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let ca = tmp.path().join("ca.pem");
    fs::write(&ca, server.ca_cert_pem()).unwrap();
    (
        RemoteClientConfig {
            endpoint: server.endpoint().parse().unwrap(),
            token: SecretToken(token),
            ca_cert_path: Some(ca),
            tenant_id: None,
        },
        tmp,
    )
}
fn code(err: io::Error) -> String {
    err.downcast::<CommandError>().unwrap().code
}
#[test]
fn endpoints_reject_ambiguous_or_unencrypted_urls() {
    for invalid in [
        "example.org",
        "http://localhost",
        "tcp://localhost",
        "tls://localhost/",
        "tls://a:b@localhost",
        "tls://localhost?x",
        "tls://localhost:0",
        "tls://localhost:100000",
        "tls://localhost:abc",
        "tls://localhost:",
    ] {
        assert!(invalid.parse::<RemoteEndpoint>().is_err(), "{invalid}");
    }
    assert_eq!(
        "tls://localhost".parse::<RemoteEndpoint>().unwrap().port,
        443
    );
    assert_eq!(
        "tls://[::1]:443".parse::<RemoteEndpoint>().unwrap().host,
        "::1"
    );
    assert!(device_auth::validate_endpoint("http://example.org").is_err());
    assert!(device_auth::validate_endpoint("https://a:b@example.org").is_err());
    if endpoint::loopback_only() {
        for host in ["example.org", "1.1.1.1", "localhost.example.org"] {
            assert_eq!(endpoint::guard(host).unwrap_err().code, "invalid_input");
        }
    }
}

#[tokio::test]
async fn tls13_large_frame_and_wrong_ca_token_or_host() {
    let token = random_token();
    let server = LoopbackGatewayServer::start(token.clone(), |mut session| async move {
        let text: String = read_frame(&mut session.stream).await.unwrap().unwrap();
        write_frame(&mut session.stream, &text).await.unwrap();
    })
    .await
    .unwrap();
    let (mut config, _tmp) = client(&server, token);
    let mut stream = config.connect(Environment::Paper, true).await.unwrap();
    assert_eq!(
        stream.get_ref().1.protocol_version(),
        Some(rustls::ProtocolVersion::TLSv1_3)
    );
    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(VELO_RPC_ALPN));
    let large = "a".repeat(1024 * 1024);
    write_frame(&mut stream, &large).await.unwrap();
    let reply: String = read_frame(&mut stream).await.unwrap().unwrap();
    assert!(reply == large);
    let mut tls = client::tls_config(config.ca_cert_path.as_deref()).unwrap();
    tls.alpn_protocols = vec![VELO_RPC_ALPN.to_vec()];
    let tcp = TcpStream::connect(("127.0.0.1", config.endpoint.port))
        .await
        .unwrap();
    let failure = TlsConnector::from(Arc::new(tls))
        .connect("wrong.example.org".try_into().unwrap(), tcp)
        .await
        .unwrap_err();
    assert_eq!(failure.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        code(
            config
                .connect(Environment::Backtest, true)
                .await
                .unwrap_err()
        ),
        "wrong_environment"
    );
    config.token = SecretToken(random_token());
    assert_eq!(
        code(config.connect(Environment::Paper, false).await.unwrap_err()),
        "remote_auth_failed"
    );
    config.ca_cert_path = None;
    assert_eq!(
        code(config.connect(Environment::Paper, true).await.unwrap_err()),
        "daemon_unavailable"
    );
}

#[tokio::test]
async fn server_rejects_backtest_and_unknown_protocol_before_authorization() {
    let server = LoopbackGatewayServer::start(random_token(), |_| async {
        panic!("invalid handshake accepted")
    })
    .await
    .unwrap();
    let (config, _tmp) = client(&server, random_token());
    for (version, environment, expected) in [
        (
            1,
            Environment::Backtest,
            RemoteHandshakeErrorCode::ForbiddenEnvironment,
        ),
        (
            2,
            Environment::Paper,
            RemoteHandshakeErrorCode::UnsupportedVersion,
        ),
    ] {
        let mut tls = client::tls_config(config.ca_cert_path.as_deref()).unwrap();
        tls.alpn_protocols = vec![VELO_RPC_ALPN.to_vec()];
        let tcp = TcpStream::connect(("127.0.0.1", config.endpoint.port))
            .await
            .unwrap();
        let mut stream = TlsConnector::from(Arc::new(tls))
            .connect("localhost".try_into().unwrap(), tcp)
            .await
            .unwrap();
        write_frame(
            &mut stream,
            &RemoteHandshake {
                version,
                environment,
                token: random_token(),
                client_version: "test".into(),
                tenant_id: None,
                wake_if_stopped: true,
            },
        )
        .await
        .unwrap();
        let ack: RemoteHandshakeAck = read_frame(&mut stream).await.unwrap().unwrap();
        assert!(!ack.ok);
        assert_eq!(ack.error_code, Some(expected));
    }
}

#[tokio::test]
async fn tls12_and_missing_alpn_are_rejected_before_token() {
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        let pki = generate_loopback_cert_chain().unwrap();
        let tls = ServerConfig::builder_with_provider(Arc::new(provider::default_provider()))
            .with_protocol_versions(&[version])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![pki.server_cert_der.into()],
                pki.server_key_pkcs8_der.into(),
            )
            .unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint = format!("tls://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let task = tokio::spawn(async move {
            let tcp = listener.accept().await.unwrap().0;
            if let Ok(mut stream) = TlsAcceptor::from(Arc::new(tls)).accept(tcp).await {
                use tokio::io::AsyncReadExt;
                assert!(stream.read_u8().await.is_err());
            }
        });
        let mut ca = tempfile::NamedTempFile::new().unwrap();
        use io::Write;
        ca.write_all(pki.ca_cert_pem.as_bytes()).unwrap();
        let config = RemoteClientConfig {
            endpoint,
            ca_cert_path: Some(ca.path().into()),
            token: SecretToken(random_token()),
            tenant_id: None,
        };
        let error = config.connect(Environment::Paper, true).await.unwrap_err();
        assert_eq!(
            code(error),
            if version.version == rustls::ProtocolVersion::TLSv1_3 {
                "daemon_version_mismatch"
            } else {
                "daemon_unavailable"
            }
        );
        task.await.unwrap();
    }
}

#[tokio::test]
async fn handshake_errors_are_typed_and_do_not_echo_tokens() {
    use RemoteHandshakeErrorCode::*;
    struct Reject(RemoteHandshakeErrorCode);
    impl GatewayBackend for Reject {
        async fn authorize(
            &self,
            _: &RemoteHandshake,
        ) -> Result<RemoteInstanceState, RemoteHandshakeErrorCode> {
            Err(self.0)
        }
    }
    for (reason, expected) in [
        (TokenExpired, "remote_auth_expired"),
        (TenantMismatch, "remote_auth_failed"),
        (UnsupportedVersion, "daemon_version_mismatch"),
        (InstanceStopped, "daemon_not_running"),
        (RateLimited, "too_many_requests"),
        (TooManySessions, "too_many_requests"),
        (GatewayUnavailable, "daemon_unavailable"),
        (WakeTimeout, "daemon_unavailable"),
    ] {
        let server = LoopbackGatewayServer::with_backend(Reject(reason), |_| async { panic!() })
            .await
            .unwrap();
        let (config, _tmp) = client(&server, random_token());
        let err = config
            .connect(Environment::Testnet, false)
            .await
            .unwrap_err();
        assert!(!format!("{err:?}").contains(&config.token.0));
        assert_eq!(code(err), expected);
    }
}

#[tokio::test]
async fn device_grant_polls_handles_slow_down_and_maps_denial_and_expiry() {
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
    use serde_json::json;
    use std::{
        convert::Infallible,
        sync::atomic::{AtomicUsize, Ordering},
    };
    for (last, expected) in [
        ("access_denied", "remote_auth_denied"),
        ("expired_token", "remote_auth_expired"),
        ("success", ""),
    ] {
        let token = random_token();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let count = Arc::new(AtomicUsize::new(0));
        let polls = count.clone();
        let issued = token.clone();
        let task = tokio::spawn(async move {
            let service = service_fn(move |req: Request<Incoming>| {
                let count = count.clone();
                let token = issued.clone();
                async move {
                    assert_eq!(req.method(), "POST");
                    let path = req.uri().path().to_owned();
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    let mut status = 200;
                    let payload = if path == "/oauth/device/code" {
                        assert_eq!(&body[..], b"client_id=velo-cli&scope=velod%3Arpc");
                        json!({"device_code":"a+b","user_code":"TEST","verification_uri":"https://example.org/verify","expires_in":30,"interval":0})
                    } else {
                        assert_eq!(path, "/oauth/token");
                        assert_eq!(&body[..],b"grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Adevice_code&device_code=a%2Bb&client_id=velo-cli");
                        let n = count.fetch_add(1, Ordering::SeqCst);
                        if last == "success" && n == 2 {
                            json!({"access_token":token,"expires_in":3600})
                        } else {
                            status = 400;
                            json!({"error":match (last,n){("success",0)=>"authorization_pending",("success",1)=>"slow_down",_=>last}})
                        }
                    };
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(status)
                            .body(Full::new(Bytes::from(payload.to_string())))
                            .unwrap(),
                    )
                }
            });
            let stream = listener.accept().await.unwrap().0;
            http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await
                .unwrap()
        });
        let start = tokio::time::Instant::now();
        let result =
            device_auth::authorize(&endpoint, None, |_, code| assert_eq!(code, "TEST")).await;
        if last == "success" {
            assert!(result.unwrap().access_token.0 == token);
            assert_eq!(polls.load(Ordering::SeqCst), 3);
            assert!(start.elapsed() >= Duration::from_secs(5));
        } else {
            assert_eq!(result.err().unwrap().code, expected);
        }
        task.await.unwrap();
    }
}
