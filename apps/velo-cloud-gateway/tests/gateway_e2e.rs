// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Build the three sibling binaries first and run in VELO_CI_LOOPBACK_ONLY=1.
mod support;
use rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs};
use rustls_pki_types::{CertificateDer, pem::PemObject};
use serde_json::json;
use std::{
    fs,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use support::{Client, config, digest, random};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::{sleep, timeout},
};
use tokio_rustls::TlsConnector;
use velo_cloud_gateway::{
    config::{GatewayConfig, SandboxRuntimeConfig, TenantStatus},
    metrics::GatewayMetrics,
    server::GatewayServer,
};
use velo_command::{
    ipc::{read_frame, write_frame},
    protocol::{ControlRequest, Environment, IpcRequest, Reply},
};
use velo_remote::{
    REMOTE_HANDSHAKE_VERSION, RemoteHandshake, RemoteHandshakeAck,
    RemoteHandshakeErrorCode as Code, RemoteInstanceState as State, RemoteStream, VELO_RPC_ALPN,
};

struct Frontend {
    tls: TlsConnector,
    addr: SocketAddr,
    http: SocketAddr,
    metrics: Arc<GatewayMetrics>,
}
impl Frontend {
    fn new(server: &GatewayServer) -> Self {
        let ca = server.loopback_ca.as_ref().unwrap();
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(ca.as_bytes()).unwrap())
            .unwrap();
        let mut cfg = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        cfg.alpn_protocols = vec![VELO_RPC_ALPN.to_vec()];
        Self {
            tls: TlsConnector::from(Arc::new(cfg)),
            addr: server.local_addr().unwrap(),
            http: server.metrics_addr().unwrap().unwrap(),
            metrics: server.metrics.clone(),
        }
    }
    async fn handshake(&self, request: &RemoteHandshake) -> (RemoteHandshakeAck, RemoteStream) {
        let tcp = TcpStream::connect(self.addr).await.unwrap();
        let mut stream = self.tls.connect(self.addr.ip().into(), tcp).await.unwrap();
        assert_eq!(stream.get_ref().1.alpn_protocol(), Some(VELO_RPC_ALPN));
        assert_eq!(
            stream.get_ref().1.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3)
        );
        write_frame(&mut stream, request).await.unwrap();
        let ack = read_frame(&mut stream).await.unwrap().unwrap();
        (ack, stream)
    }
    async fn reject(&self, request: &RemoteHandshake, code: Code) {
        let (ack, _) = self.handshake(request).await;
        assert!(!ack.ok);
        assert_eq!(ack.error_code, Some(code));
        assert!(ack.tenant_id.is_none());
    }
    async fn get(&self, path: &str) -> String {
        let mut stream = TcpStream::connect(self.http).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        response
    }
    async fn wait_for(&self, line: &str) {
        timeout(Duration::from_secs(12), async {
            while !self.metrics.render().lines().any(|l| l == line) {
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("waiting for {line}\n{}", self.metrics.render()));
    }
}
fn handshake(token: &str) -> RemoteHandshake {
    RemoteHandshake {
        version: REMOTE_HANDSHAKE_VERSION,
        environment: Environment::Paper,
        token: token.into(),
        tenant_id: None,
        client_version: env!("CARGO_PKG_VERSION").into(),
        wake_if_stopped: true,
    }
}
async fn pid(stream: &mut RemoteStream) -> u32 {
    write_frame(stream, &IpcRequest::Control(ControlRequest::DaemonInfo))
        .await
        .unwrap();
    let Some(Reply::DaemonInfo { info }) = read_frame(stream).await.unwrap() else {
        panic!()
    };
    info.pid
}
fn serve(
    server: GatewayServer,
) -> (
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let (tx, rx) = oneshot::channel();
    let handle = tokio::spawn(server.serve_until(async {
        let _ = rx.await;
    }));
    (tx, handle)
}
fn add_tenant(cfg: &mut GatewayConfig, token: &str, id: &str, status: TenantStatus) {
    let mut t = cfg.tenants[0].clone();
    t.tenant_id = id.into();
    t.token_sha256 = digest(token);
    t.status = status;
    cfg.tenants.push(t);
}

#[tokio::test]
async fn tls_authorization_single_flight_quotas_and_observability() {
    let root = tempfile::tempdir().unwrap();
    let [alpha, beta, suspended, disabled] = std::array::from_fn(|_| random());
    let id = format!("alpha-{}", &random()[..12]);
    let mut cfg = config(root.path(), &alpha, &id, 60_000);
    add_tenant(
        &mut cfg,
        &beta,
        &format!("beta-{}", &random()[..12]),
        TenantStatus::Active,
    );
    add_tenant(&mut cfg, &suspended, "suspended", TenantStatus::Suspended);
    add_tenant(&mut cfg, &disabled, "disabled", TenantStatus::Disabled);
    let server = GatewayServer::bind(cfg).await.unwrap();
    let certificate = server.loopback_ca.clone().unwrap();
    let client = Client::new(root.path(), &server, &alpha);
    let gw = Frontend::new(&server);
    let (tx, handle) = serve(server);
    for path in ["/healthz", "/readyz"] {
        assert!(gw.get(path).await.ends_with("ok\n"));
    }
    for token in [&random(), &disabled, &suspended, ""] {
        gw.reject(&handshake(token), Code::Unauthorized).await;
    }
    let mut req = handshake(&alpha);
    req.tenant_id = Some("different".into());
    gw.reject(&req, Code::TenantMismatch).await;
    req.tenant_id = None;
    for env in [Environment::Mainnet, Environment::Backtest] {
        req.environment = env;
        gw.reject(&req, Code::ForbiddenEnvironment).await;
    }
    req.environment = Environment::Paper;
    req.version += 1;
    gw.reject(&req, Code::UnsupportedVersion).await;
    req.version = REMOTE_HANDSHAKE_VERSION;
    req.wake_if_stopped = false;
    gw.reject(&req, Code::InstanceStopped).await;
    assert_eq!(client.top(&["status"]).await["running"], false);
    assert!(!root.path().join("server").exists());
    req.wake_if_stopped = true;
    let now = Instant::now();
    let (a, b, c, d) = tokio::join!(
        gw.handshake(&req),
        gw.handshake(&req),
        gw.handshake(&req),
        gw.handshake(&req)
    );
    let mut sessions = vec![a, b, c, d];
    assert_eq!(
        sessions
            .iter()
            .filter(|(ack, _)| ack.instance_state == Some(State::Woken))
            .count(),
        1,
        "{}",
        gw.metrics.render()
    );
    assert_eq!(
        sessions
            .iter()
            .filter(|(ack, _)| ack.instance_state == Some(State::Running))
            .count(),
        3
    );
    // Measure the wake itself, excluding four TLS handshakes and client scheduling.
    let snapshot = gw.metrics.render();
    assert!(
        snapshot.contains("sandbox_wake_duration_seconds_bucket{le=\"3\"} 1"),
        "{snapshot}"
    );
    let elapsed = now.elapsed();
    let wake = snapshot
        .lines()
        .find_map(|line| line.strip_prefix("velo_gateway_sandbox_wake_duration_seconds_sum "))
        .unwrap()
        .parse::<f64>()
        .unwrap();
    eprintln!("cold start {wake}s, four concurrent handshakes in {elapsed:?}");
    assert!(wake < 3.0);
    assert!(snapshot.contains("sandbox_wake_duration_seconds_count 1"));
    gw.reject(&req, Code::TooManySessions).await;
    let ca = root.path().join("test-ca.pem");
    fs::write(&ca, &certificate).unwrap();
    for (token, tenant_id, env, code) in [
        (&alpha, None, Environment::Paper, "too_many_requests"),
        (
            &alpha,
            Some("different".into()),
            Environment::Paper,
            "remote_auth_failed",
        ),
        (&disabled, None, Environment::Paper, "remote_auth_failed"),
        (&suspended, None, Environment::Paper, "remote_auth_failed"),
        (&alpha, None, Environment::Mainnet, "wrong_environment"),
    ] {
        let client = velo_remote::RemoteClientConfig {
            endpoint: format!("tls://{}", gw.addr).parse().unwrap(),
            tenant_id,
            token: velo_remote::SecretToken(token.clone()),
            ca_cert_path: Some(ca.clone()),
        };
        let err = client.connect(env, false).await.expect_err("rejection");
        assert_eq!(
            err.get_ref()
                .unwrap()
                .downcast_ref::<velo_command::protocol::CommandError>()
                .unwrap()
                .code,
            code
        );
    }
    let expected = pid(&mut sessions[0].1).await;
    for (ack, stream) in &mut sessions {
        assert_eq!(ack.tenant_id.as_deref(), Some(id.as_str()));
        assert_eq!(pid(stream).await, expected);
    }
    let (ack, mut other) = gw.handshake(&handshake(&beta)).await;
    assert!(ack.ok);
    assert_ne!(pid(&mut other).await, expected);
    req.environment = Environment::Testnet;
    let (ack, mut testnet) = gw.handshake(&req).await;
    assert!(ack.ok, "{ack:?}");
    assert_ne!(pid(&mut testnet).await, expected);
    req.environment = Environment::Paper;
    sessions.pop();
    gw.wait_for("velo_gateway_active_connections 5").await;
    let (ack, mut replacement) = gw.handshake(&req).await;
    assert_eq!(ack.instance_state, Some(State::Running));
    assert_eq!(pid(&mut replacement).await, expected);
    let metrics = gw.get("/metrics").await;
    for value in [
        "active_connections 6",
        "active_sandboxes 3",
        "active_tenants 2",
        "sandbox_wake_duration_seconds_count 3",
        "sandbox_wakes_total{outcome=\"succeeded\"} 3",
        "auth_rejections_total{reason=\"too_many_sessions\"} 2",
        "auth_rejections_total{reason=\"tenant_disabled\"} 4",
    ] {
        assert!(
            metrics.contains(&format!("velo_gateway_{value}")),
            "{metrics}"
        );
    }
    for token in [&alpha, &beta, &suspended, &disabled] {
        assert!(!metrics.contains(token) && !metrics.contains(&digest(token)));
    }
    drop((sessions, other, testnet, replacement));
    tx.send(()).unwrap();
    handle.await.unwrap().unwrap();
    assert!(gw.metrics.render().contains("active_sandboxes 0"));
}

#[tokio::test]
async fn private_artifacts_audit_keepalive_sleep_and_rewake() {
    let root = tempfile::tempdir().unwrap();
    let (alpha, beta) = (random(), random());
    let a = format!("alpha-{}", &random()[..12]);
    let b = format!("beta-{}", &random()[..12]);
    let mut cfg = config(root.path(), &alpha, &a, 500);
    add_tenant(&mut cfg, &beta, &b, TenantStatus::Active);
    let server = GatewayServer::bind(cfg).await.unwrap();
    let (cli, second) = (
        Client::new(root.path(), &server, &alpha),
        Client::new(root.path(), &server, &beta),
    );
    let gw = Frontend::new(&server);
    let (tx, handle) = serve(server);
    let (_, alpha_guard) = gw.handshake(&handshake(&alpha)).await;
    let artifact = cli.deploy("demo").await;
    let run = cli.start(&artifact).await;
    let original = cli.top(&["status"]).await["pid"].as_u64().unwrap();
    let (_, beta_guard) = gw.handshake(&handshake(&beta)).await;
    let other = second.deploy("other").await;
    let audit = ["audit", "logs", "--event", "strategy_deployed"];
    let log = cli.top(&audit).await.to_string();
    assert!(log.contains(&artifact) && !log.contains(&other));
    let log = second.top(&audit).await.to_string();
    assert!(log.contains(&other) && !log.contains(&artifact));
    for (tenant, own, foreign) in [(&a, "demo", "other"), (&b, "other", "demo")] {
        let data = root.path().join("server/tenants").join(tenant).join("data");
        assert!(data.join("artifacts").join(own).is_dir());
        assert!(!data.join("artifacts").join(foreign).exists());
        let logs = fs::read_dir(data.join("logs"))
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("audit-paper"))
            .map(|e| fs::read_to_string(e.path()).unwrap())
            .collect::<String>();
        assert!(logs.contains(&format!("{own}@")) && !logs.contains(&format!("{foreign}@")));
    }
    drop((alpha_guard, beta_guard));
    gw.wait_for("velo_gateway_active_connections 0").await;
    for state in ["running", "paused"] {
        if state == "paused" {
            cli.session(&format!("strat pause {run}")).await;
        }
        sleep(Duration::from_millis(1650)).await;
        assert_eq!(cli.top(&["status"]).await["pid"], original);
        assert_eq!(
            cli.session(&format!("strat status {run}")).await[0]["state"],
            state
        );
    }
    let logs = ["strat", "logs", &run];
    assert!(cli.top(&logs).await.to_string().contains("gateway-ready"));
    gw.wait_for("velo_gateway_active_sandboxes 1").await;
    let (_, guard) = gw.handshake(&handshake(&alpha)).await;
    cli.session(&format!("strat stop {run}")).await;
    sleep(Duration::from_millis(900)).await;
    assert_eq!(cli.top(&["status"]).await["pid"], original);
    drop(guard);
    gw.wait_for("velo_gateway_active_sandboxes 0").await;
    let metrics = gw.get("/metrics").await;
    assert!(metrics.contains("sandbox_idle_sleeps_total 2"), "{metrics}");
    assert!(metrics.contains("sandbox_forced_stops_total 0"));
    assert_eq!(cli.top(&["status"]).await["running"], false);
    assert!(cli.top(&audit).await.to_string().contains(&artifact));
    let new_pid = cli.top(&["status"]).await["pid"].as_u64().unwrap();
    assert_ne!(new_pid, original);
    assert!(cli.top(&logs).await.to_string().contains("gateway-ready"));
    let next = cli.start(&artifact).await;
    assert!(!next.is_empty());
    tx.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn failed_launch_releases_permit_and_does_not_publish_running_state() {
    let root = tempfile::tempdir().unwrap();
    let token = random();
    let mut cfg = config(root.path(), &token, "missing-binary", 100);
    cfg.limits.default_max_sessions_per_env = 1;
    let SandboxRuntimeConfig::LocalProcess(runtime) = &mut cfg.runtime else {
        panic!()
    };
    runtime.velod_bin = root.path().join("missing");
    runtime
        .extra_env
        .insert("VELO_CLOUD_TOKEN".into(), random());
    assert!(cfg.validate().is_err());
    let mut raw = serde_json::to_value(cfg).unwrap();
    raw["runtime"]["extra_env"] = json!({});
    let server = GatewayServer::bind(serde_json::from_value(raw).unwrap())
        .await
        .unwrap();
    let gw = Frontend::new(&server);
    let (tx, handle) = serve(server);
    for _ in 0..2 {
        gw.reject(&handshake(&token), Code::GatewayUnavailable)
            .await;
    }
    assert!(
        gw.metrics
            .render()
            .contains("sandbox_wakes_total{outcome=\"failed\"} 2")
    );
    tx.send(()).unwrap();
    handle.await.unwrap().unwrap();
}
