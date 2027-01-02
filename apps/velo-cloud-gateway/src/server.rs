// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use crate::{
    config::{GatewayConfig, TlsConfigSource, invalid},
    metrics::GatewayMetrics,
    sandbox_manager::TenantSandboxManager,
    secrets::{NoopSecretInjector, SecretInjector},
};
use rustls::{ServerConfig, crypto::aws_lc_rs};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::{
    io,
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, copy, split},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_rustls::TlsAcceptor;
use velo_command::ipc::write_frame;
use velo_remote::{
    REMOTE_HANDSHAKE_VERSION, RemoteHandshakeAck, VELO_RPC_ALPN,
    gateway_stub::{GatewaySession, read_handshake},
    loopback_cert::generate_loopback_cert_chain,
};
use zeroize::Zeroizing;

fn tls_server(source: &TlsConfigSource) -> io::Result<(TlsAcceptor, Option<String>)> {
    let (chain, key, ca) = match source {
        TlsConfigSource::PemFiles {
            cert_path,
            key_path,
        } => {
            let mut options = std::fs::File::options();
            options.read(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.custom_flags(libc::O_NOFOLLOW);
            }
            let mut file = options.open(key_path)?;
            let meta = file.metadata()?;
            if !meta.is_file() {
                return Err(invalid("expected a TLS key file"));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if meta.permissions().mode() & 0o077 != 0 {
                    return Err(invalid("TLS key must be private"));
                }
            }
            let mut pem = Zeroizing::new(Vec::new());
            std::io::Read::read_to_end(&mut file, &mut pem)?;
            let key =
                PrivateKeyDer::from_pem_slice(&pem).map_err(|_| invalid("invalid TLS key"))?;
            let certs = CertificateDer::pem_file_iter(cert_path)
                .map_err(|_| invalid("cannot read TLS certificate"))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| invalid("invalid TLS chain"))?;
            (certs, key, None)
        }
        TlsConfigSource::LoopbackSelfSigned => {
            let pki = generate_loopback_cert_chain()?;
            (
                vec![pki.server_cert_der.into()],
                pki.server_key_pkcs8_der.into(),
                Some(pki.ca_cert_pem),
            )
        }
    };
    let mut config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(|_| invalid("invalid TLS key pair"))?;
    config.alpn_protocols = vec![VELO_RPC_ALPN.to_vec()];
    Ok((TlsAcceptor::from(Arc::new(config)), ca))
}

pub struct GatewayServer {
    rpc: TcpListener,
    http: Option<TcpListener>,
    tls: TlsAcceptor,
    pub loopback_ca: Option<String>,
    pub metrics: Arc<GatewayMetrics>,
    manager: Arc<TenantSandboxManager>,
    handshake_timeout: Duration,
    reaper_interval: Duration,
}
impl GatewayServer {
    pub async fn bind(mut cfg: GatewayConfig) -> io::Result<Self> {
        cfg.validate()?;
        let Some(config) = cfg.secrets.take() else {
            return Self::with_injector(cfg, Arc::new(NoopSecretInjector)).await;
        };
        // Local provider bootstrap never accepts key bytes in JSON, argv or env.
        use tokio::io::AsyncReadExt;
        let mut key = zeroize::Zeroizing::new([0u8; 32]);
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::io::stdin().read_exact(&mut *key),
        )
        .await??;
        let provider = crate::kms::LocalKekProvider::new(config.kek_id.clone(), key);
        let injector = crate::secrets::KmsEnvelopeSecretInjector::new(
            Arc::new(provider),
            config,
            &cfg.runtime,
        );
        Self::with_injector(cfg, Arc::new(injector)).await
    }
    pub async fn with_injector(
        cfg: GatewayConfig,
        injector: Arc<dyn SecretInjector>,
    ) -> io::Result<Self> {
        cfg.validate()?;
        let (tls, loopback_ca) = tls_server(&cfg.tls)?;
        let rpc = TcpListener::bind(cfg.listen_addr).await?;
        let http = match cfg.metrics_addr {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let metrics = Arc::new(GatewayMetrics::default());
        let manager = Arc::new(TenantSandboxManager::new(&cfg, metrics.clone(), injector));
        Ok(Self {
            rpc,
            http,
            tls,
            loopback_ca,
            metrics,
            manager,
            handshake_timeout: Duration::from_millis(cfg.limits.handshake_timeout_ms),
            reaper_interval: Duration::from_millis(cfg.idle_policy.reaper_interval_ms),
        })
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.rpc.local_addr()
    }
    pub fn metrics_addr(&self) -> io::Result<Option<SocketAddr>> {
        self.http.as_ref().map(TcpListener::local_addr).transpose()
    }

    pub async fn serve_until(self, stop: impl Future<Output = ()>) -> io::Result<()> {
        let mut tasks = JoinSet::new();
        let mut reaper = JoinSet::new();
        let pending = Arc::new(Semaphore::new(128));
        let mut ticks = tokio::time::interval(self.reaper_interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        self.metrics.ready.store(true, Ordering::Release);
        tokio::pin!(stop);
        let result = loop {
            tokio::select! {
                _=&mut stop=>break Ok(()),
                result=self.rpc.accept()=>{
                    let (tcp,_)=match result{Ok(pair)=>pair,Err(err)=>break Err(err)};
                    if let Ok(permit)=pending.clone().try_acquire_owned(){
                        tasks.spawn(session(tcp,self.tls.clone(),self.manager.clone(),self.handshake_timeout,permit));
                    }
                }
                result=async{self.http.as_ref().unwrap().accept().await},if self.http.is_some()=>{
                    let (tcp,_)=match result{Ok(pair)=>pair,Err(err)=>break Err(err)};
                    tasks.spawn(self.metrics.clone().serve(tcp));
                }
                _=ticks.tick(),if reaper.is_empty()=>{
                    let manager=self.manager.clone();
                    reaper.spawn(async move{manager.sweep(false).await;});
                }
                _=reaper.join_next(),if !reaper.is_empty()=>{},
                _=tasks.join_next(),if !tasks.is_empty()=>{},
            }
        };
        self.metrics.ready.store(false, Ordering::Release);
        drop(self.rpc);
        drop(self.http);
        while reaper.join_next().await.is_some() {}
        // Let in-flight replies drain briefly, then close remaining tunnels before shutdown.
        tokio::select! {
            _=async{while tasks.join_next().await.is_some(){}}=>{},
            _=sleep(Duration::from_millis(250))=>tasks.shutdown().await,
        }
        self.manager.sweep(true).await;
        result
    }
}

async fn session(
    tcp: TcpStream,
    tls: TlsAcceptor,
    manager: Arc<TenantSandboxManager>,
    deadline: Duration,
    pending: OwnedSemaphorePermit,
) {
    let _ = tcp.set_nodelay(true);
    let Ok(GatewaySession {
        mut handshake,
        mut stream,
    }) = read_handshake(tcp, &tls, deadline).await
    else {
        return;
    };
    let mut ack = RemoteHandshakeAck {
        version: REMOTE_HANDSHAKE_VERSION,
        ok: false,
        instance_state: None,
        tenant_id: None,
        error_code: None,
        message: None,
    };
    let mut backend = None;
    match manager.registry.authenticate(&mut handshake) {
        Err(err) => {
            ack.error_code = Some(err.code);
            ack.message = err.message;
        }
        Ok(permit) => {
            let id = permit.slot.id.clone();
            match manager
                .acquire_backend(permit, handshake.wake_if_stopped)
                .await
            {
                Err(code) => {
                    ack.error_code = Some(code);
                    ack.message = code.credential_guidance();
                }
                Ok(s) => {
                    ack.tenant_id = Some(id);
                    ack.instance_state = Some(s.state);
                    ack.ok = true;
                    backend = Some(s);
                }
            }
        }
    }
    if !matches!(
        timeout(deadline, write_frame(&mut stream, &ack)).await,
        Ok(Ok(()))
    ) {
        return;
    }
    drop(pending);
    if let Some(mut backend) = backend {
        // Named pipes don't support half-close. End the session when either peer
        // goes away so a disconnected client never keeps a permit indefinitely.
        let (mut reader, mut writer) = split(&mut stream);
        let (mut input, mut output) = split(&mut backend.stream);
        tokio::select! {
            _=copy(&mut reader,&mut output)=>{},
            _=copy(&mut input,&mut writer)=>{},
        }
    }
    let _ = timeout(deadline, stream.shutdown()).await;
}

#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod support;

#[cfg(test)]
#[tokio::test]
async fn crash_does_not_restart_a_strategy_or_wake_for_status() {
    use support::{Client, config, random};
    let root = tempfile::tempdir().unwrap();
    let token = random();
    let id = format!("crash-{}", &random()[..12]);
    let cfg = config(root.path(), &token, &id, 60_000);
    let server = GatewayServer::bind(cfg).await.unwrap();
    let manager = server.manager.clone();
    let metrics = server.metrics.clone();
    let cli = Client::new(root.path(), &server, &token);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(server.serve_until(async {
        let _ = rx.await;
    }));
    let artifact = cli.deploy("crashdemo").await;
    cli.start(&artifact).await;
    let old = cli.top(&["status"]).await["pid"].as_u64().unwrap();
    let slot = manager.registry.slots().next().unwrap();
    slot.crash_owned_child().await;
    assert_eq!(cli.top(&["status"]).await["running"], false);
    let runs = cli.session("strat status").await;
    assert!(
        runs.as_array()
            .unwrap()
            .iter()
            .all(|run| matches!(run["state"].as_str(), Some("stopped" | "faulted"))),
        "{runs}"
    );
    assert_ne!(cli.top(&["status"]).await["pid"].as_u64().unwrap(), old);
    assert!(
        metrics
            .render()
            .contains("sandbox_unexpected_exits_total 1")
    );
    tx.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[cfg(test)]
use crate as gateway;
#[cfg(test)]
#[path = "../tests/support/live.rs"]
mod live;

#[cfg(test)]
#[tokio::test]
async fn live_crash_requires_operator_resume() {
    let root = tempfile::tempdir().unwrap();
    let fixture = live::Fixture::new(root.path()).await;
    let (server, cli) = fixture.server(root.path()).await;
    let manager = server.manager.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(server.serve_until(async {
        let _ = rx.await;
    }));
    let artifact = cli.deploy("crashdemo").await;
    cli.start(&artifact).await;
    let slot = manager
        .registry
        .slots()
        .find(|s| s.id == fixture.id && s.env == velo_command::protocol::Environment::Testnet)
        .unwrap();
    slot.crash_owned_child().await;
    let risk = cli.session("query risk").await;
    assert_eq!(risk["paused"], true, "{risk}");
    let runs = cli.session("strat status").await;
    assert!(
        runs.as_array()
            .unwrap()
            .iter()
            .all(|r| matches!(r["state"].as_str(), Some("stopped" | "faulted"))),
        "{runs}"
    );
    let order = cli.raw(&["--stdin"], "limit buy 0.001 50000 -s BTC").await;
    assert!(
        matches!(
            order["error"]["code"].as_str(),
            Some("risk_breach_halted" | "trading_halted")
        ),
        "{order}"
    );
    use std::sync::atomic::Ordering::SeqCst;
    assert!(fixture.mock.calls.load(SeqCst) >= 4);
    manager.sweep(true).await;
    for (state, code) in [
        (1, "agent_wallet_expired"),
        (2, "agent_wallet_unauthorized"),
    ] {
        fixture.mock.state.store(state, SeqCst);
        let row = cli.raw(&["--stdin"], "query risk").await;
        assert_eq!(row["error"]["code"], code, "{row}");
        assert_eq!(row["error"]["retryable"], false);
    }
    tx.send(()).unwrap();
    task.await.unwrap().unwrap();
}
