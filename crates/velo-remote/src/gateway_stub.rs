// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Reusable gateway handshake and a loopback-only server for transport tests.
use crate::{
    REMOTE_HANDSHAKE_VERSION, RemoteHandshake, RemoteHandshakeAck,
    RemoteHandshakeErrorCode as Code, RemoteInstanceState, SecretToken, VELO_RPC_ALPN,
    loopback_cert::generate_loopback_cert_chain,
};
use rustls::{ServerConfig, crypto::aws_lc_rs};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use velo_command::{
    ipc::{self, Endpoint, read_frame, write_frame},
    protocol::Environment,
};
use zeroize::Zeroize;

pub fn constant_time_token_eq(presented: &str, expected: &str) -> bool {
    use sha2::{Digest, Sha256};
    use subtle::ConstantTimeEq;
    let a = Sha256::digest(presented.as_bytes());
    let b = Sha256::digest(expected.as_bytes());
    bool::from(a.ct_eq(&b))
}

/// Implementations authenticate the tenant before checking or waking its environment.
pub trait GatewayBackend: Send + Sync {
    fn authorize(
        &self,
        request: &RemoteHandshake,
    ) -> impl Future<Output = Result<RemoteInstanceState, Code>> + Send;
}
impl GatewayBackend for SecretToken {
    async fn authorize(&self, request: &RemoteHandshake) -> Result<RemoteInstanceState, Code> {
        if self.0.is_empty() || !constant_time_token_eq(&request.token, &self.0) {
            return Err(Code::Unauthorized);
        }
        Ok(RemoteInstanceState::Running)
    }
}

pub struct GatewaySession {
    pub handshake: RemoteHandshake,
    pub stream: TlsStream<TcpStream>,
}
impl GatewaySession {
    pub async fn bridge(mut self, endpoint: &Endpoint) -> io::Result<()> {
        let mut local = ipc::connect(endpoint).await?;
        tokio::io::copy_bidirectional(&mut self.stream, &mut local).await?;
        Ok(())
    }
}

/// Enforce the shared TLS policy and read exactly one bounded IPC v8 handshake.
pub async fn read_handshake(
    tcp: TcpStream,
    tls: &TlsAcceptor,
    deadline: Duration,
) -> io::Result<GatewaySession> {
    let mut stream = timeout(deadline, tls.accept(tcp)).await??;
    if stream.get_ref().1.alpn_protocol() != Some(VELO_RPC_ALPN)
        || stream.get_ref().1.protocol_version() != Some(rustls::ProtocolVersion::TLSv1_3)
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let handshake: RemoteHandshake = timeout(deadline, read_frame(&mut stream))
        .await?
        .map_err(|_| io::ErrorKind::InvalidData)?
        .ok_or(io::ErrorKind::UnexpectedEof)?;
    Ok(GatewaySession { handshake, stream })
}

pub async fn accept(
    tcp: TcpStream,
    tls: &TlsAcceptor,
    backend: &impl GatewayBackend,
) -> io::Result<GatewaySession> {
    let GatewaySession {
        mut stream,
        mut handshake,
    } = read_handshake(tcp, tls, Duration::from_secs(3)).await?;
    let result = if handshake.version != REMOTE_HANDSHAKE_VERSION {
        Err(Code::UnsupportedVersion)
    } else if handshake.environment == Environment::Backtest {
        Err(Code::ForbiddenEnvironment)
    } else {
        backend.authorize(&handshake).await
    };
    // Once authenticated, the forwarding task only needs routing metadata.
    handshake.token.zeroize();
    let result = match result {
        Ok(RemoteInstanceState::Stopped) => Err(Code::InstanceStopped),
        Ok(RemoteInstanceState::Provisioning) => Err(Code::WakeTimeout),
        state => state,
    };
    let ack = RemoteHandshakeAck {
        version: REMOTE_HANDSHAKE_VERSION,
        ok: result.is_ok(),
        instance_state: result.ok(),
        tenant_id: None,
        error_code: result.err(),
        message: None,
    };
    write_frame(&mut stream, &ack)
        .await
        .map_err(|_| io::ErrorKind::BrokenPipe)?;
    if !ack.ok {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(GatewaySession { handshake, stream })
}

pub struct LoopbackGatewayServer {
    endpoint: String,
    ca: String,
    task: JoinHandle<()>,
}
impl Drop for LoopbackGatewayServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl LoopbackGatewayServer {
    pub fn endpoint(&self) -> String {
        self.endpoint.clone()
    }
    pub fn ca_cert_pem(&self) -> &str {
        &self.ca
    }
    pub async fn start<F, Fut>(token: String, handler: F) -> io::Result<Self>
    where
        F: Fn(GatewaySession) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self::with_backend(SecretToken(token), handler).await
    }
    pub async fn with_backend<F, Fut>(
        backend: impl GatewayBackend + 'static,
        handler: F,
    ) -> io::Result<Self>
    where
        F: Fn(GatewaySession) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let pki = generate_loopback_cert_chain()?;
        let mut config =
            ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                .with_protocol_versions(&[&rustls::version::TLS13])
                .map_err(io::Error::other)?
                .with_no_client_auth()
                .with_single_cert(
                    vec![pki.server_cert_der.into()],
                    pki.server_key_pkcs8_der.into(),
                )
                .map_err(io::Error::other)?;
        config.alpn_protocols = vec![VELO_RPC_ALPN.to_vec()];
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let endpoint = format!("tls://{}", listener.local_addr()?);
        let tls = TlsAcceptor::from(Arc::new(config));
        let (backend, handler) = (Arc::new(backend), Arc::new(handler));
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            while let Ok((tcp, _)) = listener.accept().await {
                while let Some(result) = sessions.try_join_next() {
                    result.expect("loopback session failed");
                }
                let (tls, backend, handler) = (tls.clone(), backend.clone(), handler.clone());
                sessions.spawn(async move {
                    if let Ok(session) = accept(tcp, &tls, backend.as_ref()).await {
                        handler(session).await;
                    }
                });
            }
        });
        Ok(Self {
            endpoint,
            ca: pki.ca_cert_pem,
            task,
        })
    }
}
