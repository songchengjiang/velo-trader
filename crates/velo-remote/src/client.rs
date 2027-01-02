// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use crate::{
    DEFAULT_REMOTE_HANDSHAKE_TIMEOUT, REMOTE_HANDSHAKE_VERSION, RemoteEndpoint, RemoteHandshake,
    RemoteHandshakeAck, RemoteHandshakeErrorCode as Code, SecretToken, VELO_RPC_ALPN, endpoint,
    invalid,
};
use rustls::{ClientConfig, ProtocolVersion, RootCertStore, crypto::aws_lc_rs};
use rustls_pki_types::{CertificateDer, ServerName, pem::PemObject};
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{net::TcpStream, time::timeout};
use tokio_rustls::TlsConnector;
use velo_command::{
    ipc::{read_frame, write_frame},
    protocol::{CommandError, Environment},
};

pub type RemoteStream = tokio_rustls::client::TlsStream<TcpStream>;

#[derive(Clone, Debug)]
pub struct RemoteClientConfig {
    pub endpoint: RemoteEndpoint,
    pub token: SecretToken,
    pub tenant_id: Option<String>,
    pub ca_cert_path: Option<PathBuf>,
}

pub(crate) fn tls_config(path: Option<&Path>) -> Result<ClientConfig, CommandError> {
    let mut roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let fallback = std::env::var_os("VELO_REMOTE_CA_CERT")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    if let Some(path) = path.or(fallback.as_deref()) {
        let bad =
            || invalid("Cannot load remote CA certificate. Check the PEM file and permissions");
        let certs = CertificateDer::pem_file_iter(path).map_err(|_| bad())?;
        let mut added = false;
        for cert in certs {
            roots.add(cert.map_err(|_| bad())?).map_err(|_| bad())?;
            added = true;
        }
        if !added {
            return Err(bad());
        }
    }
    Ok(
        ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| invalid("TLS 1.3 unavailable"))?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

fn unavailable(_: impl std::fmt::Debug) -> CommandError {
    CommandError::new(
        "daemon_unavailable",
        "Cannot establish an authenticated TLS 1.3 gateway connection",
    )
}
fn rejection(code: Option<Code>) -> CommandError {
    use crate::agent_wallet::AgentWalletError as ErrWallet;
    // The peer's free-form message may include sensitive data. Only expose known codes.
    let (code, message) = match code {
        Some(Code::UnsupportedVersion) => {
            ("daemon_version_mismatch", "Incompatible gateway protocol")
        }
        Some(Code::Unauthorized | Code::TenantMismatch) => {
            ("remote_auth_failed", "Remote authentication failed")
        }
        Some(Code::TokenExpired) => (
            "remote_auth_expired",
            "Remote credential expired. Run velo auth login",
        ),
        Some(Code::ForbiddenEnvironment) => {
            ("wrong_environment", "Environment unavailable remotely")
        }
        Some(Code::InstanceStopped) => ("daemon_not_running", "Remote daemon is stopped"),
        Some(Code::TooManySessions | Code::RateLimited) => {
            ("too_many_requests", "Gateway rate or session limit reached")
        }
        Some(Code::MasterWalletForbidden) => return ErrWallet::MasterWalletForbidden.into(),
        Some(Code::AgentWalletUnauthorized) => return ErrWallet::Unauthorized.into(),
        Some(Code::AgentWalletExpired) => return ErrWallet::Expired.into(),
        Some(Code::CredentialInjectionFailed) => (
            "remote_credentials_unavailable",
            "Check the remote credential envelope and key configuration",
        ),
        Some(Code::WakeTimeout | Code::GatewayUnavailable) | None => return unavailable(()),
    };
    CommandError::new(code, message)
}
impl RemoteClientConfig {
    pub async fn connect(
        &self,
        environment: Environment,
        wake_if_stopped: bool,
    ) -> io::Result<RemoteStream> {
        timeout(
            DEFAULT_REMOTE_HANDSHAKE_TIMEOUT,
            self.open(environment, wake_if_stopped),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable(())))
        .map_err(io::Error::other)
    }
    async fn open(
        &self,
        environment: Environment,
        wake_if_stopped: bool,
    ) -> Result<RemoteStream, CommandError> {
        if environment == Environment::Backtest {
            return Err(rejection(Some(Code::ForbiddenEnvironment)));
        }
        self.token.validate()?;
        let RemoteEndpoint { host, port } = &self.endpoint;
        endpoint::guard(host)?;
        let mut config = tls_config(self.ca_cert_path.as_deref())?;
        config.alpn_protocols = vec![VELO_RPC_ALPN.to_vec()];
        let name = ServerName::try_from(host.clone()).map_err(unavailable)?;
        let addresses = tokio::net::lookup_host((host.as_str(), *port))
            .await
            .map_err(unavailable)?
            .filter(|a| !endpoint::is_loopback(host) || a.ip().is_loopback())
            .collect::<Vec<_>>();
        let tcp = TcpStream::connect(addresses.as_slice())
            .await
            .map_err(unavailable)?;
        let mut stream = TlsConnector::from(Arc::new(config))
            .connect(name, tcp)
            .await
            .map_err(unavailable)?;
        let session = stream.get_ref().1;
        if session.protocol_version() != Some(ProtocolVersion::TLSv1_3)
            || session.alpn_protocol() != Some(VELO_RPC_ALPN)
        {
            return Err(CommandError::new(
                "daemon_version_mismatch",
                "Gateway must negotiate TLS 1.3 and velo-rpc/v1",
            ));
        }
        write_frame(
            &mut stream,
            &RemoteHandshake {
                version: REMOTE_HANDSHAKE_VERSION,
                environment,
                wake_if_stopped,
                token: self.token.0.clone(),
                tenant_id: self.tenant_id.clone(),
                client_version: env!("CARGO_PKG_VERSION").into(),
            },
        )
        .await
        .map_err(unavailable)?;
        let ack: RemoteHandshakeAck = read_frame(&mut stream)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| unavailable(()))?;
        if ack.version != REMOTE_HANDSHAKE_VERSION {
            return Err(rejection(Some(Code::UnsupportedVersion)));
        }
        if !ack.ok || ack.error_code.is_some() {
            return Err(rejection(ack.error_code));
        }
        if matches!((&self.tenant_id,&ack.tenant_id),(Some(a),Some(b)) if a!=b) {
            return Err(rejection(Some(Code::TenantMismatch)));
        }
        Ok(stream)
    }
}
