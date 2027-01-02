// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use std::{fmt, io};
use velo_command::protocol::Environment;

pub struct CredentialEnvelopeRef<'a>(pub &'a str);
impl fmt::Debug for CredentialEnvelopeRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialEnvelopeRef([redacted])")
    }
}

use crate::{
    config::{GatewaySecretsConfig, SandboxRuntimeConfig},
    kms::{KmsKeyProvider, open_credential_envelope},
};
use std::{io::Write, pin::Pin, sync::Arc};
use velo_remote::{
    RemoteHandshakeErrorCode as Code,
    agent_wallet::{AgentWalletError, ExtraAgentsVerifier, HyperliquidInfoExtraAgentsVerifier},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SecretInjectionError {
    #[error("Master wallet forbidden")]
    MasterWalletForbidden,
    #[error("Agent not authorized")]
    AgentWalletUnauthorized,
    #[error("Agent expired")]
    AgentWalletExpired,
    #[error("Credential envelope unavailable")]
    EnvelopeTamperedOrMissing,
    #[error("Authorization service unavailable")]
    VerifierUnavailable,
}
impl From<AgentWalletError> for SecretInjectionError {
    fn from(e: AgentWalletError) -> Self {
        match e {
            AgentWalletError::MasterWalletForbidden => Self::MasterWalletForbidden,
            AgentWalletError::Unauthorized => Self::AgentWalletUnauthorized,
            AgentWalletError::Expired => Self::AgentWalletExpired,
            AgentWalletError::Unavailable => Self::VerifierUnavailable,
            AgentWalletError::Invalid => Self::EnvelopeTamperedOrMissing,
        }
    }
}
impl SecretInjectionError {
    pub(crate) fn code(self) -> Code {
        match self {
            Self::MasterWalletForbidden => Code::MasterWalletForbidden,
            Self::AgentWalletUnauthorized => Code::AgentWalletUnauthorized,
            Self::AgentWalletExpired => Code::AgentWalletExpired,
            Self::EnvelopeTamperedOrMissing => Code::CredentialInjectionFailed,
            Self::VerifierUnavailable => Code::GatewayUnavailable,
        }
    }
}

#[derive(Default)]
pub struct PreparedSecretInjection {
    #[cfg(unix)]
    fd: Option<std::os::fd::OwnedFd>,
    #[cfg(windows)]
    reader: Option<io::PipeReader>,
}
impl PreparedSecretInjection {
    fn prepare(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() >= 512 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(target_os = "linux")]
        {
            use std::{
                io::Seek,
                os::fd::{AsRawFd, FromRawFd},
            };
            // SAFETY: the name is NUL terminated and the returned fd is owned.
            let fd = unsafe {
                libc::memfd_create(
                    c"velo-cred".as_ptr(),
                    libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
                )
            };
            if fd >= 0 {
                let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
                file.write_all(bytes)?;
                file.rewind()?;
                let seals = libc::F_SEAL_SEAL
                    | libc::F_SEAL_SHRINK
                    | libc::F_SEAL_GROW
                    | libc::F_SEAL_WRITE;
                // SAFETY: file is still owned and the third argument is a seal mask.
                if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, seals) } < 0 {
                    return Err(io::Error::last_os_error());
                }
                return Ok(Self {
                    fd: Some(file.into()),
                });
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ENOSYS) {
                return Err(err);
            }
        }
        let (reader, mut writer) = io::pipe()?;
        writer.write_all(bytes)?;
        drop(writer);
        Ok(Self {
            #[cfg(unix)]
            fd: Some(reader.into()),
            #[cfg(windows)]
            reader: Some(reader),
        })
    }

    /// The command owns the read handle until spawn returns, including on failure.
    pub(crate) fn spawn(
        self,
        mut cmd: tokio::process::Command,
        live: bool,
    ) -> io::Result<tokio::process::Child> {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            if self.fd.is_some() != live {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            if let Some(fd) = self.fd {
                // SAFETY: the closure owns fd, and only async-signal-safe operations
                // run between fork and exec. dup2 clears CLOEXEC unless src == dst.
                unsafe {
                    cmd.pre_exec(move || {
                        let src = fd.as_raw_fd();
                        let result = if src == 3 {
                            libc::fcntl(3, libc::F_SETFD, 0)
                        } else {
                            libc::dup2(src, 3)
                        };
                        if result < 0 {
                            return Err(io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
            }
        }
        #[cfg(windows)]
        {
            if self.reader.is_some() != live {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            if let Some(reader) = self.reader {
                cmd.stdin(std::process::Stdio::from(reader));
            }
        }
        cmd.spawn()
    }
}

pub type Injection<'a> = Pin<
    Box<dyn Future<Output = Result<PreparedSecretInjection, SecretInjectionError>> + Send + 'a>,
>;
pub trait SecretInjector: Send + Sync {
    fn prepare_injection<'a>(
        &'a self,
        tenant: &'a str,
        environment: Environment,
        live: bool,
        envelope: Option<CredentialEnvelopeRef<'a>>,
    ) -> Injection<'a>;
}
pub struct NoopSecretInjector;
impl SecretInjector for NoopSecretInjector {
    fn prepare_injection<'a>(
        &'a self,
        _: &'a str,
        _: Environment,
        live: bool,
        _: Option<CredentialEnvelopeRef<'a>>,
    ) -> Injection<'a> {
        Box::pin(async move {
            if live {
                return Err(SecretInjectionError::EnvelopeTamperedOrMissing);
            }
            Ok(PreparedSecretInjection::default())
        })
    }
}

pub struct KmsEnvelopeSecretInjector {
    kms: Arc<dyn KmsKeyProvider>,
    config: GatewaySecretsConfig,
    testnet_url: Option<String>,
}
impl KmsEnvelopeSecretInjector {
    pub fn new(
        kms: Arc<dyn KmsKeyProvider>,
        config: GatewaySecretsConfig,
        runtime: &SandboxRuntimeConfig,
    ) -> Self {
        let testnet_url = match runtime {
            SandboxRuntimeConfig::LocalProcess(cfg) => cfg
                .extra_env
                .get("VELO_TESTNET_HTTP_URL")
                .map(|url| format!("{}/info", url.trim_end_matches('/'))),
            _ => None,
        };
        Self {
            kms,
            config,
            testnet_url,
        }
    }
}
impl SecretInjector for KmsEnvelopeSecretInjector {
    fn prepare_injection<'a>(
        &'a self,
        tenant: &'a str,
        environment: Environment,
        live: bool,
        envelope: Option<CredentialEnvelopeRef<'a>>,
    ) -> Injection<'a> {
        Box::pin(async move {
            use SecretInjectionError::EnvelopeTamperedOrMissing as Invalid;
            if !live {
                return Ok(PreparedSecretInjection::default());
            }
            let envelope = envelope
                .and_then(|r| self.config.envelopes.get(r.0))
                .and_then(|envs| envs.get(environment.as_str()))
                .filter(|e| e.kek_id == self.config.kek_id)
                .ok_or(Invalid)?;
            let (payload, pair) =
                open_credential_envelope(self.kms.as_ref(), tenant, environment, envelope)?;
            let info_url = if environment == Environment::Testnet {
                self.testnet_url.as_deref()
            } else {
                None
            };
            HyperliquidInfoExtraAgentsVerifier {
                environment,
                info_url,
            }
            .verify(pair)
            .await?;
            let bytes = payload.encode()?;
            drop(payload);
            PreparedSecretInjection::prepare(&bytes).map_err(|_| Invalid)
        })
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn sealed_memfd_is_immutable() {
    use std::os::fd::AsRawFd;
    let prepared = PreparedSecretInjection::prepare(b"sealed").unwrap();
    let fd = prepared.fd.as_ref().unwrap().as_raw_fd();
    // SAFETY: fd remains owned throughout the checks, buffer is valid.
    unsafe {
        let seals = libc::fcntl(fd, libc::F_GET_SEALS);
        assert_eq!(
            seals,
            libc::F_SEAL_WRITE | libc::F_SEAL_GROW | libc::F_SEAL_SHRINK | libc::F_SEAL_SEAL
        );
        assert_eq!(libc::write(fd, b"x".as_ptr().cast(), 1), -1);
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));
    }
}
