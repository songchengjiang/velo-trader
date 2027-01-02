// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use std::{fmt, io};
use velo_command::protocol::Environment;

pub struct CredentialEnvelopeRef<'a>(pub &'a str);
impl fmt::Debug for CredentialEnvelopeRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialEnvelopeRef([redacted])")
    }
}

/// PR-11 can own the one-shot handoff handle here, scoped to a single launch.
pub struct PreparedSecretInjection;
pub trait SecretInjector: Send + Sync {
    fn prepare_injection(
        &self,
        tenant_id: &str,
        environment: Environment,
        envelope: Option<CredentialEnvelopeRef<'_>>,
    ) -> io::Result<PreparedSecretInjection>;
}
pub struct NoopSecretInjector;
impl SecretInjector for NoopSecretInjector {
    fn prepare_injection(
        &self,
        _: &str,
        _: Environment,
        envelope: Option<CredentialEnvelopeRef<'_>>,
    ) -> io::Result<PreparedSecretInjection> {
        if envelope.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "credential injection unavailable",
            ));
        }
        Ok(PreparedSecretInjection)
    }
}
