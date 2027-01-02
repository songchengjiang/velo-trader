// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use serde::{Deserialize, Serialize};
use std::{fmt, time::Duration};
use velo_command::protocol::Environment;
use zeroize::Zeroize;

pub const VELO_RPC_ALPN: &[u8] = b"velo-rpc/v1";
pub const REMOTE_HANDSHAKE_VERSION: u32 = 1;
pub const DEFAULT_REMOTE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteHandshake {
    pub version: u32,
    pub token: String,
    pub environment: Environment,
    pub wake_if_stopped: bool,
    pub client_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
}
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteInstanceState {
    Running,
    Woken,
    Stopped,
    Provisioning,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteHandshakeErrorCode {
    UnsupportedVersion,
    Unauthorized,
    TokenExpired,
    TenantMismatch,
    ForbiddenEnvironment,
    InstanceStopped,
    WakeTimeout,
    TooManySessions,
    RateLimited,
    MasterWalletForbidden,
    AgentWalletUnauthorized,
    AgentWalletExpired,
    CredentialInjectionFailed,
    GatewayUnavailable,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteHandshakeAck {
    pub version: u32,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_state: Option<RemoteInstanceState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<RemoteHandshakeErrorCode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl Drop for RemoteHandshake {
    fn drop(&mut self) {
        self.token.zeroize();
    }
}
impl fmt::Debug for RemoteHandshake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteHandshake")
            .field("environment", &self.environment)
            .field("version", &self.version)
            .field("token", &redact_token(&self.token))
            .finish_non_exhaustive()
    }
}

pub fn redact_token(token: &str) -> String {
    let token = token.trim();
    let len = token.chars().count();
    if len < 16 || token.chars().any(char::is_control) {
        return "***redacted***".into();
    }
    let start = if len >= 20 && token.starts_with("velo_pat_") {
        9
    } else if len >= 20 && token.starts_with("velo_") {
        5
    } else {
        4
    };
    format!(
        "{}...{}",
        token.chars().take(start).collect::<String>(),
        token.chars().skip(len - 4).collect::<String>()
    )
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(transparent)]
pub struct SecretToken(pub String);
impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&redact_token(&self.0))
    }
}
impl Drop for SecretToken {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}
impl SecretToken {
    pub fn validate(&self) -> Result<(), velo_command::protocol::CommandError> {
        if self.0.is_empty() || self.0.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(crate::invalid(
                "Expected a nonempty token without whitespace or control characters",
            ));
        }
        Ok(())
    }
}

impl RemoteHandshakeErrorCode {
    /// Use the same fixed guidance on either side of the trust boundary.
    pub fn credential_guidance(self) -> Option<String> {
        use crate::agent_wallet::AgentWalletError;
        Some(match self {
            Self::MasterWalletForbidden => AgentWalletError::MasterWalletForbidden.to_string(),
            Self::AgentWalletUnauthorized => AgentWalletError::Unauthorized.to_string(),
            Self::AgentWalletExpired => AgentWalletError::Expired.to_string(),
            Self::CredentialInjectionFailed => {
                "Check the remote credential envelope and key configuration".into()
            }
            _ => return None,
        })
    }
}
