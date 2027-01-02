// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    fmt, io,
    net::SocketAddr,
    path::PathBuf,
};
use velo_command::protocol::Environment;

pub(crate) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
pub(crate) fn loopback_only() -> bool {
    matches!(
        std::env::var("VELO_CI_LOOPBACK_ONLY").as_deref(),
        Ok("1" | "true")
    )
}

pub fn valid_tenant_id(id: &str) -> bool {
    (3..=48).contains(&id.len())
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|b| matches!(b,b'a'..=b'z'|b'0'..=b'9'|b'_'|b'-'))
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
    pub schema_version: u32,
    pub listen_addr: SocketAddr,
    #[serde(default = "metrics_default")]
    pub metrics_addr: Option<SocketAddr>,
    pub tls: TlsConfigSource,
    #[serde(default)]
    pub limits: GatewayLimitsConfig,
    #[serde(default)]
    pub idle_policy: IdlePolicyConfig,
    pub runtime: SandboxRuntimeConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secrets: Option<GatewaySecretsConfig>,
    pub tenants: Vec<TenantRecord>,
}
/// Maps opaque tenant references to per-environment ciphertext. The
/// standalone local provider reads the 32-byte KEK from a separate pipe.
#[derive(Clone, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GatewaySecretsConfig {
    pub kek_id: String,
    pub envelopes: BTreeMap<String, BTreeMap<String, crate::kms::EncryptedCredentialEnvelope>>,
}
impl fmt::Debug for GatewaySecretsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GatewaySecretsConfig([redacted])")
    }
}
fn metrics_default() -> Option<SocketAddr> {
    Some(([127, 0, 0, 1], 9464).into())
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TlsConfigSource {
    PemFiles {
        cert_path: PathBuf,
        key_path: PathBuf,
    },
    LoopbackSelfSigned,
}
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct GatewayLimitsConfig {
    pub default_max_sessions_per_env: usize,
    pub handshake_timeout_ms: u64,
    pub wake_timeout_ms: u64,
    pub shutdown_timeout_ms: u64,
}
impl Default for GatewayLimitsConfig {
    fn default() -> Self {
        Self {
            default_max_sessions_per_env: 4,
            handshake_timeout_ms: 3000,
            wake_timeout_ms: 5000,
            shutdown_timeout_ms: 5000,
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct IdlePolicyConfig {
    pub paper_or_readonly_idle_ms: u64,
    pub live_idle_ms: u64,
    pub reaper_interval_ms: u64,
}
impl Default for IdlePolicyConfig {
    fn default() -> Self {
        Self {
            paper_or_readonly_idle_ms: 1_800_000,
            live_idle_ms: 7_200_000,
            reaper_interval_ms: 15_000,
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SandboxRuntimeConfig {
    RootlessContainer(RootlessConfig),
    LocalProcess(LocalConfig),
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RootlessConfig {
    #[serde(default = "podman")]
    pub engine_bin: PathBuf,
    pub image: String,
    #[serde(default = "runtime_dir")]
    pub runtime_dir: PathBuf,
    #[serde(default = "data_dir")]
    pub data_dir: PathBuf,
    pub container_uid: u32,
    pub container_gid: u32,
    pub network_mode: String,
    #[serde(default = "memory")]
    pub memory_max_mib: u32,
    #[serde(default = "cpu")]
    pub cpu_quota_pct: u32,
    #[serde(default = "pids")]
    pub pids_max: u32,
    #[serde(default)]
    pub extra_velod_args: Vec<String>,
}
fn podman() -> PathBuf {
    "podman".into()
}
fn runtime_dir() -> PathBuf {
    "/run/velo-tenants".into()
}
fn data_dir() -> PathBuf {
    "/var/lib/velo-tenants".into()
}
fn memory() -> u32 {
    384
}
fn cpu() -> u32 {
    100
}
fn pids() -> u32 {
    64
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct LocalConfig {
    pub velod_bin: PathBuf,
    pub sandbox_root: PathBuf,
    pub offline: bool,
    #[serde(default)]
    pub extra_env: BTreeMap<String, String>,
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TenantStatus {
    #[default]
    Active,
    Suspended,
    Disabled,
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TenantRecord {
    pub tenant_id: String,
    pub token_sha256: String,
    #[serde(default)]
    pub status: TenantStatus,
    // Environment has no Ord. Validate uniqueness before creating the slots.
    pub allowed_environments: Vec<Environment>,
    #[serde(default)]
    pub live_environments: Vec<Environment>,
    pub max_sessions_per_env: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_envelope_ref: Option<String>,
}
impl fmt::Debug for TenantRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantRecord")
            .field("tenant_id", &self.tenant_id)
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

fn unique(envs: &[Environment]) -> bool {
    envs.len() <= 3 && envs.iter().enumerate().all(|(i, e)| !envs[..i].contains(e))
}

impl GatewayConfig {
    pub fn validate(&self) -> io::Result<()> {
        let l = &self.limits;
        let idle = &self.idle_policy;
        if self.schema_version != 1
            || self.tenants.is_empty()
            || !(1..=64).contains(&l.default_max_sessions_per_env)
            || [
                l.handshake_timeout_ms,
                l.wake_timeout_ms,
                l.shutdown_timeout_ms,
                idle.live_idle_ms,
                idle.paper_or_readonly_idle_ms,
                idle.reaper_interval_ms,
            ]
            .contains(&0)
        {
            return Err(invalid("invalid schema, tenants, session limit or timeout"));
        }
        if loopback_only()
            && (!self.listen_addr.ip().is_loopback()
                || self
                    .metrics_addr
                    .is_some_and(|addr| !addr.ip().is_loopback()))
        {
            return Err(invalid("CI requires loopback listeners"));
        }
        if self.metrics_addr.is_some_and(|addr| match addr.ip() {
            std::net::IpAddr::V4(ip) => !ip.is_loopback() && !ip.is_private(),
            std::net::IpAddr::V6(ip) => !ip.is_loopback() && !ip.is_unique_local(),
        }) {
            return Err(invalid("metrics require a local or private address"));
        }
        match &self.tls {
            TlsConfigSource::LoopbackSelfSigned
                if !self.listen_addr.ip().is_loopback() || !(loopback_only() || cfg!(test)) =>
            {
                return Err(invalid("ephemeral certificates require loopback test mode"));
            }
            TlsConfigSource::PemFiles {
                cert_path,
                key_path,
            } if cert_path.as_os_str().is_empty()
                || key_path.as_os_str().is_empty()
                || cert_path == key_path =>
            {
                return Err(invalid("invalid TLS file paths"));
            }
            _ => {}
        }
        match &self.runtime {
            SandboxRuntimeConfig::LocalProcess(cfg) => {
                if !self.listen_addr.ip().is_loopback() {
                    return Err(invalid("local process testing requires loopback"));
                }
                cfg.validate()?;
            }
            SandboxRuntimeConfig::RootlessContainer(cfg) => cfg.validate()?,
        }
        let mut ids = HashSet::new();
        let mut hashes = HashSet::new();
        for t in &self.tenants {
            if !valid_tenant_id(&t.tenant_id)
                || !ids.insert(&t.tenant_id)
                || t.token_sha256.len() != 64
                || !t
                    .token_sha256
                    .bytes()
                    .all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
                || !hashes.insert(&t.token_sha256)
            {
                return Err(invalid("invalid or duplicate tenant identifier or digest"));
            }
            if t.allowed_environments.is_empty()
                || !unique(&t.allowed_environments)
                || t.allowed_environments.contains(&Environment::Backtest)
                || !unique(&t.live_environments)
                || t.live_environments.iter().any(|e| {
                    !matches!(e, Environment::Testnet | Environment::Mainnet)
                        || !t.allowed_environments.contains(e)
                })
                || t.max_sessions_per_env
                    .is_some_and(|n| !(1..=64).contains(&n))
                || (!t.live_environments.is_empty()
                    && matches!(&self.runtime,SandboxRuntimeConfig::LocalProcess(cfg) if cfg.offline))
            {
                return Err(invalid("invalid environment or session policy"));
            }
        }
        Ok(())
    }
}
