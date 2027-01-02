// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Profile and credential transactions. Never hold a file lock during device authorization.
use crate::{RemoteClientConfig, RemoteEndpoint, SecretToken, invalid, redact_token};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use velo_command::{
    data_dir::{ensure_private_dir, open_private_read_write, read_private_file, velo_data_dir},
    protocol::{CommandError, Environment},
};
use zeroize::{Zeroize, Zeroizing};

pub const PROFILES_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_LOCAL_PROFILE: &str = "local-dev";
pub const DEFAULT_CLOUD_PROFILE: &str = "cloud-default";
pub const DEFAULT_CLOUD_RPC_ENDPOINT: &str = "tls://api.velod.ai:443";
pub const DEFAULT_CLOUD_AUTH_ENDPOINT: &str = "https://auth.velod.ai";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProfilesConfig {
    pub schema_version: u32,
    pub active_profile: String,
    #[serde(default)]
    pub profiles: BTreeMap<String, ProfileDefinition>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ProfileDefinition {
    Local,
    Remote {
        endpoint: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_endpoint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_ref: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ca_cert_path: Option<PathBuf>,
    },
}

pub const CREDENTIALS_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct CredentialsFile {
    pub schema_version: u32,
    #[serde(default)]
    pub credentials: BTreeMap<String, StoredCredential>,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct StoredCredential {
    pub token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
}

impl fmt::Debug for StoredCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredCredential")
            .field("token", &redact_token(&self.token))
            .finish_non_exhaustive()
    }
}
impl Drop for StoredCredential {
    fn drop(&mut self) {
        self.token.zeroize();
    }
}
impl Default for ProfilesConfig {
    fn default() -> Self {
        Self {
            schema_version: PROFILES_SCHEMA_VERSION,
            active_profile: DEFAULT_LOCAL_PROFILE.into(),
            profiles: BTreeMap::from([(DEFAULT_LOCAL_PROFILE.into(), ProfileDefinition::Local)]),
        }
    }
}
impl Default for CredentialsFile {
    fn default() -> Self {
        Self {
            schema_version: CREDENTIALS_SCHEMA_VERSION,
            credentials: BTreeMap::new(),
        }
    }
}
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub fn env_token() -> Option<SecretToken> {
    std::env::var("VELO_CLOUD_TOKEN")
        .ok()
        .filter(|s| !s.is_empty())
        .map(SecretToken)
}
pub fn check_name(name: &str) -> Result<(), CommandError> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(invalid(
            "Profile names require 1–64 letters, digits, dots, hyphens or underscores",
        ));
    }
    Ok(())
}
fn missing() -> CommandError {
    CommandError::new(
        "remote_profile_not_configured",
        "Unknown profile. Use velo profile ls or velo auth login",
    )
}
fn config_error(_: io::Error) -> CommandError {
    invalid(
        "Cannot access profile configuration. Check ownership and private permissions (0600 on Unix)",
    )
}

fn load<T: DeserializeOwned + Default>(path: &Path) -> Result<T, CommandError> {
    let file = match read_private_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(T::default()),
        result => result.map_err(config_error)?,
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if path.ends_with("credentials.json")
            && file.metadata().map_err(config_error)?.mode() & 0o077 != 0
        {
            return Err(invalid(
                "Set credentials.json permissions to 0600 before use",
            ));
        }
    }
    let mut bytes = Zeroizing::new(Vec::new());
    file.take(4 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(config_error)?;
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(invalid("Configuration file too large"));
    }
    serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid profile or credential file"))
}

fn write_private(dir: &Path, name: &str, value: &impl Serialize) -> io::Result<()> {
    let bytes = Zeroizing::new(serde_json::to_vec_pretty(value)?);
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut temp = tempfile::Builder::new().make_in(dir, |path| {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // GENERIC_WRITE | WRITE_DAC. No other handle may open it before the DACL is installed.
            opts.access_mode(0x4004_0000).share_mode(0);
        }
        opts.open(path)
    })?;
    #[cfg(windows)]
    crate::windows::protect(temp.as_file())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    let (file, path) = temp.into_parts();
    drop(file);
    path.persist(dir.join(name)).map_err(|e| e.error)?;
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub struct ProfileStore {
    dir: PathBuf,
    lock: Option<File>,
    pub config: ProfilesConfig,
}
impl ProfileStore {
    pub fn open(writable: bool) -> Result<Self, CommandError> {
        Self::at(velo_data_dir().map_err(config_error)?, writable)
    }
    fn at(root: PathBuf, writable: bool) -> Result<Self, CommandError> {
        let dir = root.join("config");
        if !writable && let Err(e) = fs::symlink_metadata(dir.join("profiles.json")) {
            if e.kind() == io::ErrorKind::NotFound {
                return Ok(Self {
                    dir,
                    lock: None,
                    config: ProfilesConfig::default(),
                });
            }
            return Err(config_error(e));
        }
        ensure_private_dir(&root).map_err(config_error)?;
        ensure_private_dir(&dir).map_err(config_error)?;
        let lock = open_private_read_write(&dir.join(".config.lock")).map_err(config_error)?;
        lock.lock().map_err(config_error)?;
        let mut config: ProfilesConfig = load(&dir.join("profiles.json"))?;
        let local = config
            .profiles
            .entry(DEFAULT_LOCAL_PROFILE.into())
            .or_insert(ProfileDefinition::Local);
        if !matches!(local, ProfileDefinition::Local)
            || config.schema_version != PROFILES_SCHEMA_VERSION
        {
            return Err(invalid(
                "Invalid profile schema or reserved local-dev profile",
            ));
        }
        for (name, definition) in &config.profiles {
            check_name(name)?;
            if let ProfileDefinition::Remote { endpoint, .. } = definition {
                endpoint.parse::<RemoteEndpoint>()?;
            }
        }
        if !config.profiles.contains_key(&config.active_profile) {
            return Err(missing());
        }
        Ok(Self {
            dir,
            lock: Some(lock),
            config,
        })
    }

    pub fn credentials(&self) -> Result<CredentialsFile, CommandError> {
        if self.lock.is_none() {
            return Ok(CredentialsFile::default());
        }
        let file: CredentialsFile = load(&self.dir.join("credentials.json"))?;
        if file.schema_version != CREDENTIALS_SCHEMA_VERSION {
            return Err(invalid("Unsupported credentials schema"));
        }
        Ok(file)
    }
    pub fn get(&self, name: &str) -> Result<&ProfileDefinition, CommandError> {
        self.config.profiles.get(name).ok_or_else(missing)
    }
    pub fn activate(&mut self, name: &str) -> Result<(), CommandError> {
        self.get(name)?;
        self.config.active_profile = name.to_owned();
        write_private(&self.dir, "profiles.json", &self.config).map_err(config_error)
    }
    pub fn login(
        &mut self,
        name: &str,
        profile: ProfileDefinition,
        token: SecretToken,
        expires_at_ms: Option<u64>,
        activate: bool,
    ) -> Result<(), CommandError> {
        check_name(name)?;
        token.validate()?;
        let ProfileDefinition::Remote {
            endpoint,
            tenant_id,
            ..
        } = &profile
        else {
            return Err(invalid("Expected a remote profile"));
        };
        if name == DEFAULT_LOCAL_PROFILE {
            return Err(invalid("local-dev is reserved"));
        }
        endpoint.parse::<RemoteEndpoint>()?;
        let mut file = self.credentials()?;
        file.credentials.insert(
            name.into(),
            StoredCredential {
                token: token.0.clone(),
                tenant_id: tenant_id.clone(),
                endpoint: Some(endpoint.clone()),
                updated_at_ms: now_ms(),
                expires_at_ms,
            },
        );
        self.config.profiles.insert(name.into(), profile);
        if activate {
            self.config.active_profile = name.into();
        }
        write_private(&self.dir, "credentials.json", &file).map_err(config_error)?;
        write_private(&self.dir, "profiles.json", &self.config).map_err(config_error)
    }
    pub fn logout(&self, name: Option<&str>) -> Result<bool, CommandError> {
        let mut file = self.credentials()?;
        let count = file.credentials.len();
        if let Some(name) = name {
            self.get(name)?;
            file.credentials.remove(name);
        } else {
            file.credentials.clear();
        }
        let changed = file.credentials.len() != count;
        if changed {
            write_private(&self.dir, "credentials.json", &file).map_err(config_error)?
        }
        Ok(changed)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Local,
    Cloud,
}
#[derive(Clone, Debug)]
pub enum ResolvedRoute {
    Local,
    Remote(RemoteClientConfig),
}

pub fn resolve_route(
    environment: Environment,
    target: Option<Target>,
    profile: Option<&str>,
) -> Result<ResolvedRoute, CommandError> {
    if environment == Environment::Backtest || target == Some(Target::Local) {
        return Ok(ResolvedRoute::Local);
    }
    let store = ProfileStore::open(false)?;
    let mut name = profile.unwrap_or(&store.config.active_profile);
    if matches!(store.get(name)?, ProfileDefinition::Local) && target == Some(Target::Cloud) {
        name = if matches!(
            store.get(&store.config.active_profile)?,
            ProfileDefinition::Remote { .. }
        ) {
            &store.config.active_profile
        } else {
            DEFAULT_CLOUD_PROFILE
        };
    }
    let ProfileDefinition::Remote {
        endpoint,
        tenant_id,
        ca_cert_path,
        ..
    } = store.get(name)?
    else {
        return Ok(ResolvedRoute::Local);
    };
    let token = if let Some(token) = env_token() {
        token
    } else {
        let credentials = store.credentials()?;
        let stored = credentials.credentials.get(name).ok_or_else(|| {
            CommandError::new(
                "remote_auth_required",
                "Run velo auth login for this profile",
            )
        })?;
        if stored.expires_at_ms.is_some_and(|t| t <= now_ms()) {
            return Err(CommandError::new(
                "remote_auth_expired",
                "Remote credential expired. Run velo auth login",
            ));
        }
        // Never send a saved credential to a different endpoint after a profile edit or partial update.
        if stored.endpoint.as_ref() != Some(endpoint) || &stored.tenant_id != tenant_id {
            return Err(CommandError::new(
                "remote_auth_failed",
                "Profile endpoint or tenant changed. Run velo auth login",
            ));
        }
        SecretToken(stored.token.clone())
    };
    token.validate()?;
    Ok(ResolvedRoute::Remote(RemoteClientConfig {
        endpoint: endpoint.parse()?,
        tenant_id: tenant_id.clone(),
        token,
        ca_cert_path: ca_cert_path.clone(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{REMOTE_HANDSHAKE_VERSION, RemoteHandshake};

    fn remote() -> ProfileDefinition {
        ProfileDefinition::Remote {
            endpoint: "tls://localhost".into(),
            auth_endpoint: None,
            tenant_id: None,
            token_ref: None,
            ca_cert_path: None,
        }
    }
    #[test]
    fn private_credentials_and_profile_lifecycle() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let open = |write| ProfileStore::at(root.into(), write).unwrap();
        assert_eq!(open(false).config, ProfilesConfig::default());
        assert!(!root.join("config").exists());
        std::fs::create_dir(root.join("config")).unwrap();
        assert_eq!(open(false).config, ProfilesConfig::default());
        assert!(!root.join("config/.config.lock").exists());
        let token = crate::tests::random_token();
        let mut store = open(true);
        assert!(
            store
                .login(
                    DEFAULT_LOCAL_PROFILE,
                    remote(),
                    SecretToken(token.clone()),
                    None,
                    true
                )
                .is_err()
        );
        store
            .login("test", remote(), SecretToken(token.clone()), None, false)
            .unwrap();
        assert_eq!(store.config.active_profile, DEFAULT_LOCAL_PROFILE);
        store.activate("test").unwrap();
        drop(store);
        let store = open(false);
        assert_eq!(store.config.active_profile, "test");
        assert!(
            !fs::read_to_string(root.join("config/profiles.json"))
                .unwrap()
                .contains(&token)
        );
        let file = store.credentials().unwrap();
        assert!(file.credentials["test"].token == token);
        let req = RemoteHandshake {
            token: token.clone(),
            version: REMOTE_HANDSHAKE_VERSION,
            environment: Environment::Paper,
            wake_if_stopped: false,
            client_version: "test".into(),
            tenant_id: None,
        };
        for text in [
            format!("{file:?}"),
            format!("{:?}", file.credentials["test"]),
            format!("{req:?}"),
            format!("{:?}", SecretToken(token.clone())),
        ] {
            assert!(!text.contains(&token));
            assert!(text.contains(&redact_token(&token)))
        }
        let path = root.join("config/credentials.json");
        #[cfg(windows)]
        crate::windows::assert_private(&File::open(&path).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
            assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(store.credentials().is_err());
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            let saved = path.with_extension("save");
            fs::rename(&path, &saved).unwrap();
            symlink(&saved, &path).unwrap();
            assert!(store.credentials().is_err());
            fs::remove_file(&path).unwrap();
            fs::rename(saved, &path).unwrap();
        }
        assert!(store.logout(Some("test")).unwrap());
        assert!(!store.logout(None).unwrap());
        assert!(store.credentials().unwrap().credentials.is_empty());
    }

    #[test]
    fn redact_by_char_not_byte() {
        assert_eq!(redact_token(" tiny "), "***redacted***");
        assert_eq!(redact_token(" 12345678abcdefgh "), "1234...efgh");
        assert_eq!(
            redact_token(&format!("velo_{}done", "測".repeat(14))),
            "velo_...done"
        );
        assert_eq!(
            redact_token(&format!("velo_pat_{}done", "測".repeat(14))),
            "velo_pat_...done"
        );
    }
    #[test]
    fn concurrent_updates_do_not_lose_logins() {
        let root = tempfile::tempdir().unwrap();
        std::thread::scope(|scope| {
            for i in 0..4 {
                let path = root.path().to_owned();
                scope.spawn(move || {
                    ProfileStore::at(path, true)
                        .unwrap()
                        .login(
                            &format!("cloud-{i}"),
                            remote(),
                            SecretToken(crate::tests::random_token()),
                            None,
                            false,
                        )
                        .unwrap();
                });
            }
        });
        let store = ProfileStore::at(root.path().into(), false).unwrap();
        assert_eq!(store.config.profiles.len(), 5);
        assert_eq!(store.credentials().unwrap().credentials.len(), 4);
    }
}
