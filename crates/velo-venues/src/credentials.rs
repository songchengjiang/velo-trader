//! Per-`(Venue, VenueEnvironment, AccountProfile)` credential isolation and loading.

use std::{
    collections::HashMap,
    env, fmt, fs, io,
    io::Read,
    path::{Path, PathBuf},
};

use nautilus_hyperliquid::common::consts::HYPERLIQUID_VENUE;
use nautilus_model::identifiers::Venue;

use crate::error::{VenueError, VenueResult};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum VenueEnvironment {
    Paper,
    Testnet,
    Mainnet,
}

impl VenueEnvironment {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Paper => "paper",
            Self::Testnet => "testnet",
            Self::Mainnet => "mainnet",
        }
    }
}

impl fmt::Display for VenueEnvironment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AccountProfile(String);

impl AccountProfile {
    pub const DEFAULT_NAME: &'static str = "default";
    #[must_use]
    pub fn default_profile() -> Self {
        Self(Self::DEFAULT_NAME.to_owned())
    }
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for AccountProfile {
    fn default() -> Self {
        Self::default_profile()
    }
}

#[derive(Clone)]
pub struct VenueCredentials {
    pub api_secret: String,
    pub account_address: Option<String>,
    pub vault_address: Option<String>,
    pub api_key: Option<String>,
}

impl fmt::Debug for VenueCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VenueCredentials")
            .field("api_secret", &"<redacted>")
            .field("account_address", &self.account_address)
            .field("vault_address", &self.vault_address)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

type CredentialKey = (Venue, VenueEnvironment, AccountProfile);

#[derive(Clone, Debug, Default)]
pub struct CredentialsStore {
    base_dir: Option<PathBuf>,
    overrides: HashMap<CredentialKey, VenueCredentials>,
}

impl CredentialsStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    pub fn with_base_dir(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: Some(base_dir.into()),
            overrides: HashMap::new(),
        }
    }
    pub fn insert(
        &mut self,
        venue: Venue,
        environment: VenueEnvironment,
        profile: AccountProfile,
        credentials: VenueCredentials,
    ) {
        self.overrides
            .insert((venue, environment, profile), credentials);
    }

    pub fn load(
        &self,
        venue: Venue,
        environment: VenueEnvironment,
        profile: &AccountProfile,
    ) -> VenueResult<VenueCredentials> {
        if let Some(creds) = self
            .overrides
            .get(&(venue, environment, profile.clone()))
            .cloned()
        {
            return Ok(creds);
        }
        if venue == *HYPERLIQUID_VENUE {
            return self.load_hyperliquid(environment);
        }
        Err(VenueError::Credentials {
            venue,
            message: format!(
                "No credentials registered for {venue} ({environment}, profile={})",
                profile.as_str()
            ),
        })
    }

    fn load_hyperliquid(&self, environment: VenueEnvironment) -> VenueResult<VenueCredentials> {
        let cred_err = |msg: String| VenueError::Credentials {
            venue: *HYPERLIQUID_VENUE,
            message: msg,
        };
        let (file_name, key_name, account_name, vault_name) = match environment {
            VenueEnvironment::Mainnet => (
                ".env.mainnet",
                "HYPERLIQUID_PK",
                "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS",
                "HYPERLIQUID_VAULT",
            ),
            VenueEnvironment::Testnet => (
                ".env",
                "HYPERLIQUID_TESTNET_PK",
                "HYPERLIQUID_ACCOUNT_ADDRESS",
                "HYPERLIQUID_TESTNET_VAULT",
            ),
            VenueEnvironment::Paper => {
                return Err(cred_err(
                    "Paper environment does not use live exchange credentials".to_owned(),
                ));
            }
        };
        let pk_env = environment_value(key_name).map_err(|e| cred_err(e.to_string()))?;
        let acct_env = environment_value(account_name).map_err(|e| cred_err(e.to_string()))?;
        let vault_env = environment_value(vault_name).map_err(|e| cred_err(e.to_string()))?;
        let file = if pk_env.is_none() || acct_env.is_none() || vault_env.is_none() {
            let path = self
                .base_dir
                .as_ref()
                .map_or_else(|| Path::new(file_name).to_path_buf(), |d| d.join(file_name));
            read_private_credentials_file(&path)
                .map_err(|e| cred_err(format!("Could not read {file_name}: {e}")))?
                .unwrap_or_default()
        } else {
            String::new()
        };
        let api_secret = required_value(key_name, pk_env, file_name, &file)
            .map_err(|e| cred_err(e.to_string()))?;
        validate_evm_private_key(key_name, &api_secret).map_err(cred_err)?;
        let account_address = required_value(account_name, acct_env, file_name, &file)
            .map_err(|e| cred_err(e.to_string()))?;
        validate_evm_address(account_name, &account_address).map_err(cred_err)?;
        let vault_address = optional_value(vault_name, vault_env, &file);
        if let Some(ref vault) = vault_address {
            validate_evm_address(vault_name, vault).map_err(cred_err)?;
        }
        Ok(VenueCredentials {
            api_secret,
            account_address: Some(account_address),
            vault_address,
            api_key: None,
        })
    }
}

fn read_private_credentials_file(path: &Path) -> io::Result<Option<String>> {
    let symlink = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "credentials must not be a symlink",
        )
    };
    let check_type = |meta: &fs::Metadata| {
        if meta.is_symlink() {
            return Err(symlink());
        }
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "credentials must be a regular file",
            ));
        }
        Ok(())
    };
    match fs::symlink_metadata(path) {
        Ok(meta) => check_type(&meta)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    }
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // A FIFO swapped in after the path check must not block startup.
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let mut file = match options.open(path) {
        #[cfg(unix)]
        Err(e) if e.raw_os_error() == Some(libc::ELOOP) => return Err(symlink()),
        result => result?,
    };
    let meta = file.metadata()?;
    check_type(&meta)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // SAFETY: geteuid has no arguments or preconditions.
        if meta.uid() != unsafe { libc::geteuid() } {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "credentials must be owned by the current user",
            ));
        }
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "credentials must be private (use chmod 600)",
            ));
        }
    }
    let mut content = String::new();
    file.read_to_string(&mut content)?;
    Ok(Some(content))
}

fn optional_value(name: &str, inherited: Option<String>, file: &str) -> Option<String> {
    inherited
        .as_deref()
        .or_else(|| {
            file.trim_start_matches('\u{feff}')
                .lines()
                .rev()
                .filter_map(|l| l.split_once('='))
                .find_map(|(k, v)| (k.trim() == name).then_some(v))
        })
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
}

fn validate_evm_private_key(name: &str, value: &str) -> Result<(), String> {
    let hex = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value);
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "Invalid {name}: expected a 32-byte hex private key"
        ));
    }
    Ok(())
}

fn validate_evm_address(name: &str, value: &str) -> Result<(), String> {
    let Some(hex) = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
    else {
        return Err(format!(
            "Invalid {name}: expected a 0x-prefixed 20-byte hex address"
        ));
    };
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "Invalid {name}: expected a 0x-prefixed 20-byte hex address"
        ));
    }
    Ok(())
}

fn environment_value(name: &str) -> io::Result<Option<String>> {
    match env::var(name) {
        Ok(v) => Ok(Some(v)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Invalid {name} in process environment"),
        )),
    }
}

fn required_value(
    name: &str,
    inherited: Option<String>,
    path: &str,
    file: &str,
) -> io::Result<String> {
    inherited
        .as_deref()
        .or_else(|| {
            file.trim_start_matches('\u{feff}')
                .lines()
                .rev()
                .filter_map(|l| l.split_once('='))
                .find_map(|(k, v)| (k.trim() == name).then_some(v))
        })
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Set {name} in {path} or in the process environment"),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_credentials_are_optional_but_directories_are_invalid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".env");
        assert!(read_private_credentials_file(&path).unwrap().is_none());
        fs::create_dir(&path).unwrap();
        assert_eq!(
            read_private_credentials_file(&path).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[cfg(unix)]
    #[test]
    fn reject_public_credentials_without_chmod_and_accept_owner_only_modes() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".env.mainnet");
        fs::write(&path, "fixture").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        let err = read_private_credentials_file(&path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(err.to_string().contains("chmod 600"));
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o644
        );
        for mode in [0o600, 0o400] {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                read_private_credentials_file(&path).unwrap().as_deref(),
                Some("fixture")
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn reject_symlinks_even_to_private_or_missing_credentials() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("private");
        let link = dir.path().join(".env");
        fs::write(&target, "fixture").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
        symlink(&target, &link).unwrap();
        assert_eq!(
            read_private_credentials_file(&link).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        fs::remove_file(target).unwrap();
        assert_eq!(
            read_private_credentials_file(&link).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
