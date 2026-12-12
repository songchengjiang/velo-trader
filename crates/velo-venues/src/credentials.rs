//! Per-`(Venue, VenueEnvironment, AccountProfile)` credential isolation and loading.

use std::{
    collections::HashMap,
    env, fmt, fs, io,
    path::{Path, PathBuf},
};

use nautilus_hyperliquid::common::consts::HYPERLIQUID_VENUE;
use nautilus_model::identifiers::Venue;

use crate::error::{VenueError, VenueResult};

/// Network environment targeted by a venue plugin.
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

/// Named account profile allowing multiple accounts per `(Venue, VenueEnvironment)`.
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

/// Venue signing credentials isolated from logs via redacted `Debug`.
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

/// Isolated credential store partitioned by `(Venue, VenueEnvironment, AccountProfile)`.
#[derive(Clone, Debug, Default)]
pub struct CredentialsStore {
    base_dir: Option<PathBuf>,
    overrides: HashMap<CredentialKey, VenueCredentials>,
}

impl CredentialsStore {
    /// Creates a store resolving dotenv files relative to the current working directory.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a store resolving dotenv files relative to `base_dir`.
    #[must_use]
    pub fn with_base_dir(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: Some(base_dir.into()),
            overrides: HashMap::new(),
        }
    }

    /// Inserts an explicit in-memory credential entry for `(venue, env, profile)`.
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

    /// Resolves credentials for `(venue, environment, profile)`.
    ///
    /// Explicit overrides inserted via [`Self::insert`] take priority; otherwise falls back to
    /// environment variables and venue-specific dotenv files (preserving `.env` / `.env.mainnet`
    /// isolation for Hyperliquid).
    ///
    /// # Errors
    ///
    /// Returns [`VenueError::Credentials`] when required keys are missing or malformed.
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
        let (file_name, key_name, account_name) = match environment {
            VenueEnvironment::Mainnet => (
                ".env.mainnet",
                "HYPERLIQUID_PK",
                "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS",
            ),
            VenueEnvironment::Testnet => (
                ".env",
                "HYPERLIQUID_TESTNET_PK",
                "HYPERLIQUID_ACCOUNT_ADDRESS",
            ),
            VenueEnvironment::Paper => {
                return Err(VenueError::Credentials {
                    venue: *HYPERLIQUID_VENUE,
                    message: "Paper environment does not use live exchange credentials".to_owned(),
                });
            }
        };

        let private_key = environment_value(key_name).map_err(|e| VenueError::Credentials {
            venue: *HYPERLIQUID_VENUE,
            message: e.to_string(),
        })?;
        let account_address =
            environment_value(account_name).map_err(|e| VenueError::Credentials {
                venue: *HYPERLIQUID_VENUE,
                message: e.to_string(),
            })?;

        let file = if private_key.is_none() || account_address.is_none() {
            let path = self.resolve_path(file_name);
            match fs::read_to_string(&path) {
                Ok(content) => content,
                Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
                Err(error) => {
                    return Err(VenueError::Credentials {
                        venue: *HYPERLIQUID_VENUE,
                        message: format!("Could not read {file_name}: {error}"),
                    });
                }
            }
        } else {
            String::new()
        };

        let api_secret = required_value(key_name, private_key, file_name, &file).map_err(|e| {
            VenueError::Credentials {
                venue: *HYPERLIQUID_VENUE,
                message: e.to_string(),
            }
        })?;
        validate_evm_private_key(key_name, &api_secret).map_err(|msg| VenueError::Credentials {
            venue: *HYPERLIQUID_VENUE,
            message: msg,
        })?;
        let account_address = required_value(account_name, account_address, file_name, &file)
            .map_err(|e| VenueError::Credentials {
                venue: *HYPERLIQUID_VENUE,
                message: e.to_string(),
            })?;
        validate_evm_address(account_name, &account_address).map_err(|msg| {
            VenueError::Credentials {
                venue: *HYPERLIQUID_VENUE,
                message: msg,
            }
        })?;

        Ok(VenueCredentials {
            api_secret,
            account_address: Some(account_address),
            vault_address: None,
            api_key: None,
        })
    }

    fn resolve_path(&self, file_name: &str) -> PathBuf {
        match &self.base_dir {
            Some(dir) => dir.join(file_name),
            None => Path::new(file_name).to_path_buf(),
        }
    }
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
    let hex = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"));
    let Some(hex) = hex else {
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
        Ok(value) => Ok(Some(value)),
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
                .filter_map(|line| line.split_once('='))
                .find_map(|(key, value)| (key.trim() == name).then_some(value))
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Set {name} in {path} or in the process environment"),
            )
        })
}
