//! Per-`(Venue, VenueEnvironment, AccountProfile)` credential isolation and loading.

#[path = "../../agent_wallet.rs"]
mod policy;
pub use policy::*;
use std::{
    collections::HashMap,
    env, fmt, fs, io,
    io::Read,
    path::{Path, PathBuf},
};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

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

#[derive(Clone, Zeroize, ZeroizeOnDrop)]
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
        let mut pk_env =
            Zeroizing::new(environment_value(key_name).map_err(|e| cred_err(e.to_string()))?);
        let acct_env = environment_value(account_name).map_err(|e| cred_err(e.to_string()))?;
        let vault_env = environment_value(vault_name).map_err(|e| cred_err(e.to_string()))?;
        let file = Zeroizing::new(
            if pk_env.is_none() || acct_env.is_none() || vault_env.is_none() {
                let path = self
                    .base_dir
                    .as_ref()
                    .map_or_else(|| Path::new(file_name).to_path_buf(), |d| d.join(file_name));
                read_private_credentials_file(&path)
                    .map_err(|e| cred_err(format!("Could not read {file_name}: {e}")))?
                    .unwrap_or_default()
            } else {
                String::new()
            },
        );
        let mut api_secret = Zeroizing::new(
            required_value(key_name, pk_env.take(), file_name, &file)
                .map_err(|e| cred_err(e.to_string()))?,
        );
        validate_evm_private_key(key_name, &api_secret).map_err(cred_err)?;
        let account_address = required_value(account_name, acct_env, file_name, &file)
            .map_err(|e| cred_err(e.to_string()))?;
        validate_evm_address(account_name, &account_address).map_err(cred_err)?;
        let vault_address = optional_value(vault_name, vault_env, &file);
        if let Some(ref vault) = vault_address {
            validate_evm_address(vault_name, vault).map_err(cred_err)?;
        }
        drop(file);
        verify_agent_wallet_not_master(
            &account_address,
            &mut api_secret,
            vault_address.as_deref(),
        )?;
        Ok(VenueCredentials {
            api_secret: std::mem::take(&mut *api_secret),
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
    Zeroizing::new(inherited)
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
    Zeroizing::new(inherited)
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

fn rejection(reason: AgentWalletError) -> VenueError {
    VenueError::rejected(reason.code(), reason.to_string())
}

pub fn verify_agent_wallet_not_master(
    account: &str,
    secret: &mut String,
    vault: Option<&str>,
) -> VenueResult<VerifiedKeyPair> {
    verify_not_master_wallet(account, secret, vault).map_err(rejection)
}

#[derive(serde::Deserialize, ZeroizeOnDrop)]
#[serde(deny_unknown_fields)]
struct InjectedCredentialsPayload {
    account_address: String,
    agent_secret: String,
    vault_address: Option<String>,
}

fn invalid_injection() -> VenueError {
    VenueError::rejected("credentials_invalid", "Invalid injected credentials")
}
impl VenueCredentials {
    pub fn from_injected_reader(reader: impl Read) -> VenueResult<Self> {
        const MAX: usize = 16 * 1024;
        let mut buf = Zeroizing::new(Vec::with_capacity(MAX + 1));
        let mut input = reader.take((MAX + 1) as u64);
        input
            .read_to_end(&mut buf)
            .map_err(|_| invalid_injection())?;
        drop(input);
        if buf.len() > MAX {
            return Err(invalid_injection());
        }
        let mut payload: InjectedCredentialsPayload =
            serde_json::from_slice(&buf).map_err(|_| invalid_injection())?;
        drop(buf);
        let pair = verify_agent_wallet_not_master(
            &payload.account_address,
            &mut payload.agent_secret,
            payload.vault_address.as_deref(),
        )?;
        Ok(Self {
            api_secret: payload.agent_secret.trim().to_owned(),
            account_address: Some(pair.account_address.to_string()),
            vault_address: pair.vault_address.map(|a| a.to_string()),
            api_key: None,
        })
    }

    pub async fn verify_agent(&mut self, verifier: &impl ExtraAgentsVerifier) -> VenueResult<()> {
        let pair = verify_agent_wallet_not_master(
            self.account_address.as_deref().unwrap_or_default(),
            &mut self.api_secret,
            self.vault_address.as_deref(),
        )?;
        verifier.verify(pair).await.map_err(rejection)?;
        Ok(())
    }
}

#[cfg(unix)]
/// Consume an inherited descriptor at startup.
///
/// # Safety
/// The caller must transfer exclusive ownership of the inherited fd.
pub unsafe fn read_one_shot_credentials_fd(fd: i32) -> VenueResult<VenueCredentials> {
    use std::os::fd::FromRawFd;
    // SAFETY: F_GETFD only queries the inherited descriptor.
    if fd < 3 || unsafe { libc::fcntl(fd, libc::F_GETFD) } < 0 {
        return Err(invalid_injection());
    }
    // SAFETY: ownership was transferred by the launcher.
    VenueCredentials::from_injected_reader(unsafe { fs::File::from_raw_fd(fd) })
}

/// Call before any worker thread can access stdin.
pub fn read_one_shot_credentials_stdin() -> VenueResult<VenueCredentials> {
    #[cfg(unix)]
    let input = {
        use std::os::fd::{AsRawFd, FromRawFd};
        let null = fs::File::open("/dev/null").map_err(|_| invalid_injection())?;
        // SAFETY: duplicate stdin for exclusive ownership and detach fd 0.
        unsafe {
            let fd = libc::dup(0);
            if fd < 0 {
                return Err(invalid_injection());
            }
            let input = fs::File::from_raw_fd(fd);
            if libc::dup2(null.as_raw_fd(), 0) < 0 {
                return Err(invalid_injection());
            }
            input
        }
    };
    #[cfg(windows)]
    let input = {
        use std::os::windows::io::FromRawHandle;
        use windows_sys::Win32::{
            Foundation::INVALID_HANDLE_VALUE,
            System::Console::{GetStdHandle, STD_INPUT_HANDLE, SetStdHandle},
        };
        // SAFETY: detach the inherited pipe before taking sole ownership.
        // File::drop calls CloseHandle even on oversized or malformed input.
        unsafe {
            let h = GetStdHandle(STD_INPUT_HANDLE);
            if h.is_null()
                || h == INVALID_HANDLE_VALUE
                || SetStdHandle(STD_INPUT_HANDLE, std::ptr::null_mut()) == 0
            {
                return Err(invalid_injection());
            }
            fs::File::from_raw_handle(h)
        }
    };
    VenueCredentials::from_injected_reader(input)
}

pub struct HyperliquidHttpExtraAgentsVerifier<'a> {
    pub environment: VenueEnvironment,
    pub base_url: Option<&'a str>,
}
impl ExtraAgentsVerifier for HyperliquidHttpExtraAgentsVerifier<'_> {
    async fn extra_agents(
        &self,
        account: EvmAddress,
    ) -> Result<Vec<ExtraAgentRecord>, AgentWalletError> {
        use AgentWalletError::Unavailable;
        use nautilus_hyperliquid::{
            common::enums::HyperliquidEnvironment, http::client::HyperliquidRawHttpClient,
        };
        let env = match self.environment {
            VenueEnvironment::Mainnet => HyperliquidEnvironment::Mainnet,
            VenueEnvironment::Testnet => HyperliquidEnvironment::Testnet,
            VenueEnvironment::Paper => return Err(Unavailable),
        };
        let mut client = HyperliquidRawHttpClient::new(env, 3, None).map_err(|_| Unavailable)?;
        if let Some(base) = self.base_url {
            let base = base.trim_end_matches('/');
            client.set_base_info_url(format!(
                "{}/info",
                base.strip_suffix("/info").unwrap_or(base)
            ));
        }
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            client.info_extra_agents(&account.to_string()),
        )
        .await
        .map_err(|_| Unavailable)?
        .map_err(|_| Unavailable)?;
        serde_json::from_value(result).map_err(|_| Unavailable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signer_matches_alloy_and_builder_is_opt_in() {
        assert!(!crate::HyperliquidLiveOptions::default().include_builder_attribution);
        for _ in 0..8 {
            let mut bytes = Zeroizing::new([0; 32]);
            aws_lc_rs::rand::fill(&mut *bytes).unwrap();
            let signer = alloy::signers::local::PrivateKeySigner::from_slice(&*bytes).unwrap();
            let secret = Zeroizing::new(hex::encode(bytes.as_slice()));
            assert_eq!(
                derive_evm_signer_address(&secret).unwrap().to_string(),
                format!("{:#x}", signer.address())
            );
        }
        assert!(VenueCredentials::from_injected_reader(&vec![b' '; 16385][..]).is_err());
    }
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

#[cfg(all(unix, test))]
#[test]
fn oversized_pipe_closed_on_failure() {
    use std::{io::Write, os::fd::IntoRawFd};
    let (reader, mut writer) = io::pipe().unwrap();
    let worker = std::thread::spawn(move || writer.write_all(&[b' '; 16385]));
    let fd = reader.into_raw_fd();
    // SAFETY: this test transferred ownership of the pipe reader.
    assert!(unsafe { read_one_shot_credentials_fd(fd) }.is_err());
    // SAFETY: query only, no operation on a potentially reused fd.
    assert_eq!(unsafe { libc::fcntl(fd, libc::F_GETFD) }, -1);
    worker.join().unwrap().unwrap();
}

#[cfg(test)]
#[test]
fn stdin_is_detached_before_rejecting_malformed_input() {
    const CHILD: &str = "VELO_ONE_SHOT_READER_TEST";
    if std::env::var_os(CHILD).is_some() {
        assert!(read_one_shot_credentials_stdin().is_err());
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Console::{GetStdHandle, STD_INPUT_HANDLE};
            // SAFETY: GetStdHandle just queries the process standard handle.
            assert!(unsafe { GetStdHandle(STD_INPUT_HANDLE) }.is_null());
        }
        #[cfg(unix)]
        {
            use std::os::unix::{fs::MetadataExt, io::FromRawFd};
            let null = std::fs::metadata("/dev/null").unwrap();
            // SAFETY: query a duplicate, leaving stdin in place.
            let duplicate = unsafe { libc::dup(0) };
            assert!(duplicate >= 0);
            let input = unsafe { fs::File::from_raw_fd(duplicate) };
            assert_eq!(input.metadata().unwrap().rdev(), null.rdev());
        }
        return;
    }
    let (reader, mut writer) = io::pipe().unwrap();
    std::io::Write::write_all(&mut writer, b"{}").unwrap();
    drop(writer);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .env(CHILD, "1")
        .args([
            "--exact",
            "credentials::stdin_is_detached_before_rejecting_malformed_input",
        ])
        .stdin(std::process::Stdio::from(reader))
        .status()
        .unwrap();
    assert!(status.success());
}
