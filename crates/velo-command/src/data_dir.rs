//! Cross-platform persistent data directory helpers for Velo state and daemon logs.

use std::{
    env,
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

use crate::{ipc::validate_namespace, protocol::Environment};

/// Default maximum daemon log size before startup rotation (10 MiB).
pub const DEFAULT_LOG_ROTATE_BYTES: u64 = 10 * 1024 * 1024;

/// Resolves `<velo_data_dir>` from `VELO_DATA_DIR`, falling back to `~/.velo` on Unix
/// or `%LOCALAPPDATA%\velo` on Windows.
pub fn velo_data_dir() -> io::Result<PathBuf> {
    let override_dir = env::var_os("VELO_DATA_DIR");
    #[cfg(windows)]
    let fallback_root = env::var_os("LOCALAPPDATA")
        .filter(|value| !value.is_empty())
        .or_else(|| {
            env::var_os("USERPROFILE")
                .filter(|value| !value.is_empty())
                .map(|home| {
                    PathBuf::from(home)
                        .join("AppData")
                        .join("Local")
                        .into_os_string()
                })
        });
    #[cfg(not(windows))]
    let fallback_root = env::var_os("HOME").filter(|value| !value.is_empty());

    velo_data_dir_from(override_dir.as_deref(), fallback_root.as_deref())
}

/// Pure helper for resolving `<velo_data_dir>` from explicit override / platform base values.
pub fn velo_data_dir_from(
    override_dir: Option<&OsStr>,
    fallback_root: Option<&OsStr>,
) -> io::Result<PathBuf> {
    if let Some(dir) = override_dir.filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(dir));
    }
    let root = fallback_root.filter(|value| !value.is_empty()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "Could not determine Velo data directory. Set VELO_DATA_DIR to a writable directory.",
        )
    })?;
    #[cfg(windows)]
    {
        Ok(PathBuf::from(root).join("velo"))
    }
    #[cfg(not(windows))]
    {
        Ok(PathBuf::from(root).join(".velo"))
    }
}

/// Returns the validated `VELO_IPC_NAMESPACE` if set and non-empty.
pub fn current_ipc_namespace() -> io::Result<Option<String>> {
    match env::var("VELO_IPC_NAMESPACE") {
        Ok(namespace) if namespace.is_empty() => Ok(None),
        Ok(namespace) => {
            validate_namespace(&namespace)?;
            Ok(Some(namespace))
        }
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "VELO_IPC_NAMESPACE must contain 1 to 64 ASCII letters, digits, hyphens, or underscores",
        )),
    }
}

/// Returns `<velo_data_dir>/state/velo-<env>[.<namespace>].sqlite3`.
pub fn intent_db_path(environment: Environment) -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    intent_db_path_in(&data_dir, environment, namespace.as_deref())
}

/// Deterministic helper returning `<data_dir>/state/velo-<env>[.<namespace>].sqlite3`.
pub fn intent_db_path_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<PathBuf> {
    let suffix = namespace_suffix(namespace)?;
    Ok(data_dir
        .join("state")
        .join(format!("velo-{environment}{suffix}.sqlite3")))
}

/// Returns `<velo_data_dir>/logs/velod-<env>[.<namespace>].log`.
pub fn daemon_log_path(environment: Environment) -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    daemon_log_path_in(&data_dir, environment, namespace.as_deref())
}

/// Deterministic helper returning `<data_dir>/logs/velod-<env>[.<namespace>].log`.
pub fn daemon_log_path_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<PathBuf> {
    let suffix = namespace_suffix(namespace)?;
    Ok(data_dir
        .join("logs")
        .join(format!("velod-{environment}{suffix}.log")))
}

/// Returns the legacy relative-cwd Intent DB path (`.velo-<env>.sqlite3`) for live environments.
pub fn legacy_cwd_intent_db_path(cwd: &Path, environment: Environment) -> Option<PathBuf> {
    match environment {
        Environment::Testnet => Some(cwd.join(".velo-testnet.sqlite3")),
        Environment::Mainnet => Some(cwd.join(".velo-mainnet.sqlite3")),
        Environment::Paper | Environment::Replay | Environment::Backtest => None,
    }
}

/// Ensures `path` exists as a directory, creating it with `0o700` permissions on Unix.
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)
    }
}

/// Opens a private file for append/create (creating parent directories with `0o700` and
/// files with `0o600` on Unix).
pub fn open_private_append(path: &Path) -> io::Result<File> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        ensure_private_dir(parent)?;
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Rotates `log_path` to `<log_path>.1` (keeping one backup) when its size strictly exceeds
/// `max_bytes`. Returns `Ok(true)` if a rotation occurred.
pub fn rotate_log_if_needed(log_path: &Path, max_bytes: u64) -> io::Result<bool> {
    let metadata = match fs::metadata(log_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if metadata.len() <= max_bytes {
        return Ok(false);
    }
    let backup_path = rotated_log_path(log_path);
    if backup_path.exists() {
        let _ = fs::remove_file(&backup_path);
    }
    fs::rename(log_path, &backup_path)?;
    Ok(true)
}

/// Computes the `.1` backup path for a daemon log file.
pub fn rotated_log_path(log_path: &Path) -> PathBuf {
    let mut backup = log_path.as_os_str().to_os_string();
    backup.push(".1");
    PathBuf::from(backup)
}

fn namespace_suffix(namespace: Option<&str>) -> io::Result<String> {
    match namespace.filter(|ns| !ns.is_empty()) {
        Some(ns) => {
            validate_namespace(ns)?;
            Ok(format!(".{ns}"))
        }
        None => Ok(String::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_dir_override_takes_precedence_over_platform_default() {
        let dir = velo_data_dir_from(
            Some(OsStr::new("/custom/velo-data")),
            Some(OsStr::new("/home/alice")),
        )
        .unwrap();
        assert_eq!(dir, PathBuf::from("/custom/velo-data"));

        let fallback = velo_data_dir_from(Some(OsStr::new("")), Some(OsStr::new("/base"))).unwrap();
        #[cfg(windows)]
        assert_eq!(fallback, PathBuf::from("/base").join("velo"));
        #[cfg(not(windows))]
        assert_eq!(fallback, PathBuf::from("/base").join(".velo"));

        assert!(velo_data_dir_from(None, None).is_err());
    }

    #[test]
    fn intent_db_and_log_paths_include_optional_namespace_and_reject_invalid() {
        let root = Path::new("/velo-root");
        assert_eq!(
            intent_db_path_in(root, Environment::Testnet, None).unwrap(),
            root.join("state").join("velo-testnet.sqlite3")
        );
        assert_eq!(
            intent_db_path_in(root, Environment::Mainnet, Some("ci_run-1")).unwrap(),
            root.join("state").join("velo-mainnet.ci_run-1.sqlite3")
        );
        assert_eq!(
            daemon_log_path_in(root, Environment::Paper, None).unwrap(),
            root.join("logs").join("velod-paper.log")
        );
        assert_eq!(
            daemon_log_path_in(root, Environment::Replay, Some("ns42")).unwrap(),
            root.join("logs").join("velod-replay.ns42.log")
        );
        assert!(intent_db_path_in(root, Environment::Testnet, Some("../escape")).is_err());
        assert!(daemon_log_path_in(root, Environment::Paper, Some("bad.ns")).is_err());
    }

    #[test]
    fn rotate_log_if_needed_rotates_only_above_threshold_and_keeps_one_backup() {
        let dir = std::env::temp_dir().join(format!("velo-log-rotate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        ensure_private_dir(&dir).unwrap();
        let log_path = dir.join("velod-paper.log");
        let backup_path = rotated_log_path(&log_path);

        assert!(!rotate_log_if_needed(&log_path, 16).unwrap());

        fs::write(&log_path, b"0123456789abcdef").unwrap();
        assert!(!rotate_log_if_needed(&log_path, 16).unwrap());
        assert!(log_path.exists());
        assert!(!backup_path.exists());

        fs::write(&log_path, b"0123456789abcdefX").unwrap();
        assert!(rotate_log_if_needed(&log_path, 16).unwrap());
        assert!(!log_path.exists());
        assert_eq!(fs::read(&backup_path).unwrap(), b"0123456789abcdefX");

        // Second rotation overwrites the single .1 backup.
        fs::write(&log_path, b"second-log-exceeding-limit").unwrap();
        assert!(rotate_log_if_needed(&log_path, 16).unwrap());
        assert_eq!(
            fs::read(&backup_path).unwrap(),
            b"second-log-exceeding-limit"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
