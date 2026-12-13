//! Cross-platform persistent data directory helpers for Velo state and daemon logs.

use std::{
    env,
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

use crate::{
    ipc::{namespace_hash, validate_namespace},
    protocol::Environment,
};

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
    let root = fallback_root
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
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

/// Returns `<velo_data_dir>/state/velo-<env>[.<namespace_hash>].sqlite3`.
pub fn intent_db_path(environment: Environment) -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    intent_db_path_in(&data_dir, environment, namespace.as_deref())
}

/// Deterministic helper returning `<data_dir>/state/velo-<env>[.<namespace_hash>].sqlite3`.
/// Uses the lowercase 16-hex SHA-256 hash shared with `Endpoint::with_namespace` so
/// case-variant namespaces (e.g. `Alpha` vs `alpha`) never collide on case-insensitive
/// filesystems.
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

/// Resolves `<velo_data_dir>/backups` respecting `VELO_DATA_DIR`.
pub fn backups_dir() -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    Ok(backups_dir_in(&data_dir))
}

/// Deterministic helper resolving `<base>/backups`.
pub fn backups_dir_in(base: &Path) -> PathBuf {
    base.join("backups")
}

/// Ensures `<velo_data_dir>/backups` exists with private permissions (`0o700` on Unix).
pub fn ensure_backups_dir() -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    ensure_backups_dir_in(&data_dir)
}

/// Ensures `<base>/backups` exists with private permissions (`0o700` on Unix).
pub fn ensure_backups_dir_in(base: &Path) -> io::Result<PathBuf> {
    ensure_private_dir(base)?;
    let dir = backups_dir_in(base);
    ensure_private_dir(&dir)?;
    Ok(dir)
}

/// Returns the deterministic pre-migration backup filename prefix
/// `velo-<env>[.<namespace_hash>].pre-v` for retention pruning.
pub fn pre_migration_backup_prefix(
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<String> {
    let suffix = namespace_suffix(namespace)?;
    Ok(pre_migration_backup_prefix_for_stem(&format!(
        "velo-{environment}{suffix}"
    )))
}

/// Returns `<stem>.pre-v` matching pre-migration backups for a given database filename stem.
pub fn pre_migration_backup_prefix_for_stem(stem: &str) -> String {
    format!("{stem}.pre-v")
}

/// Returns the deterministic pre-migration backup filename
/// `velo-<env>[.<namespace_hash>].pre-v<target_version>-<unix_ms>.sqlite3`.
pub fn pre_migration_backup_filename(
    environment: Environment,
    namespace: Option<&str>,
    target_version: u32,
    unix_ms: u64,
) -> io::Result<String> {
    let suffix = namespace_suffix(namespace)?;
    Ok(pre_migration_backup_filename_for_stem(
        &format!("velo-{environment}{suffix}"),
        target_version,
        unix_ms,
    ))
}

/// Returns `<stem>.pre-v<target_version>-<unix_ms>.sqlite3`.
pub fn pre_migration_backup_filename_for_stem(
    stem: &str,
    target_version: u32,
    unix_ms: u64,
) -> String {
    format!("{stem}.pre-v{target_version}-{unix_ms}.sqlite3")
}

/// Returns `<velo_data_dir>/backups/velo-<env>[.<namespace_hash>].pre-v<target_version>-<unix_ms>.sqlite3`.
pub fn pre_migration_backup_path(
    environment: Environment,
    target_version: u32,
    unix_ms: u64,
) -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    pre_migration_backup_path_in(
        &data_dir,
        environment,
        namespace.as_deref(),
        target_version,
        unix_ms,
    )
}

/// Deterministic helper returning
/// `<base>/backups/velo-<env>[.<namespace_hash>].pre-v<target_version>-<unix_ms>.sqlite3`.
pub fn pre_migration_backup_path_in(
    base: &Path,
    environment: Environment,
    namespace: Option<&str>,
    target_version: u32,
    unix_ms: u64,
) -> io::Result<PathBuf> {
    let filename = pre_migration_backup_filename(environment, namespace, target_version, unix_ms)?;
    Ok(backups_dir_in(base).join(filename))
}

/// Returns `<velo_data_dir>/logs/velod-<env>[.<namespace_hash>].log`.
pub fn daemon_log_path(environment: Environment) -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    daemon_log_path_in(&data_dir, environment, namespace.as_deref())
}

/// Deterministic helper returning `<data_dir>/logs/velod-<env>[.<namespace_hash>].log`.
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

/// Returns `<velo_data_dir>/logs/velod-<env>[.<namespace_hash>].close-batches.jsonl`.
pub fn close_batch_journal_path(environment: Environment) -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    close_batch_journal_path_in(&data_dir, environment, namespace.as_deref())
}

/// Deterministic helper returning
/// `<data_dir>/logs/velod-<env>[.<namespace_hash>].close-batches.jsonl`.
pub fn close_batch_journal_path_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<PathBuf> {
    let suffix = namespace_suffix(namespace)?;
    Ok(data_dir
        .join("logs")
        .join(format!("velod-{environment}{suffix}.close-batches.jsonl")))
}

/// Returns `<velo_data_dir>/logs/.velod-<env>[.<namespace_hash>].lock`.
pub fn daemon_lock_path(environment: Environment) -> io::Result<PathBuf> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    daemon_lock_path_in(&data_dir, environment, namespace.as_deref())
}

/// Deterministic helper returning `<data_dir>/logs/.velod-<env>[.<namespace_hash>].lock`.
pub fn daemon_lock_path_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<PathBuf> {
    let suffix = namespace_suffix(namespace)?;
    Ok(data_dir
        .join("logs")
        .join(format!(".velod-{environment}{suffix}.lock")))
}

/// Acquires a cross-process advisory file lock serializing concurrent `velod` launches and log
/// rotation for `environment`.
pub fn acquire_daemon_launch_lock(environment: Environment) -> io::Result<File> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    acquire_daemon_launch_lock_in(&data_dir, environment, namespace.as_deref())
}

/// Deterministic helper acquiring the advisory launch lock under an explicit `data_dir` and
/// optional `namespace`.
pub fn acquire_daemon_launch_lock_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<File> {
    let lock_path = daemon_lock_path_in(data_dir, environment, namespace)?;
    ensure_private_dir(data_dir)?;
    if let Some(logs_dir) = lock_path.parent() {
        ensure_private_dir(logs_dir)?;
    }
    let file = open_verified_private_file(&lock_path, false)?;
    file.lock()?;
    Ok(file)
}

/// Non-blocking variant of [`acquire_daemon_launch_lock_in`] returning `Ok(None)` when another
/// process currently holds the launch lock so callers can enforce a strict startup deadline.
pub fn try_acquire_daemon_launch_lock_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<Option<File>> {
    let lock_path = daemon_lock_path_in(data_dir, environment, namespace)?;
    ensure_private_dir(data_dir)?;
    if let Some(logs_dir) = lock_path.parent() {
        ensure_private_dir(logs_dir)?;
    }
    let file = open_verified_private_file(&lock_path, false)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(error)) => Err(error),
    }
}

/// Returns the legacy relative-cwd Intent DB path (`.velo-<env>.sqlite3`) for live environments.
pub fn legacy_cwd_intent_db_path(cwd: &Path, environment: Environment) -> Option<PathBuf> {
    match environment {
        Environment::Testnet => Some(cwd.join(".velo-testnet.sqlite3")),
        Environment::Mainnet => Some(cwd.join(".velo-mainnet.sqlite3")),
        Environment::Paper | Environment::Replay => None,
    }
}

/// Ensures `path` exists as a private, non-symlink directory (owned by the current user with
/// `0o700` permissions on Unix).
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            validate_private_dir_metadata(path, &meta)?;
            set_dir_private_permissions(path)?;
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                create_parent_dirs(parent)?;
            }
            create_single_private_dir(path)?;
            let meta = fs::symlink_metadata(path)?;
            validate_private_dir_metadata(path, &meta)?;
            set_dir_private_permissions(path)?;
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn create_parent_dirs(parent: &Path) -> io::Result<()> {
    match fs::symlink_metadata(parent) {
        Ok(meta) if meta.is_dir() => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("parent path {} is not a directory", parent.display()),
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => fs::create_dir_all(parent),
        Err(error) => Err(error),
    }
}

fn create_single_private_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        match fs::DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => Err(error),
        }
    }
    #[cfg(not(unix))]
    {
        match fs::create_dir(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => Err(error),
        }
    }
}

fn validate_private_dir_metadata(path: &Path, meta: &fs::Metadata) -> io::Result<()> {
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to use symlink {} as a Velo private directory",
                path.display()
            ),
        ));
    }
    if !meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected {} to be a directory", path.display()),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != current_uid() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "Velo directory {} must be owned by the current OS user",
                    path.display()
                ),
            ));
        }
    }
    Ok(())
}

fn set_dir_private_permissions(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Opens a private regular file for append/create (creating parent directories with `0o700` and
/// applying `0o600` permissions via the open handle on Unix; rejecting symlinks and special files).
pub fn open_private_append(path: &Path) -> io::Result<File> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        ensure_private_dir(parent)?;
    }
    open_verified_private_file(path, true)
}

/// Opens a private regular file for read+write/create (creating parent directories with `0o700`
/// and applying `0o600` permissions via the open handle on Unix; rejecting symlinks and special
/// files). Suitable for callers that also call `File::lock()` and `File::sync_data()` on Windows.
pub fn open_private_read_write(path: &Path) -> io::Result<File> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        ensure_private_dir(parent)?;
    }
    open_verified_private_file(path, false)
}

/// Ensures `path` exists as a private regular file with `0o600` permissions on Unix (applied via
/// the open file handle, rejecting symlinks and non-regular files).
pub fn ensure_private_file(path: &Path) -> io::Result<()> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        ensure_private_dir(parent)?;
    }
    let _file = open_verified_private_file(path, false)?;
    Ok(())
}

/// If `path` already exists, verifies it is a private regular file owned by the current user and
/// normalizes its permissions to `0o600` on Unix via the open handle. Does not create `path` if
/// absent.
pub fn ensure_private_file_if_exists(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("refusing to use symlink {}", path.display()),
                ));
            }
            if !meta.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("expected {} to be a regular file", path.display()),
                ));
            }
            let _file = open_verified_private_file(path, false)?;
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn open_verified_private_file(path: &Path, append: bool) -> io::Result<File> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("refusing to open symlink {}", path.display()),
                ));
            }
            if !meta.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("refusing to open non-regular file {}", path.display()),
                ));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    let mut options = OpenOptions::new();
    options.create(true);
    if append {
        options.append(true);
    } else {
        options.read(true).write(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }

    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing to use non-regular file {}", path.display()),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if meta.uid() != current_uid() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "Velo file {} must be owned by the current OS user",
                    path.display()
                ),
            ));
        }
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // SAFETY: geteuid takes no arguments and returns the effective UID of this process.
    unsafe { libc::geteuid() }
}

/// Rotates `log_path` to `<log_path>.1` (keeping one backup) when its size strictly exceeds
/// `max_bytes`. Returns `Ok(true)` if a rotation occurred.
pub fn rotate_log_if_needed(log_path: &Path, max_bytes: u64) -> io::Result<bool> {
    let metadata = match fs::symlink_metadata(log_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("refusing to rotate non-regular log {}", log_path.display()),
        ));
    }
    if metadata.len() <= max_bytes {
        return Ok(false);
    }
    let backup_path = rotated_log_path(log_path);
    if let Ok(backup_meta) = fs::symlink_metadata(&backup_path)
        && (backup_meta.file_type().is_symlink() || !backup_meta.is_file())
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to overwrite non-regular backup log {}",
                backup_path.display()
            ),
        ));
    }
    // POSIX rename and Windows MoveFileExW(MOVEFILE_REPLACE_EXISTING) atomically replace any
    // existing `.1` backup without removing it first, preserving the backup if rename fails.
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
            let hash = namespace_hash(ns)?;
            Ok(format!(".{hash}"))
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
    fn intent_db_log_and_lock_paths_hash_namespaces_and_separate_case_variants() {
        let root = Path::new("/velo-root");
        assert_eq!(
            intent_db_path_in(root, Environment::Testnet, None).unwrap(),
            root.join("state").join("velo-testnet.sqlite3")
        );
        assert_eq!(
            daemon_log_path_in(root, Environment::Paper, None).unwrap(),
            root.join("logs").join("velod-paper.log")
        );
        assert_eq!(
            daemon_lock_path_in(root, Environment::Paper, None).unwrap(),
            root.join("logs").join(".velod-paper.lock")
        );
        assert_eq!(
            close_batch_journal_path_in(root, Environment::Testnet, None).unwrap(),
            root.join("logs").join("velod-testnet.close-batches.jsonl")
        );

        let upper_db = intent_db_path_in(root, Environment::Testnet, Some("Alpha")).unwrap();
        let lower_db = intent_db_path_in(root, Environment::Testnet, Some("alpha")).unwrap();
        let upper_log = daemon_log_path_in(root, Environment::Replay, Some("Alpha")).unwrap();
        let lower_log = daemon_log_path_in(root, Environment::Replay, Some("alpha")).unwrap();
        let upper_lock = daemon_lock_path_in(root, Environment::Replay, Some("Alpha")).unwrap();
        let lower_lock = daemon_lock_path_in(root, Environment::Replay, Some("alpha")).unwrap();
        let upper_journal =
            close_batch_journal_path_in(root, Environment::Testnet, Some("Alpha")).unwrap();
        let lower_journal =
            close_batch_journal_path_in(root, Environment::Testnet, Some("alpha")).unwrap();

        assert_ne!(
            upper_db.to_string_lossy().to_ascii_lowercase(),
            lower_db.to_string_lossy().to_ascii_lowercase()
        );
        assert_ne!(
            upper_log.to_string_lossy().to_ascii_lowercase(),
            lower_log.to_string_lossy().to_ascii_lowercase()
        );
        assert_ne!(
            upper_lock.to_string_lossy().to_ascii_lowercase(),
            lower_lock.to_string_lossy().to_ascii_lowercase()
        );
        assert_ne!(
            upper_journal.to_string_lossy().to_ascii_lowercase(),
            lower_journal.to_string_lossy().to_ascii_lowercase()
        );

        let expected_hash = namespace_hash("Alpha").unwrap();
        assert_eq!(
            upper_db,
            root.join("state")
                .join(format!("velo-testnet.{expected_hash}.sqlite3"))
        );
        assert_eq!(
            upper_log,
            root.join("logs")
                .join(format!("velod-replay.{expected_hash}.log"))
        );
        assert_eq!(
            upper_journal,
            root.join("logs")
                .join(format!("velod-testnet.{expected_hash}.close-batches.jsonl"))
        );

        assert!(intent_db_path_in(root, Environment::Testnet, Some("../escape")).is_err());
        assert!(daemon_log_path_in(root, Environment::Paper, Some("bad.ns")).is_err());
        assert!(
            close_batch_journal_path_in(root, Environment::Testnet, Some("../escape")).is_err()
        );
    }

    #[test]
    fn backup_dir_and_pre_migration_filenames_respect_namespace_hashing_and_permissions() {
        let root = Path::new("/velo-root");
        assert_eq!(backups_dir_in(root), root.join("backups"));

        let default_name =
            pre_migration_backup_filename(Environment::Testnet, None, 2, 1_700_000_000_123)
                .unwrap();
        assert_eq!(default_name, "velo-testnet.pre-v2-1700000000123.sqlite3");
        assert!(
            default_name
                .starts_with(&pre_migration_backup_prefix(Environment::Testnet, None).unwrap())
        );

        let expected_hash = namespace_hash("Alpha").unwrap();
        let alpha_path = pre_migration_backup_path_in(
            root,
            Environment::Mainnet,
            Some("Alpha"),
            3,
            1_700_000_000_999,
        )
        .unwrap();
        let lower_path = pre_migration_backup_path_in(
            root,
            Environment::Mainnet,
            Some("alpha"),
            3,
            1_700_000_000_999,
        )
        .unwrap();
        assert_eq!(
            alpha_path,
            root.join("backups").join(format!(
                "velo-mainnet.{expected_hash}.pre-v3-1700000000999.sqlite3"
            ))
        );
        assert_ne!(
            alpha_path.to_string_lossy().to_ascii_lowercase(),
            lower_path.to_string_lossy().to_ascii_lowercase()
        );
        assert!(
            alpha_path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(
                    &pre_migration_backup_prefix(Environment::Mainnet, Some("Alpha")).unwrap()
                )
        );
        assert!(
            pre_migration_backup_filename(Environment::Testnet, Some("../escape"), 2, 1).is_err()
        );

        let dir =
            std::env::temp_dir().join(format!("velo-backups-dir-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let backups = ensure_backups_dir_in(&dir).unwrap();
        assert_eq!(backups, dir.join("backups"));
        assert!(backups.is_dir());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&backups).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn private_dir_and_file_reject_non_matching_types_and_enforce_permissions() {
        let dir = std::env::temp_dir().join(format!("velo-priv-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        ensure_private_dir(&dir).unwrap();

        // A regular file cannot be used as a private directory.
        let file_as_dir = dir.join("not-a-dir");
        ensure_private_file(&file_as_dir).unwrap();
        assert!(ensure_private_dir(&file_as_dir).is_err());

        // A directory cannot be opened as a private file.
        let subdir = dir.join("sub");
        ensure_private_dir(&subdir).unwrap();
        assert!(ensure_private_file(&subdir).is_err());
        assert!(open_private_append(&subdir).is_err());

        // `ensure_private_file_if_exists` is a no-op when absent and validates when present.
        let absent = dir.join("absent-wal");
        ensure_private_file_if_exists(&absent).unwrap();
        assert!(!absent.exists());
        ensure_private_file_if_exists(&file_as_dir).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::{PermissionsExt, symlink};

            assert_eq!(
                fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                fs::metadata(&file_as_dir).unwrap().permissions().mode() & 0o777,
                0o600
            );

            // Broad permissions on an existing migrated file are tightened via the open handle.
            let migrated = dir.join("migrated.sqlite3");
            fs::write(&migrated, b"db").unwrap();
            fs::set_permissions(&migrated, fs::Permissions::from_mode(0o644)).unwrap();
            ensure_private_file(&migrated).unwrap();
            assert_eq!(
                fs::metadata(&migrated).unwrap().permissions().mode() & 0o777,
                0o600
            );

            // Symlinks are rejected for both directories and files.
            let dir_link = dir.join("dir-link");
            symlink(&subdir, &dir_link).unwrap();
            assert!(ensure_private_dir(&dir_link).is_err());

            let file_link = dir.join("file-link");
            symlink(&migrated, &file_link).unwrap();
            assert!(ensure_private_file(&file_link).is_err());
            assert!(open_private_append(&file_link).is_err());
            assert!(ensure_private_file_if_exists(&file_link).is_err());
        }

        let _ = fs::remove_dir_all(&dir);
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
