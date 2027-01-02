// SPDX-License-Identifier: MIT OR Apache-2.0
//! Cross-platform persistent data directory helpers for Velo state and daemon logs.

use crate::{
    ipc::{namespace_hash, validate_namespace},
    protocol::Environment,
};
use std::{
    env,
    ffi::OsStr,
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

/// Default maximum daemon log size before startup rotation (10 MiB).
pub const DEFAULT_LOG_ROTATE_BYTES: u64 = 10 * 1024 * 1024;

fn io_err(
    kind: io::ErrorKind,
    msg: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> io::Error {
    io::Error::new(kind, msg)
}

/// Resolves `<velo_data_dir>` from `VELO_DATA_DIR`, falling back to `~/.velo` or `%LOCALAPPDATA%\velo`.
pub fn velo_data_dir() -> io::Result<PathBuf> {
    let override_dir = env::var_os("VELO_DATA_DIR");
    #[cfg(windows)]
    let fallback = env::var_os("LOCALAPPDATA")
        .filter(|v| !v.is_empty())
        .or_else(|| {
            env::var_os("USERPROFILE")
                .filter(|v| !v.is_empty())
                .map(|h| {
                    PathBuf::from(h)
                        .join("AppData")
                        .join("Local")
                        .into_os_string()
                })
        });
    #[cfg(not(windows))]
    let fallback = env::var_os("HOME").filter(|v| !v.is_empty());
    velo_data_dir_from(override_dir.as_deref(), fallback.as_deref())
}

/// Pure helper for resolving `<velo_data_dir>` from explicit override / platform base values.
pub fn velo_data_dir_from(
    override_dir: Option<&OsStr>,
    fallback_root: Option<&OsStr>,
) -> io::Result<PathBuf> {
    if let Some(dir) = override_dir.filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(dir));
    }
    let root = fallback_root.filter(|v| !v.is_empty()).ok_or_else(|| {
        io_err(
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
        Ok(ns) if ns.is_empty() => Ok(None),
        Ok(ns) => {
            validate_namespace(&ns)?;
            Ok(Some(ns))
        }
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(io_err(
            io::ErrorKind::InvalidInput,
            "VELO_IPC_NAMESPACE must contain 1 to 64 ASCII letters, digits, hyphens, or underscores",
        )),
    }
}

fn with_env_ctx<T>(f: impl FnOnce(&Path, Option<&str>) -> io::Result<T>) -> io::Result<T> {
    let (dir, ns) = (velo_data_dir()?, current_ipc_namespace()?);
    f(&dir, ns.as_deref())
}
fn ns_suffix(ns: Option<&str>) -> io::Result<String> {
    match ns.filter(|s| !s.is_empty()) {
        Some(s) => Ok(format!(".{}", namespace_hash(s)?)),
        None => Ok(String::new()),
    }
}

pub fn velot_log_path() -> io::Result<PathBuf> {
    with_env_ctx(velot_log_path_in)
}

pub fn velot_log_path_in(data_dir: &Path, namespace: Option<&str>) -> io::Result<PathBuf> {
    Ok(data_dir
        .join("logs")
        .join(format!("velot{}.log", ns_suffix(namespace)?)))
}

pub fn daemon_log_path(environment: Environment) -> io::Result<PathBuf> {
    with_env_ctx(|d, ns| daemon_log_path_in(d, environment, ns))
}
pub fn daemon_log_path_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<PathBuf> {
    if environment == Environment::Backtest {
        return velot_log_path_in(data_dir, namespace);
    }
    Ok(data_dir
        .join("logs")
        .join(format!("velod-{environment}{}.log", ns_suffix(namespace)?)))
}
pub fn velot_lock_path() -> io::Result<PathBuf> {
    with_env_ctx(velot_lock_path_in)
}

pub fn velot_lock_path_in(data_dir: &Path, namespace: Option<&str>) -> io::Result<PathBuf> {
    Ok(data_dir
        .join("locks")
        .join(format!("velot{}.lock", ns_suffix(namespace)?)))
}

pub fn daemon_lock_path(environment: Environment) -> io::Result<PathBuf> {
    with_env_ctx(|d, ns| daemon_lock_path_in(d, environment, ns))
}
pub fn daemon_lock_path_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<PathBuf> {
    if environment == Environment::Backtest {
        return velot_lock_path_in(data_dir, namespace);
    }
    Ok(data_dir.join("logs").join(format!(
        ".velod-{environment}{}.lock",
        ns_suffix(namespace)?
    )))
}

fn open_launch_lock_file(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<File> {
    let lock_path = daemon_lock_path_in(data_dir, environment, namespace)?;
    ensure_private_dir(data_dir)?;
    if let Some(logs_dir) = lock_path.parent() {
        ensure_private_dir(logs_dir)?;
    }
    open_verified_private_file(&lock_path, false)
}

pub fn acquire_daemon_launch_lock(environment: Environment) -> io::Result<File> {
    with_env_ctx(|d, ns| acquire_daemon_launch_lock_in(d, environment, ns))
}
pub fn acquire_daemon_launch_lock_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<File> {
    let file = open_launch_lock_file(data_dir, environment, namespace)?;
    file.lock()?;
    Ok(file)
}
pub fn try_acquire_daemon_launch_lock_in(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
) -> io::Result<Option<File>> {
    let file = open_launch_lock_file(data_dir, environment, namespace)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(error)) => Err(error),
    }
}

/// Ensures `path` exists as a private, non-symlink directory (`0o700` owned by current user on Unix).
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                match fs::symlink_metadata(parent) {
                    Ok(m) if m.is_dir() => {}
                    Ok(_) => {
                        return Err(io_err(
                            io::ErrorKind::AlreadyExists,
                            format!("parent path {} is not a directory", parent.display()),
                        ));
                    }
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        fs::create_dir_all(parent)?
                    }
                    Err(err) => return Err(err),
                }
            }
            #[cfg(unix)]
            let res = {
                use std::os::unix::fs::DirBuilderExt;
                fs::DirBuilder::new().mode(0o700).create(path)
            };
            #[cfg(not(unix))]
            let res = fs::create_dir(path);
            if let Err(err) = res
                && err.kind() != io::ErrorKind::AlreadyExists
            {
                return Err(err);
            }
            fs::symlink_metadata(path)?
        }
        Err(e) => return Err(e),
    };
    if is_link(&meta) {
        return Err(io_err(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to use symlink {} as a Velo private directory",
                path.display()
            ),
        ));
    }
    if !meta.is_dir() {
        return Err(io_err(
            io::ErrorKind::InvalidInput,
            format!("expected {} to be a directory", path.display()),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if meta.uid() != current_uid() {
            return Err(io_err(
                io::ErrorKind::PermissionDenied,
                format!(
                    "Velo directory {} must be owned by the current OS user",
                    path.display()
                ),
            ));
        }
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn ensure_parent_dir(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        ensure_private_dir(parent)?;
    }
    Ok(())
}
/// Offline diagnostics must never create a missing file or change permissions.
pub fn read_private_file(path: &Path) -> io::Result<File> {
    check_regular_file(path, &fs::symlink_metadata(path)?)?;
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.custom_flags(0x00200000); // FILE_FLAG_OPEN_REPARSE_POINT
    }
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    check_regular_file(path, &meta)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != current_uid() || meta.nlink() != 1 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
        };
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: the File owns the handle throughout the call, and info is writable.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if info.nNumberOfLinks != 1 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    Ok(file)
}

pub fn is_link(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if meta.file_attributes() & 0x400 != 0 {
            return true;
        }
    }
    meta.file_type().is_symlink()
}
fn check_regular_file(path: &Path, meta: &fs::Metadata) -> io::Result<()> {
    if is_link(meta) {
        return Err(io_err(
            io::ErrorKind::PermissionDenied,
            format!("refusing to use symlink {}", path.display()),
        ));
    }
    if !meta.is_file() {
        return Err(io_err(
            io::ErrorKind::InvalidInput,
            format!("expected {} to be a regular file", path.display()),
        ));
    }
    Ok(())
}

pub fn open_private_append(path: &Path) -> io::Result<File> {
    ensure_parent_dir(path)?;
    open_verified_private_file(path, true)
}
pub fn open_private_read_write(path: &Path) -> io::Result<File> {
    ensure_parent_dir(path)?;
    open_verified_private_file(path, false)
}
pub fn ensure_private_file(path: &Path) -> io::Result<()> {
    open_private_read_write(path).map(|_| ())
}
pub fn ensure_private_file_if_exists(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            check_regular_file(path, &meta)?;
            open_verified_private_file(path, false).map(|_| ())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn open_verified_private_file(path: &Path, append: bool) -> io::Result<File> {
    match fs::symlink_metadata(path) {
        Ok(meta) => check_regular_file(path, &meta)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let mut opts = OpenOptions::new();
    opts.create(true);
    if append {
        opts.append(true);
    } else {
        opts.read(true).write(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.custom_flags(0x00200000);
    }
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    check_regular_file(path, &meta)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if meta.uid() != current_uid() || meta.nlink() != 1 {
            return Err(io_err(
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
// SAFETY: geteuid takes no arguments and returns the effective UID of this process.
fn current_uid() -> u32 {
    unsafe { libc::geteuid() }
}

/// Rotates `log_path` to `<log_path>.1` when its size strictly exceeds `max_bytes`.
pub fn rotate_log_if_needed(log_path: &Path, max_bytes: u64) -> io::Result<bool> {
    let meta = match fs::symlink_metadata(log_path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    if is_link(&meta) || !meta.is_file() {
        return Err(io_err(
            io::ErrorKind::PermissionDenied,
            format!("refusing to rotate non-regular log {}", log_path.display()),
        ));
    }
    if meta.len() <= max_bytes {
        return Ok(false);
    }
    let backup = rotated_log_path(log_path);
    if let Ok(m) = fs::symlink_metadata(&backup)
        && (is_link(&m) || !m.is_file())
    {
        return Err(io_err(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to overwrite non-regular backup log {}",
                backup.display()
            ),
        ));
    }
    fs::rename(log_path, &backup)?;
    Ok(true)
}

/// Computes the `.1` backup path for a daemon log file.
pub fn rotated_log_path(log_path: &Path) -> PathBuf {
    let mut backup = log_path.as_os_str().to_os_string();
    backup.push(".1");
    PathBuf::from(backup)
}

#[cfg(test)]
mod tests {
    #[test]
    fn historical_launch_paths_are_separate_and_namespace_sensitive() {
        let root = Path::new("root");
        assert_eq!(
            velot_log_path_in(root, None).unwrap(),
            root.join("logs/velot.log")
        );
        assert_eq!(
            velot_lock_path_in(root, None).unwrap(),
            root.join("locks/velot.lock")
        );
        for ns in [None, Some("Alpha"), Some("alpha")] {
            assert_eq!(
                daemon_lock_path_in(root, Environment::Backtest, ns).unwrap(),
                velot_lock_path_in(root, ns).unwrap()
            );
            assert_eq!(
                daemon_log_path_in(root, Environment::Backtest, ns).unwrap(),
                velot_log_path_in(root, ns).unwrap()
            );
        }
        for path in [velot_log_path_in, velot_lock_path_in] {
            assert_ne!(
                path(root, Some("Alpha")).unwrap(),
                path(root, Some("alpha")).unwrap()
            );
        }
    }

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
    fn daemon_log_and_lock_paths_hash_namespaces_and_separate_case_variants() {
        let root = Path::new("/velo-root");
        assert_eq!(
            daemon_log_path_in(root, Environment::Paper, None).unwrap(),
            root.join("logs").join("velod-paper.log")
        );
        assert_eq!(
            daemon_lock_path_in(root, Environment::Paper, None).unwrap(),
            root.join("logs").join(".velod-paper.lock")
        );

        let upper_log = daemon_log_path_in(root, Environment::Paper, Some("Alpha")).unwrap();
        let lower_log = daemon_log_path_in(root, Environment::Paper, Some("alpha")).unwrap();
        let upper_lock = daemon_lock_path_in(root, Environment::Paper, Some("Alpha")).unwrap();
        let lower_lock = daemon_lock_path_in(root, Environment::Paper, Some("alpha")).unwrap();

        assert_ne!(
            upper_log.to_string_lossy().to_ascii_lowercase(),
            lower_log.to_string_lossy().to_ascii_lowercase()
        );
        assert_ne!(
            upper_lock.to_string_lossy().to_ascii_lowercase(),
            lower_lock.to_string_lossy().to_ascii_lowercase()
        );

        let expected_hash = namespace_hash("Alpha").unwrap();
        assert_eq!(
            upper_log,
            root.join("logs")
                .join(format!("velod-paper.{expected_hash}.log"))
        );

        assert!(daemon_log_path_in(root, Environment::Paper, Some("bad.ns")).is_err());
        assert!(daemon_lock_path_in(root, Environment::Paper, Some("../escape")).is_err());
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
