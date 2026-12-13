use std::{
    collections::HashSet,
    ffi::OsStr,
    fs, io,
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex},
};

use velo_command::data_dir::ensure_private_dir;

pub(super) fn sqlite_sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

static ACTIVE_DB_LOCKS: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

pub(super) enum DbLockError {
    InUse(String),
    InvalidPath(String),
    InvalidLockFile(String),
    Io(io::Error),
}

/// Validated, canonically resolved file-backed SQLite database path.
///
/// All ownership locking (`.velo.lock` + `ACTIVE_DB_LOCKS`), path equality checks, SQLite
/// opens, and sidecar derivations (`-wal`, `-shm`, `-journal`) operate strictly on a single
/// [`ResolvedDbPath`] so Windows filename aliases (trailing `.`, trailing `' '`, `:`, case
/// variants, 8.3 short names, `\\?\` prefixes) can never bypass exclusive ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ResolvedDbPath {
    pub(super) canonical_path: PathBuf,
    lock_key: PathBuf,
}

#[derive(Debug)]
pub(super) enum DbPathError {
    InvalidPath(String),
    Symlink(String),
    NotRegularFile(String),
    HardLink(String),
    Io(io::Error),
}

pub(super) fn db_parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
fn is_windows_reserved_device_name(stem: &str) -> bool {
    let upper = stem.trim_end_matches(' ').to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "COM\u{00B9}"
            | "COM\u{00B2}"
            | "COM\u{00B3}"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
            | "LPT\u{00B9}"
            | "LPT\u{00B2}"
            | "LPT\u{00B3}"
    )
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
pub(super) fn validate_windows_path_component(name: &str) -> Result<(), String> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(format!("invalid Windows path component '{name}'"));
    }
    if name.ends_with('.') || name.ends_with(' ') {
        return Err(format!(
            "invalid Windows path component '{name}': trailing '.' or ASCII space aliases another path"
        ));
    }
    if name.contains(':') {
        return Err(format!(
            "invalid Windows path component '{name}': ':' is disallowed (NTFS alternate data stream / drive alias)"
        ));
    }
    if name
        .chars()
        .any(|c| c.is_control() || matches!(c, '<' | '>' | '"' | '/' | '\\' | '|' | '?' | '*'))
    {
        return Err(format!(
            "invalid Windows path component '{name}': contains disallowed control or path characters"
        ));
    }
    let stem = name.split('.').next().unwrap_or(name);
    if is_windows_reserved_device_name(stem) {
        return Err(format!(
            "invalid Windows path component '{name}': reserved Windows device name"
        ));
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn validate_windows_path_components(path: &Path) -> Result<(), String> {
    for component in path.components() {
        if let std::path::Component::Normal(segment) = component {
            let segment_str = segment.to_str().ok_or_else(|| {
                format!(
                    "path component in '{}' is not valid Unicode",
                    path.display()
                )
            })?;
            validate_windows_path_component(segment_str)?;
        }
    }
    Ok(())
}

fn file_hard_link_count_from_file(file: &fs::File) -> io::Result<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(file.metadata()?.nlink())
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
        };
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(u64::from(info.nNumberOfLinks))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = file;
        Ok(1)
    }
}

fn check_open_file_not_hard_linked(
    file: &fs::File,
    path: &Path,
    label: &str,
) -> Result<(), DbPathError> {
    let links = file_hard_link_count_from_file(file).map_err(DbPathError::Io)?;
    if links > 1 {
        return Err(DbPathError::HardLink(format!(
            "refusing to use hard-linked {label} '{}' (link count = {links})",
            path.display()
        )));
    }
    Ok(())
}

fn check_file_not_hard_linked(path: &Path, label: &str) -> Result<(), DbPathError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(DbPathError::Io(err)),
    };
    if meta.file_type().is_symlink() {
        return Err(DbPathError::Symlink(format!(
            "refusing to use symlink {label} '{}'",
            path.display()
        )));
    }
    if !meta.is_file() {
        return Err(DbPathError::NotRegularFile(format!(
            "{label} '{}' is not a regular file",
            path.display()
        )));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let links = meta.nlink();
        if links > 1 {
            return Err(DbPathError::HardLink(format!(
                "refusing to use hard-linked {label} '{}' (link count = {links})",
                path.display()
            )));
        }
        Ok(())
    }

    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ,
            FILE_SHARE_WRITE,
        };
        let file = match fs::OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
        {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(DbPathError::Io(err)),
        };
        let handle_meta = file.metadata().map_err(DbPathError::Io)?;
        if handle_meta.file_type().is_symlink() {
            return Err(DbPathError::Symlink(format!(
                "refusing to use symlink {label} '{}'",
                path.display()
            )));
        }
        if !handle_meta.is_file() {
            return Err(DbPathError::NotRegularFile(format!(
                "{label} '{}' is not a regular file",
                path.display()
            )));
        }
        check_open_file_not_hard_linked(&file, path, label)
    }

    #[cfg(not(any(unix, windows)))]
    {
        Ok(())
    }
}

pub(super) fn check_db_and_sidecars_not_hard_linked(
    db_path: &Path,
    db_label: &str,
) -> Result<(), DbPathError> {
    check_file_not_hard_linked(db_path, db_label)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = sqlite_sidecar_path(db_path, suffix);
        check_file_not_hard_linked(&sidecar, "SQLite sidecar file")?;
    }
    Ok(())
}

pub(super) fn validate_db_file_path(path: &Path) -> Result<&OsStr, String> {
    if path.as_os_str().is_empty() {
        return Err("database path cannot be empty".into());
    }

    // Inspect the raw OsStr BEFORE `Path::components()` normalizes away trailing `/` or `/.`.
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.contains(&0) {
            return Err(format!(
                "database path '{}' contains an embedded NUL character",
                path.display()
            ));
        }
        if matches!(
            wide.last().copied(),
            Some(c) if c == u16::from(b'/') || c == u16::from(b'\\')
        ) {
            return Err(format!(
                "database path '{}' must name a file, not a directory",
                path.display()
            ));
        }
        let tail_start = wide
            .iter()
            .rposition(|&c| c == u16::from(b'/') || c == u16::from(b'\\'))
            .map_or(0, |idx| idx + 1);
        let tail = &wide[tail_start..];
        if tail == [u16::from(b'.')] || tail == [u16::from(b'.'), u16::from(b'.')] {
            return Err(format!(
                "database path '{}' must end with a regular file name",
                path.display()
            ));
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let bytes = path.as_os_str().as_bytes();
        if bytes.contains(&0) {
            return Err(format!(
                "database path '{}' contains an embedded NUL byte",
                path.display()
            ));
        }
        if bytes.last() == Some(&b'/') {
            return Err(format!(
                "database path '{}' must name a file, not a directory",
                path.display()
            ));
        }
        let tail_start = bytes
            .iter()
            .rposition(|&b| b == b'/')
            .map_or(0, |idx| idx + 1);
        let tail = &bytes[tail_start..];
        if tail == b"." || tail == b".." {
            return Err(format!(
                "database path '{}' must end with a regular file name",
                path.display()
            ));
        }
    }

    let Some(std::path::Component::Normal(file_name)) = path.components().next_back() else {
        return Err(format!(
            "database path '{}' must end with a regular file name",
            path.display()
        ));
    };
    if file_name.is_empty() {
        return Err(format!(
            "database path '{}' has an empty file name",
            path.display()
        ));
    }

    #[cfg(windows)]
    {
        // Validate EVERY `Component::Normal` segment (not only `file_name`) so ambiguous parent
        // directories like `\\?\C:\tmp\state.\db.sqlite3` are rejected before touching disk or
        // creating directories and stripping `\\?\` can never redirect to a different directory.
        validate_windows_path_components(path)?;
    }

    Ok(file_name)
}

#[cfg(windows)]
fn strip_windows_verbatim_drive_prefix(path: &Path) -> Option<PathBuf> {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    // Matches `\\?\X:\...` where X is an ASCII drive letter.
    if wide.len() >= 7
        && wide[0] == u16::from(b'\\')
        && wide[1] == u16::from(b'\\')
        && wide[2] == u16::from(b'?')
        && wide[3] == u16::from(b'\\')
        && wide[4] <= 0x7f
        && (wide[4] as u8).is_ascii_alphabetic()
        && wide[5] == u16::from(b':')
        && wide[6] == u16::from(b'\\')
    {
        return Some(PathBuf::from(std::ffi::OsString::from_wide(&wide[4..])));
    }
    None
}

#[cfg(windows)]
fn normalize_resolved_canonical_path(path: PathBuf) -> PathBuf {
    use std::os::windows::ffi::OsStrExt;
    if let Some(stripped) = strip_windows_verbatim_drive_prefix(&path) {
        // Keep `\\?\` when near Win32 MAX_PATH (260 UTF-16 units) so sidecar/temp paths
        // (`.velo.lock`, `-journal`, `.tmp`) never exceed MAX_PATH. Because this runs on the
        // final assembled canonical path, existing and non-existing paths always normalize identically.
        if stripped.as_os_str().encode_wide().count() <= 200 {
            return stripped;
        }
    }
    path
}

#[cfg(not(windows))]
fn normalize_resolved_canonical_path(path: PathBuf) -> PathBuf {
    path
}

fn db_lock_key_from_canonical(canonical: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let normalized = strip_windows_verbatim_drive_prefix(canonical)
            .unwrap_or_else(|| canonical.to_path_buf());
        PathBuf::from(normalized.to_string_lossy().to_lowercase())
    }
    #[cfg(not(windows))]
    {
        canonical.to_path_buf()
    }
}

pub(super) fn resolve_canonical_db_path(
    path: &Path,
    create_parent: bool,
) -> Result<ResolvedDbPath, DbPathError> {
    let file_name = validate_db_file_path(path).map_err(DbPathError::InvalidPath)?;

    #[cfg(windows)]
    if path.is_relative()
        && let Ok(cwd) = std::env::current_dir()
    {
        validate_windows_path_components(&cwd).map_err(DbPathError::InvalidPath)?;
    }

    // Check `symlink_metadata` FIRST so symlinks, non-regular files, and hard-linked DB files
    // (`nlink > 1`) are refused before `fs::canonicalize` ever follows a symlink or acquires locks.
    let target_exists = match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(DbPathError::Symlink(format!(
                    "refusing to use symlink '{}'",
                    path.display()
                )));
            }
            if !meta.is_file() {
                return Err(DbPathError::NotRegularFile(format!(
                    "database path '{}' is not a regular file",
                    path.display()
                )));
            }
            check_file_not_hard_linked(path, "database file")?;
            true
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => false,
        Err(err) => return Err(DbPathError::Io(err)),
    };

    let parent = db_parent_dir(path);
    if create_parent {
        ensure_private_dir(parent).map_err(DbPathError::Io)?;
    }

    let raw_canonical = if target_exists {
        fs::canonicalize(path).map_err(DbPathError::Io)?
    } else {
        let canonical_parent = fs::canonicalize(parent).map_err(DbPathError::Io)?;
        if !fs::metadata(&canonical_parent)
            .map_err(DbPathError::Io)?
            .is_dir()
        {
            return Err(DbPathError::Io(io::Error::new(
                io::ErrorKind::NotADirectory,
                format!(
                    "database parent path '{}' is not a directory",
                    parent.display()
                ),
            )));
        }
        canonical_parent.join(file_name)
    };

    #[cfg(windows)]
    {
        // Re-validate every `Component::Normal` segment on `raw_canonical` after canonicalization
        // (catching relative paths under an ambiguous cwd or junctions pointing into an ambiguous
        // directory) BEFORE `normalize_resolved_canonical_path` ever strips `\\?\`.
        validate_windows_path_components(&raw_canonical).map_err(DbPathError::InvalidPath)?;
    }

    let canonical_path = normalize_resolved_canonical_path(raw_canonical);
    let lock_key = db_lock_key_from_canonical(&canonical_path);

    Ok(ResolvedDbPath {
        canonical_path,
        lock_key,
    })
}

pub(super) fn db_lock_path(canonical_db_path: &Path) -> PathBuf {
    sqlite_sidecar_path(canonical_db_path, ".velo.lock")
}

pub(super) fn same_resolved_db_path(a: &ResolvedDbPath, b: &ResolvedDbPath) -> bool {
    a.lock_key == b.lock_key
}

/// Shared exclusive database ownership lock guarding a SQLite file path across BOTH:
/// - In-process handles (`ACTIVE_DB_LOCKS`, keyed on canonical normalized path), and
/// - Cross-process OS exclusive locks (`std::fs::File::try_lock` on `<canonical_path>.velo.lock`,
///   using `flock` on Unix and `LockFileEx` on Windows).
///
/// The `<canonical_path>.velo.lock` file is intentionally kept on disk across drop to avoid Unix
/// `flock` unlink-inode races, and backup retention ignores `.velo.lock`.
pub(super) struct DbFileLock {
    key: PathBuf,
    file: Option<fs::File>,
}

struct InProcessKeyGuard(Option<PathBuf>);

impl Drop for InProcessKeyGuard {
    fn drop(&mut self) {
        if let Some(key) = self.0.take() {
            let mut active = ACTIVE_DB_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
            active.remove(&key);
        }
    }
}

impl DbFileLock {
    pub(super) fn try_acquire_exclusive(resolved: &ResolvedDbPath) -> Result<Self, DbLockError> {
        let lock_path = db_lock_path(&resolved.canonical_path);
        match check_file_not_hard_linked(&lock_path, "lock file") {
            Ok(()) => {}
            Err(DbPathError::InvalidPath(detail)) => return Err(DbLockError::InvalidPath(detail)),
            Err(
                DbPathError::Symlink(detail)
                | DbPathError::NotRegularFile(detail)
                | DbPathError::HardLink(detail),
            ) => {
                return Err(DbLockError::InvalidLockFile(detail));
            }
            Err(DbPathError::Io(err)) => return Err(DbLockError::Io(err)),
        }

        let key = resolved.lock_key.clone();
        {
            let mut active = ACTIVE_DB_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
            if !active.insert(key.clone()) {
                return Err(DbLockError::InUse(format!(
                    "database path '{}' is already held by an active handle or maintenance operation in this process",
                    resolved.canonical_path.display()
                )));
            }
        }
        let mut key_guard = InProcessKeyGuard(Some(key));

        let mut options = fs::OpenOptions::new();
        options.create(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&lock_path).map_err(DbLockError::Io)?;
        let file_meta = file.metadata().map_err(DbLockError::Io)?;
        if !file_meta.is_file() {
            return Err(DbLockError::InvalidLockFile(format!(
                "lock path '{}' is not a regular file",
                lock_path.display()
            )));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = file.set_permissions(fs::Permissions::from_mode(0o600));
        }

        match file.try_lock() {
            Ok(()) => {
                // Re-verify link counts strictly AFTER acquiring the exclusive lock to close
                // TOCTOU windows on both `.velo.lock` (via the already-open handle) and the
                // target DB file + existing SQLite sidecars (`-wal`, `-shm`, `-journal`).
                if let Err(err) = check_open_file_not_hard_linked(&file, &lock_path, "lock file") {
                    let _ = file.unlock();
                    return Err(match err {
                        DbPathError::InvalidPath(detail) => DbLockError::InvalidPath(detail),
                        DbPathError::Symlink(detail)
                        | DbPathError::NotRegularFile(detail)
                        | DbPathError::HardLink(detail) => DbLockError::InvalidLockFile(detail),
                        DbPathError::Io(err) => DbLockError::Io(err),
                    });
                }
                if let Err(err) =
                    check_db_and_sidecars_not_hard_linked(&resolved.canonical_path, "database file")
                {
                    let _ = file.unlock();
                    return Err(match err {
                        DbPathError::InvalidPath(detail) => DbLockError::InvalidPath(detail),
                        DbPathError::Symlink(detail)
                        | DbPathError::NotRegularFile(detail)
                        | DbPathError::HardLink(detail) => DbLockError::InvalidLockFile(detail),
                        DbPathError::Io(err) => DbLockError::Io(err),
                    });
                }
                let key = key_guard.0.take().expect("in-process key guard armed");
                Ok(Self {
                    key,
                    file: Some(file),
                })
            }
            Err(fs::TryLockError::WouldBlock) => Err(DbLockError::InUse(format!(
                "exclusive OS lock '{}' is held by another process",
                lock_path.display()
            ))),
            Err(fs::TryLockError::Error(err)) => Err(DbLockError::Io(err)),
        }
    }
}

impl Drop for DbFileLock {
    fn drop(&mut self) {
        // Release the OS exclusive lock strictly BEFORE removing the key from `ACTIVE_DB_LOCKS`
        // so another thread in the same process never races a half-closed OS file handle.
        if let Some(file) = self.file.take() {
            let _ = file.unlock();
            drop(file);
        }
        let mut active = ACTIVE_DB_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
        active.remove(&self.key);
    }
}
