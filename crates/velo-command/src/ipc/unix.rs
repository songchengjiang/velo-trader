use std::{
    env,
    fs::{self, TryLockError},
    io::{self, Read, Seek, SeekFrom, Write},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    },
    path::{Path, PathBuf},
};

use tokio::net::{UnixListener, UnixStream};

use super::Endpoint;

pub type LocalClient = UnixStream;
pub type LocalConnection = UnixStream;
pub type SyncLocalClient = std::os::unix::net::UnixStream;

pub struct LocalListener {
    socket: Option<UnixListener>,
    path: PathBuf,
    identity: (u64, u64),
    lifetime_lock: Option<fs::File>,
}

impl LocalListener {
    /// Binds the environment socket in a private, runtime-only location.
    pub fn bind(endpoint: &Endpoint) -> io::Result<Self> {
        let path = socket_path(endpoint, true)?;
        let _binding = lock_socket_parent(&path)?;
        let lock_path = lock_path_for_socket(&path);
        let lock_preexisted = lock_path.try_exists()?;
        let mut lifetime_lock = acquire_lifetime_lock(&path)?;
        let cleanup_new_lock = |lock_file: fs::File| {
            // Remove a newly created lockfile while still holding `lock_socket_parent` and
            // before releasing `lifetime_lock` so a subsequent retry does not mistake an
            // existing legacy pre-PR4 socket for a PR4+ lifecycle socket.
            if !lock_preexisted {
                let _ = fs::remove_file(&lock_path);
            }
            drop(lock_file);
        };
        let recorded_identity = match read_recorded_socket_identity(&mut lifetime_lock) {
            Ok(identity) => identity,
            Err(error) => {
                cleanup_new_lock(lifetime_lock);
                return Err(error);
            }
        };
        if let Err(error) = remove_stale_socket(&path, recorded_identity) {
            cleanup_new_lock(lifetime_lock);
            return Err(error);
        }
        let socket = match UnixListener::bind(&path) {
            Ok(socket) => socket,
            Err(error) => {
                cleanup_new_lock(lifetime_lock);
                return Err(error);
            }
        };
        let identity = match socket_identity(&path) {
            Ok(identity) => identity,
            Err(error) => {
                drop(socket);
                cleanup_new_lock(lifetime_lock);
                return Err(error);
            }
        };
        if let Err(error) = fs::set_permissions(&path, fs::Permissions::from_mode(0o600)) {
            drop(socket);
            if socket_identity(&path).is_ok_and(|id| id == identity) {
                let _ = fs::remove_file(&path);
            }
            cleanup_new_lock(lifetime_lock);
            return Err(error);
        }
        if let Err(error) = write_recorded_socket_identity(&mut lifetime_lock, identity) {
            drop(socket);
            if socket_identity(&path).is_ok_and(|id| id == identity) {
                let _ = fs::remove_file(&path);
            }
            cleanup_new_lock(lifetime_lock);
            return Err(error);
        }
        Ok(Self {
            socket: Some(socket),
            path,
            identity,
            lifetime_lock: Some(lifetime_lock),
        })
    }

    pub async fn accept(&mut self) -> io::Result<LocalConnection> {
        let socket = self.socket.as_ref().expect("listener socket is active");
        loop {
            let (connection, _) = socket.accept().await?;
            if verify_peer(&connection).is_ok() {
                return Ok(connection);
            }
        }
    }
}

impl Drop for LocalListener {
    fn drop(&mut self) {
        let _binding = lock_socket_parent(&self.path).ok();
        drop(self.socket.take());
        if socket_identity(&self.path).is_ok_and(|identity| identity == self.identity) {
            let _ = fs::remove_file(&self.path);
        }
        // Truncate the recorded `(dev, ino)` provenance record while still holding both
        // `lock_socket_parent` and `lifetime_lock` so a clean PR4 stop followed by a rollback to
        // a legacy pre-PR4 daemon cannot match stale provenance.
        if let Some(lock_file) = self.lifetime_lock.as_mut() {
            clear_recorded_socket_identity(lock_file);
        }
        // Release the exclusive lifetime lock before releasing `lock_socket_parent`.
        // Intentionally do not unlink `<endpoint>.lock` to prevent flock unlink-inode races.
        drop(self.lifetime_lock.take());
    }
}

pub async fn connect(endpoint: &Endpoint) -> io::Result<LocalClient> {
    let connection = UnixStream::connect(socket_path(endpoint, false)?).await?;
    verify_peer(&connection)?;
    Ok(connection)
}

/// Checks whether a listener is currently bound to `endpoint` without blocking on a full accept queue.
pub async fn endpoint_in_use(endpoint: &Endpoint) -> io::Result<bool> {
    let path = match socket_path(endpoint, false) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if lifetime_lock_held(&path)? {
        return Ok(true);
    }
    // Fall back to a bounded non-blocking connect probe only for legacy pre-PR4 daemons without
    // a sibling `<endpoint>.lock` file.
    match tokio::time::timeout(
        std::time::Duration::from_millis(50),
        UnixStream::connect(&path),
    )
    .await
    {
        Ok(Ok(_)) => Ok(true),
        Ok(Err(error))
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            Ok(false)
        }
        Ok(Err(error)) if error.kind() == io::ErrorKind::WouldBlock => Ok(true),
        Ok(Err(error)) => Err(error),
        Err(_) => Ok(true),
    }
}

pub fn connect_sync(endpoint: &Endpoint) -> io::Result<SyncLocalClient> {
    let stream = std::os::unix::net::UnixStream::connect(socket_path(endpoint, false)?)?;
    stream.set_nonblocking(true)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;
    let result: io::Result<std::os::unix::net::UnixStream> = (|| {
        let _guard = runtime.enter();
        let async_stream = UnixStream::from_std(stream)?;
        verify_peer(&async_stream)?;
        async_stream.into_std()
    })();
    if tokio::runtime::Handle::try_current().is_ok() {
        runtime.shutdown_background();
    } else {
        drop(runtime);
    }
    let stream = result?;
    stream.set_nonblocking(false)?;
    Ok(stream)
}

fn current_uid() -> u32 {
    // SAFETY: geteuid takes no arguments and returns the OS identity of this process.
    unsafe { libc::geteuid() }
}

fn verify_peer(socket: &UnixStream) -> io::Result<()> {
    if socket.peer_cred()?.uid() != current_uid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "IPC peer belongs to a different OS user",
        ));
    }
    Ok(())
}

fn socket_path(endpoint: &Endpoint, create: bool) -> io::Result<PathBuf> {
    let base = env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    let uid = current_uid();
    let directory = base.join(format!("velo-ipc-{uid}"));
    if create {
        match fs::DirBuilder::new().mode(0o700).create(&directory) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    let info = directory.symlink_metadata()?;
    if !info.is_dir() || info.uid() != uid || info.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "IPC runtime directory must be private and owned by the current user",
        ));
    }
    Ok(directory.join(format!("{}.sock", endpoint.name())))
}

fn lock_socket_parent(path: &Path) -> io::Result<fs::File> {
    // Lock the directory handle during bind/unlink to serialize stale socket replacement.
    let directory = fs::File::open(path.parent().expect("runtime socket has a parent"))?;
    directory.lock()?;
    Ok(directory)
}

fn lock_path_for_socket(socket_path: &Path) -> PathBuf {
    socket_path.with_extension("lock")
}

/// Opens and exclusively locks `<endpoint>.lock` in the verified `0o700` socket directory so
/// singleton ownership never relies on `connect()` under a full Unix/macOS accept queue.
fn acquire_lifetime_lock(socket_path: &Path) -> io::Result<fs::File> {
    let lock_path = lock_path_for_socket(socket_path);
    let lock_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&lock_path)?;
    let meta = lock_file.metadata()?;
    if !meta.is_file() || meta.uid() != current_uid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "IPC lifetime lockfile must be a regular file owned by the current user",
        ));
    }
    lock_file.set_permissions(fs::Permissions::from_mode(0o600))?;
    match lock_file.try_lock() {
        Ok(()) => Ok(lock_file),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "IPC endpoint is already locked by a live listener",
        )),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

/// Checks via a non-blocking shared `flock` whether a live `LocalListener` holds `<endpoint>.lock`.
fn lifetime_lock_held(socket_path: &Path) -> io::Result<bool> {
    let _binding = match lock_socket_parent(socket_path) {
        Ok(binding) => binding,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let lock_path = lock_path_for_socket(socket_path);
    let lock_file = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&lock_path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let meta = lock_file.metadata()?;
    if !meta.is_file() || meta.uid() != current_uid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "IPC lifetime lockfile must be a regular file owned by the current user",
        ));
    }
    match lock_file.try_lock_shared() {
        Ok(()) => {
            drop(lock_file);
            Ok(false)
        }
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

fn socket_identity(path: &Path) -> io::Result<(u64, u64)> {
    let info = path.symlink_metadata()?;
    if !info.file_type().is_socket() || info.uid() != current_uid() {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "IPC path is not a socket owned by the current user",
        ));
    }
    Ok((info.dev(), info.ino()))
}

fn read_recorded_socket_identity(lock_file: &mut fs::File) -> io::Result<Option<(u64, u64)>> {
    lock_file.seek(SeekFrom::Start(0))?;
    let mut content = String::new();
    lock_file.read_to_string(&mut content)?;
    let trimmed = content.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let Some((dev, ino)) = trimmed.split_once(':') else {
        return Ok(None);
    };
    match (dev.parse::<u64>(), ino.parse::<u64>()) {
        (Ok(dev), Ok(ino)) => Ok(Some((dev, ino))),
        _ => Ok(None),
    }
}

fn write_recorded_socket_identity(
    lock_file: &mut fs::File,
    identity: (u64, u64),
) -> io::Result<()> {
    lock_file.seek(SeekFrom::Start(0))?;
    lock_file.set_len(0)?;
    writeln!(lock_file, "{}:{}", identity.0, identity.1)?;
    lock_file.flush()
}

fn clear_recorded_socket_identity(lock_file: &mut fs::File) {
    let _ = lock_file.seek(SeekFrom::Start(0));
    let _ = lock_file.set_len(0);
    let _ = lock_file.flush();
}

fn remove_stale_socket(path: &Path, recorded_identity: Option<(u64, u64)>) -> io::Result<()> {
    let identity = match socket_identity(path) {
        Ok(identity) => identity,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    match probe_unix_socket_nonblocking(path) {
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
            #[cfg(target_os = "macos")]
            if recorded_identity != Some(identity) {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!(
                        "existing legacy IPC socket at '{}' could not be proven stale on macOS; \
                         stop the legacy velod or remove the stale socket file",
                        path.display()
                    ),
                ));
            }
            #[cfg(not(target_os = "macos"))]
            let _ = recorded_identity;

            if socket_identity(path)? == identity {
                return fs::remove_file(path);
            }
            Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "IPC endpoint changed while checking it",
            ))
        }
        Err(error)
            if error.kind() == io::ErrorKind::WouldBlock
                || error.raw_os_error() == Some(libc::EINPROGRESS) =>
        {
            Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "IPC socket already has a listener",
            ))
        }
        Err(error) => Err(error),
        Ok(()) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "IPC socket already has a listener",
        )),
    }
}

/// Performs a non-blocking `AF_UNIX` connect probe so stale-socket checks never stall behind a
/// full accept queue while holding the parent directory lock.
fn probe_unix_socket_nonblocking(path: &Path) -> io::Result<()> {
    let bytes = path.as_os_str().as_bytes();
    // SAFETY: sockaddr_un is a plain C struct safe to zero-initialize.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.is_empty() || bytes.len() >= addr.sun_path.len() || bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "IPC socket path exceeds sockaddr_un length limit",
        ));
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    for (dst, &src) in addr.sun_path.iter_mut().zip(bytes) {
        *dst = src as libc::c_char;
    }

    // SAFETY: AF_UNIX/SOCK_STREAM socket creation returns a fresh fd or -1.
    let raw_fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if raw_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw_fd` was just returned by `socket` and is exclusively owned here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

    // SAFETY: Setting FD_CLOEXEC and O_NONBLOCK on our owned socket fd is valid on all Unix OSes.
    unsafe {
        if libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
            return Err(io::Error::last_os_error());
        }
        let flags = libc::fcntl(fd.as_raw_fd(), libc::F_GETFL);
        if flags < 0 || libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
            return Err(io::Error::last_os_error());
        }
    }

    let addr_len =
        (std::mem::offset_of!(libc::sockaddr_un, sun_path) + bytes.len() + 1) as libc::socklen_t;
    // SAFETY: `addr` is properly initialized and nul-terminated with length `addr_len`.
    let rc = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            (&raw const addr).cast::<libc::sockaddr>(),
            addr_len,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Environment;

    #[tokio::test(flavor = "current_thread")]
    async fn lifetime_lock_enforces_singleton_without_unlinking_under_non_accepting_backlog() {
        let namespace = format!("unix-lock-singleton-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let listener = LocalListener::bind(&endpoint).unwrap();
        let path = listener.path.clone();
        let identity = listener.identity;
        let lock_path = lock_path_for_socket(&path);

        assert!(path.exists());
        assert!(lock_path.is_file());
        assert_eq!(
            fs::metadata(&lock_path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        // Queue connections without accepting so the kernel accept queue is busy.
        let mut queued = Vec::new();
        for _ in 0..8 {
            if let Ok(Ok(stream)) = tokio::time::timeout(
                std::time::Duration::from_millis(25),
                UnixStream::connect(&path),
            )
            .await
            {
                queued.push(stream);
            }
        }

        // Second bind MUST fail with AddrInUse via the lifetime lock without unlinking the socket.
        let Err(duplicate) = LocalListener::bind(&endpoint) else {
            panic!("second bind must fail with AddrInUse while lifetime lock is held");
        };
        assert_eq!(duplicate.kind(), io::ErrorKind::AddrInUse);
        assert_eq!(socket_identity(&path).unwrap(), identity);
        assert!(endpoint_in_use(&endpoint).await.unwrap());

        drop((queued, listener));
        assert!(!endpoint_in_use(&endpoint).await.unwrap());
        assert!(!path.exists());
        assert!(
            lock_path.exists(),
            "lifetime lockfile must stay on disk to prevent unlink-inode races"
        );

        // Re-binding succeeds cleanly after the previous listener dropped.
        let rebound = LocalListener::bind(&endpoint).unwrap();
        assert!(endpoint_in_use(&endpoint).await.unwrap());
        drop(rebound);
        assert!(!endpoint_in_use(&endpoint).await.unwrap());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pr4_crashed_stale_socket_matching_recorded_identity_is_cleaned_up_on_bind() {
        let namespace = format!("unix-stale-pr4-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let path = socket_path(&endpoint, true).unwrap();
        let lock_path = lock_path_for_socket(&path);
        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(&lock_path);

        // Simulate a crashed PR4+ daemon: `<endpoint>.sock` remains on disk and `<endpoint>.lock`
        // contains its matching `(dev, ino)` while the OS released the flock upon process crash.
        let stale = std::os::unix::net::UnixListener::bind(&path).unwrap();
        drop(stale);
        let stale_identity = socket_identity(&path).unwrap();
        let mut lock_file = acquire_lifetime_lock(&path).unwrap();
        write_recorded_socket_identity(&mut lock_file, stale_identity).unwrap();
        drop(lock_file);

        assert!(path.exists());
        assert!(lock_path.exists());
        assert!(!endpoint_in_use(&endpoint).await.unwrap());

        let listener = LocalListener::bind(&endpoint).unwrap();
        assert!(endpoint_in_use(&endpoint).await.unwrap());
        drop(listener);
        assert!(!endpoint_in_use(&endpoint).await.unwrap());
        assert_eq!(fs::metadata(&lock_path).unwrap().len(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pr4_clean_stop_then_legacy_rollback_socket_is_protected_on_macos() {
        let namespace = format!("unix-rollback-legacy-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let path = socket_path(&endpoint, true).unwrap();
        let lock_path = lock_path_for_socket(&path);
        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(&lock_path);

        // 1. PR4+ start followed by clean PR4+ stop leaves an empty `<endpoint>.lock` on disk.
        let initial = LocalListener::bind(&endpoint).unwrap();
        drop(initial);
        assert!(!path.exists());
        assert!(lock_path.exists());
        assert_eq!(fs::metadata(&lock_path).unwrap().len(), 0);

        // 2. Rollback to a legacy pre-PR4 daemon binding `<endpoint>.sock` without touching `.lock`.
        let legacy = std::os::unix::net::UnixListener::bind(&path).unwrap();
        drop(legacy);
        assert!(path.exists());

        #[cfg(target_os = "macos")]
        {
            let Err(err) = LocalListener::bind(&endpoint) else {
                panic!(
                    "macOS must refuse to unlink legacy rollback socket whose inode is not recorded in .lock"
                );
            };
            assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
            assert!(
                err.to_string()
                    .contains("could not be proven stale on macOS")
            );
            assert!(
                path.exists(),
                "legacy rollback socket must not be unlinked on macOS"
            );
            assert_eq!(
                fs::metadata(&lock_path).unwrap().len(),
                0,
                "existing empty lockfile must remain untouched on refusal"
            );
            let _ = fs::remove_file(&path);
        }

        #[cfg(not(target_os = "macos"))]
        {
            let listener = LocalListener::bind(&endpoint).unwrap();
            assert!(endpoint_in_use(&endpoint).await.unwrap());
            drop(listener);
            assert!(!endpoint_in_use(&endpoint).await.unwrap());
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn legacy_socket_without_lockfile_refuses_unlink_on_macos_and_cleans_up_new_lock() {
        let namespace = format!("unix-stale-legacy-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let path = socket_path(&endpoint, true).unwrap();
        let lock_path = lock_path_for_socket(&path);
        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(&lock_path);

        // Create a legacy socket with NO pre-existing `<endpoint>.lock` file.
        let stale = std::os::unix::net::UnixListener::bind(&path).unwrap();
        drop(stale);
        assert!(path.exists());
        assert!(!lock_path.exists());

        #[cfg(target_os = "macos")]
        {
            for _ in 0..2 {
                let Err(err) = LocalListener::bind(&endpoint) else {
                    panic!("macOS must refuse to unlink ambiguous legacy socket without lockfile");
                };
                assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
                assert!(
                    err.to_string()
                        .contains("could not be proven stale on macOS")
                );
                assert!(path.exists(), "legacy socket must not be unlinked on macOS");
                assert!(
                    !lock_path.exists(),
                    "newly created lockfile must be removed on refusal so retries stay protected"
                );
            }
            let _ = fs::remove_file(&path);
        }

        #[cfg(not(target_os = "macos"))]
        {
            let listener = LocalListener::bind(&endpoint).unwrap();
            assert!(endpoint_in_use(&endpoint).await.unwrap());
            drop(listener);
            assert!(!endpoint_in_use(&endpoint).await.unwrap());
        }
    }
}
