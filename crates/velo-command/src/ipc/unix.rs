use std::{
    env, fs, io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
};

use tokio::net::{UnixListener, UnixStream};

use super::Endpoint;

pub type LocalClient = UnixStream;
pub type LocalConnection = UnixStream;

pub struct LocalListener {
    socket: UnixListener,
    path: PathBuf,
    identity: (u64, u64),
}

impl LocalListener {
    /// Binds the environment socket in a private, runtime-only location.
    pub fn bind(endpoint: &Endpoint) -> io::Result<Self> {
        let path = socket_path(endpoint, true)?;
        let _binding = lock_socket_parent(&path)?;
        remove_stale_socket(&path)?;
        let socket = UnixListener::bind(&path)?;
        let identity = socket_identity(&path)?;
        let listener = Self {
            socket,
            path,
            identity,
        };
        fs::set_permissions(&listener.path, fs::Permissions::from_mode(0o600))?;
        Ok(listener)
    }

    pub async fn accept(&mut self) -> io::Result<LocalConnection> {
        loop {
            let (connection, _) = self.socket.accept().await?;
            if verify_peer(&connection).is_ok() {
                return Ok(connection);
            }
        }
    }
}

impl Drop for LocalListener {
    fn drop(&mut self) {
        if let Ok(_binding) = lock_socket_parent(&self.path)
            && socket_identity(&self.path).is_ok_and(|identity| identity == self.identity)
        {
            let _ = fs::remove_file(&self.path);
        }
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

fn remove_stale_socket(path: &Path) -> io::Result<()> {
    let identity = match socket_identity(path) {
        Ok(identity) => identity,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    match probe_unix_socket_nonblocking(path) {
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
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
