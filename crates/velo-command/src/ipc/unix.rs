use std::{
    env, fs, io,
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
};

use tokio::net::{UnixListener, UnixStream};

use super::Endpoint;

pub type LocalClient = UnixStream;
pub type LocalConnection = UnixStream;
pub type SyncLocalClient = std::os::unix::net::UnixStream;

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

pub fn connect_sync(endpoint: &Endpoint) -> io::Result<SyncLocalClient> {
    let stream = std::os::unix::net::UnixStream::connect(socket_path(endpoint, false)?)?;
    verify_sync_peer(&stream)?;
    Ok(stream)
}

fn verify_sync_peer(socket: &std::os::unix::net::UnixStream) -> io::Result<()> {
    if sync_peer_uid(socket)? != current_uid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "IPC peer belongs to a different OS user",
        ));
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn sync_peer_uid(socket: &std::os::unix::net::UnixStream) -> io::Result<u32> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: `socket` owns a valid Unix domain socket fd, `cred` is writable for `len` bytes,
    // and `len` is initialized to `size_of::<libc::ucred>()`.
    let rc = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred).cast::<libc::c_void>(),
            &mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if len as usize != size_of::<libc::ucred>() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unexpected SO_PEERCRED credential length",
        ));
    }
    Ok(cred.uid)
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
))]
fn sync_peer_uid(socket: &std::os::unix::net::UnixStream) -> io::Result<u32> {
    let mut euid: libc::uid_t = 0;
    let mut egid: libc::gid_t = 0;
    // SAFETY: `socket` owns a valid Unix domain socket fd and `euid`/`egid` are valid out pointers.
    let rc = unsafe { libc::getpeereid(socket.as_raw_fd(), &mut euid, &mut egid) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(euid)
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
    match std::os::unix::net::UnixStream::connect(path) {
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
            if socket_identity(path)? == identity {
                return fs::remove_file(path);
            }
            Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "IPC endpoint changed while checking it",
            ))
        }
        Err(error) => Err(error),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "IPC socket already has a listener",
        )),
    }
}
