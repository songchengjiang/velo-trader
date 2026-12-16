use super::Endpoint;
use sha2::{Digest, Sha256};
use std::{ffi::c_void, io, os::windows::io::AsRawHandle, ptr::null_mut, time::Duration};
use tokio::{
    net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions},
    time::{Instant, sleep},
};
use windows_sys::Win32::{
    Foundation::{
        CloseHandle, ERROR_FILE_NOT_FOUND, ERROR_NO_DATA, ERROR_PIPE_BUSY, ERROR_SEM_TIMEOUT,
        HANDLE, LocalFree,
    },
    Security::{
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
            SDDL_REVISION_1,
        },
        GetTokenInformation, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER, TokenUser,
    },
    System::{
        Pipes::{GetNamedPipeServerProcessId, WaitNamedPipeW},
        Threading::{
            GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
        },
    },
};

pub type LocalClient = NamedPipeClient;
pub type LocalConnection = NamedPipeServer;
pub type SyncLocalClient = std::fs::File;

pub struct LocalListener {
    pipe: NamedPipeServer,
    name: String,
    owner_sid: String,
}

impl LocalListener {
    /// Reserves the environment's first pipe instance for the current user.
    pub fn bind(endpoint: &Endpoint) -> io::Result<Self> {
        let owner_sid = current_sid()?;
        let name = pipe_name(endpoint, &owner_sid);
        let pipe = create_pipe(&name, &owner_sid, true)?;
        Ok(Self {
            pipe,
            name,
            owner_sid,
        })
    }

    pub async fn accept(&mut self) -> io::Result<LocalConnection> {
        while let Err(err) = self.pipe.connect().await {
            if err.raw_os_error() != Some(ERROR_NO_DATA as i32) {
                return Err(err);
            }
            self.pipe.disconnect()?;
        }
        let next = match create_pipe(&self.name, &self.owner_sid, false) {
            Ok(next) => next,
            Err(err) => {
                let _ = self.pipe.disconnect();
                return Err(err);
            }
        };
        Ok(std::mem::replace(&mut self.pipe, next))
    }
}

fn is_pipe_busy(err: &io::Error) -> bool {
    err.raw_os_error() == Some(ERROR_PIPE_BUSY as i32)
}
fn to_wide_nul(s: &str) -> Vec<u16> {
    s.encode_utf16().chain([0]).collect()
}

pub async fn connect(endpoint: &Endpoint) -> io::Result<LocalClient> {
    let owner_sid = current_sid()?;
    let (name, deadline) = (
        pipe_name(endpoint, &owner_sid),
        Instant::now() + Duration::from_secs(2),
    );
    loop {
        match ClientOptions::new().open(&name) {
            Ok(conn) => {
                verify_server(&conn, &owner_sid)?;
                return Ok(conn);
            }
            Err(err) if is_pipe_busy(&err) && Instant::now() < deadline => {
                sleep(Duration::from_millis(20)).await
            }
            Err(err) => return Err(err),
        }
    }
}

/// Checks whether a listener is currently bound to `endpoint` without consuming a pipe instance.
pub async fn endpoint_in_use(endpoint: &Endpoint) -> io::Result<bool> {
    let name = to_wide_nul(&pipe_name(endpoint, &current_sid()?));
    // SAFETY: `name` is a valid nul-terminated UTF-16 pipe path; 1ms avoids blocking on busy pipes.
    if unsafe { WaitNamedPipeW(name.as_ptr(), 1) } != 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    match err.raw_os_error() {
        Some(c) if c == ERROR_FILE_NOT_FOUND as i32 => Ok(false),
        Some(c) if c == ERROR_SEM_TIMEOUT as i32 || c == ERROR_PIPE_BUSY as i32 => Ok(true),
        _ => Err(err),
    }
}

pub fn connect_sync(endpoint: &Endpoint) -> io::Result<SyncLocalClient> {
    let owner_sid = current_sid()?;
    let (name, deadline) = (
        pipe_name(endpoint, &owner_sid),
        std::time::Instant::now() + Duration::from_secs(2),
    );
    loop {
        match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&name)
        {
            Ok(conn) => {
                verify_server(&conn, &owner_sid)?;
                return Ok(conn);
            }
            Err(err) if is_pipe_busy(&err) && std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20))
            }
            Err(err) => return Err(err),
        }
    }
}

fn pipe_name(endpoint: &Endpoint, owner_sid: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(owner_sid.as_bytes());
    digest.update([0]);
    digest.update(endpoint.name().as_bytes());
    format!(r"\\.\pipe\velo-{:x}", digest.finalize())
}

fn create_pipe(name: &str, owner_sid: &str, first: bool) -> io::Result<NamedPipeServer> {
    let (sddl, mut descriptor) = (
        to_wide_nul(&format!("D:P(A;;GA;;;{owner_sid})")),
        null_mut(),
    );
    // SAFETY: sddl is a nul-terminated UTF-16 string and descriptor is an out pointer.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let descriptor = LocalBlock(descriptor);
    let mut attrs = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    };
    // SAFETY: attrs and the allocated descriptor live through the pipe creation call.
    unsafe {
        ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(
                name,
                (&mut attrs as *mut SECURITY_ATTRIBUTES).cast(),
            )
    }
}

fn current_sid() -> io::Result<String> {
    // SAFETY: GetCurrentProcess returns a pseudo handle valid for token queries.
    process_sid(unsafe { GetCurrentProcess() })
}

fn verify_server(connection: &impl AsRawHandle, expected_sid: &str) -> io::Result<()> {
    let mut pid = 0;
    // SAFETY: connection owns a valid client pipe handle and pid is an out pointer.
    if unsafe { GetNamedPipeServerProcessId(connection.as_raw_handle(), &mut pid) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: OpenProcess accepts the numeric PID returned by GetNamedPipeServerProcessId.
    let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if process.is_null() {
        return Err(io::Error::last_os_error());
    }
    let process = OwnedHandle(process);
    if process_sid(process.0)? != expected_sid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "IPC pipe belongs to a different OS user",
        ));
    }
    Ok(())
}

fn process_sid(process: HANDLE) -> io::Result<String> {
    let mut token = null_mut();
    // SAFETY: process is a valid process handle and token is an out pointer.
    if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let (token, mut length) = (OwnedHandle(token), 0);
    // SAFETY: a null buffer with length zero requests the size of the information.
    unsafe { GetTokenInformation(token.0, TokenUser, null_mut(), 0, &mut length) };
    if length < size_of::<TOKEN_USER>() as u32 {
        return Err(io::Error::last_os_error());
    }
    let mut buffer = vec![0_usize; (length as usize).div_ceil(size_of::<usize>())];
    // SAFETY: buffer is aligned for TOKEN_USER and has at least length writable bytes.
    if unsafe {
        GetTokenInformation(
            token.0,
            TokenUser,
            buffer.as_mut_ptr().cast(),
            length,
            &mut length,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the preceding successful call initialized TOKEN_USER and its SID in buffer.
    let (user, mut sid) = (
        unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() },
        null_mut(),
    );
    // SAFETY: the token buffer remains valid and sid is an out pointer.
    if unsafe { ConvertSidToStringSidW(user.User.Sid, &mut sid) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let block = LocalBlock(sid.cast());
    let (start, mut units) = (block.0.cast::<u16>(), 0);
    // SAFETY: ConvertSidToStringSidW returned a live nul-terminated UTF-16 string.
    while unsafe { *start.add(units) } != 0 {
        units += 1;
    }
    // SAFETY: units was measured within this allocated string, retained by block.
    String::from_utf16(unsafe { std::slice::from_raw_parts(start, units) })
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

struct OwnedHandle(HANDLE);
// SAFETY: handles were opened by OpenProcess or OpenProcessToken and are owned.
impl Drop for OwnedHandle {
    fn drop(&mut self) {
        unsafe { CloseHandle(self.0) };
    }
}

struct LocalBlock(*mut c_void);
// SAFETY: Windows allocated this buffer and delegates ownership to the caller.
impl Drop for LocalBlock {
    fn drop(&mut self) {
        unsafe { LocalFree(self.0) };
    }
}
