// SPDX-License-Identifier: MIT OR Apache-2.0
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
        GetTokenInformation, SECURITY_ATTRIBUTES, TOKEN_APPCONTAINER_INFORMATION,
        TOKEN_INFORMATION_CLASS, TOKEN_QUERY, TOKEN_USER, TokenAppContainerSid, TokenUser,
    },
    System::{
        Pipes::{GetNamedPipeClientProcessId, GetNamedPipeServerProcessId, WaitNamedPipeW},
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
    container: Option<String>,
}

impl LocalListener {
    /// Reserves the environment's first pipe instance for the current user.
    pub fn bind(endpoint: &Endpoint) -> io::Result<Self> {
        let owner_sid = current_sid()?;
        let container = app_container_sid()?;
        let name = pipe_name(endpoint, &owner_sid, container.is_some());
        let pipe = create_pipe(&name, &owner_sid, container.as_deref(), true)?;
        Ok(Self {
            pipe,
            name,
            owner_sid,
            container,
        })
    }

    pub async fn accept(&mut self) -> io::Result<LocalConnection> {
        while let Err(err) = self.pipe.connect().await {
            if err.raw_os_error() != Some(ERROR_NO_DATA as i32) {
                return Err(err);
            }
            self.pipe.disconnect()?;
        }
        if self.container.is_some() {
            let mut pid = 0;
            // SAFETY: the connected server owns the handle and pid is writable.
            let ok = unsafe { GetNamedPipeClientProcessId(self.pipe.as_raw_handle(), &mut pid) };
            let check = if ok == 0 {
                Err(io::Error::last_os_error())
            } else {
                verify_user(pid, &self.owner_sid)
            };
            if let Err(err) = check {
                let _ = self.pipe.disconnect();
                return Err(err);
            }
        }
        let next = match create_pipe(
            &self.name,
            &self.owner_sid,
            self.container.as_deref(),
            false,
        ) {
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
        pipe_name(endpoint, &owner_sid, app_container_sid()?.is_some()),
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
    let name = to_wide_nul(&pipe_name(
        endpoint,
        &current_sid()?,
        app_container_sid()?.is_some(),
    ));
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
        pipe_name(endpoint, &owner_sid, app_container_sid()?.is_some()),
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

fn pipe_name(endpoint: &Endpoint, owner_sid: &str, container: bool) -> String {
    let mut digest = Sha256::new();
    digest.update(owner_sid.as_bytes());
    digest.update([0]);
    digest.update(endpoint.name().as_bytes());
    let prefix = if container {
        r"\\.\pipe\LOCAL"
    } else {
        r"\\.\pipe"
    };
    let tag = match endpoint.name().strip_prefix(super::VELOT_ENDPOINT_PREFIX) {
        Some(rest) if rest.is_empty() || rest.starts_with('-') => super::VELOT_ENDPOINT_PREFIX,
        _ => "velo",
    };
    format!(r"{prefix}\{tag}-{:x}", digest.finalize())
}

fn create_pipe(
    name: &str,
    owner_sid: &str,
    container: Option<&str>,
    first: bool,
) -> io::Result<NamedPipeServer> {
    // An AppContainer token also needs the package SID for the second access check.
    let package = container
        .map(|sid| format!("(A;;GA;;;{sid})"))
        .unwrap_or_default();
    let (sddl, mut descriptor) = (
        to_wide_nul(&format!("D:P(A;;GA;;;{owner_sid}){package}")),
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

pub fn current_sid() -> io::Result<String> {
    // SAFETY: GetCurrentProcess returns a pseudo handle valid for token queries.
    process_sid(unsafe { GetCurrentProcess() })
}

fn verify_server(connection: &impl AsRawHandle, expected_sid: &str) -> io::Result<()> {
    let mut pid = 0;
    // SAFETY: connection owns a valid client pipe handle and pid is an out pointer.
    if unsafe { GetNamedPipeServerProcessId(connection.as_raw_handle(), &mut pid) } == 0 {
        return Err(io::Error::last_os_error());
    }
    verify_user(pid, expected_sid)
}

fn verify_user(pid: u32, expected_sid: &str) -> io::Result<()> {
    // SAFETY: OpenProcess accepts the numeric PID returned by the pipe API.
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
    let buffer = token_info(process, TokenUser, size_of::<TOKEN_USER>())?;
    // SAFETY: the successful token query wrote a TOKEN_USER into aligned storage.
    let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
    sid_string(user.User.Sid)
}

pub fn app_container_sid() -> io::Result<Option<String>> {
    // SAFETY: GetCurrentProcess returns a valid pseudo handle.
    let buffer = token_info(
        unsafe { GetCurrentProcess() },
        TokenAppContainerSid,
        size_of::<TOKEN_APPCONTAINER_INFORMATION>(),
    )?;
    // SAFETY: the matching token query initialized the aligned buffer.
    let info = unsafe { &*buffer.as_ptr().cast::<TOKEN_APPCONTAINER_INFORMATION>() };
    (!info.TokenAppContainer.is_null())
        .then(|| sid_string(info.TokenAppContainer))
        .transpose()
}

fn token_info(
    process: HANDLE,
    class: TOKEN_INFORMATION_CLASS,
    min: usize,
) -> io::Result<Vec<usize>> {
    let mut token = null_mut();
    // SAFETY: process is a valid process handle and token is an out pointer.
    if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let (token, mut length) = (OwnedHandle(token), 0);
    // SAFETY: a null buffer with length zero requests the size of the information.
    unsafe { GetTokenInformation(token.0, class, null_mut(), 0, &mut length) };
    if length < min as u32 {
        return Err(io::Error::last_os_error());
    }
    let mut buffer = vec![0_usize; (length as usize).div_ceil(size_of::<usize>())];
    // SAFETY: buffer is pointer-aligned and has at least length writable bytes.
    if unsafe {
        GetTokenInformation(
            token.0,
            class,
            buffer.as_mut_ptr().cast(),
            length,
            &mut length,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(buffer)
}

fn sid_string(raw: *mut c_void) -> io::Result<String> {
    let mut sid = null_mut();
    // SAFETY: raw comes from a live token information buffer and sid is an out pointer.
    if unsafe { ConvertSidToStringSidW(raw, &mut sid) } == 0 {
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn current_user_pipe_creation_open_identity_and_successor() {
        let endpoint = Endpoint::from_raw_name(format!("probe-{}", std::process::id())).unwrap();
        let sid = current_sid().expect("read process user");
        let container = app_container_sid().unwrap();
        let name = pipe_name(&endpoint, &sid, container.is_some());
        let mut listener = LocalListener::bind(&endpoint).expect("create first local pipe");
        assert!(
            LocalListener::bind(&endpoint).is_err(),
            "duplicated first instance"
        );
        assert!(
            endpoint_in_use(&endpoint)
                .await
                .expect("probe listening pipe")
        );
        for round in 0..2u8 {
            let mut client = ClientOptions::new().open(&name).expect("open local pipe");
            verify_server(&client, &sid).expect("verify server user");
            assert_eq!(
                verify_server(&client, "S-1-0-0").unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            let mut server = listener.accept().await.expect("create successor pipe");
            client.write_u8(round).await.unwrap();
            assert_eq!(server.read_u8().await.unwrap(), round);
        }
        drop(listener);
        // Tokio releases outstanding overlapped handles on later IOCP turns.
        tokio::time::timeout(Duration::from_secs(2), async {
            while endpoint_in_use(&endpoint).await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("last pipe instance still open");
    }
}
