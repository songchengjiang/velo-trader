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
    connect_if_listening(endpoint)
        .await?
        .ok_or_else(|| io::Error::from_raw_os_error(ERROR_FILE_NOT_FOUND as i32))
}

/// Only a missing pipe at open is absence. SID lookup and verification are fallible too.
pub async fn connect_if_listening(endpoint: &Endpoint) -> io::Result<Option<LocalClient>> {
    let owner_sid = current_sid()?;
    let (name, deadline) = (
        pipe_name(endpoint, &owner_sid),
        Instant::now() + Duration::from_secs(2),
    );
    loop {
        match ClientOptions::new().open(&name) {
            Ok(conn) => {
                verify_server(&conn, &owner_sid)?;
                return Ok(Some(conn));
            }
            Err(err) if err.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32) => return Ok(None),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc::{read_frame, write_frame};
    use windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED;

    fn endpoint(tag: &str) -> Endpoint {
        Endpoint::from_raw_name(format!("win-{tag}-{}", std::process::id())).unwrap()
    }

    #[tokio::test]
    async fn pipe_creation_and_same_user_opens_are_independent_of_server_verification() {
        let endpoint = endpoint("open");
        let mut listener = LocalListener::bind(&endpoint).expect("create first pipe");
        let duplicate = LocalListener::bind(&endpoint)
            .err()
            .expect("first instance is exclusive");
        assert_eq!(duplicate.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));

        let sync = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&listener.name)
            .expect("open synchronously");
        verify_server(&sync, &listener.owner_sid).expect("verify sync server");
        let _first = listener.accept().await.expect("create second instance");

        let client = ClientOptions::new()
            .open(&listener.name)
            .expect("open asynchronously");
        verify_server(&client, &listener.owner_sid).expect("verify async server");
        let mismatch = verify_server(&client, "S-1-0-0").unwrap_err();
        assert_eq!(mismatch.kind(), io::ErrorKind::PermissionDenied);
        assert!(mismatch.to_string().contains("different OS user"));
        let _second = listener.accept().await.expect("create third instance");
    }

    #[tokio::test]
    async fn protected_pipe_denies_unlisted_client_instead_of_reporting_absence() {
        let endpoint = endpoint("denied");
        assert!(connect_if_listening(&endpoint).await.unwrap().is_none());
        let name = pipe_name(&endpoint, &current_sid().unwrap());
        // The null SID cannot match this process. Use the production DACL builder.
        let _server = create_pipe(&name, "S-1-0-0", true).unwrap();
        let denied = ERROR_ACCESS_DENIED as i32;
        assert_eq!(
            connect_sync(&endpoint).unwrap_err().raw_os_error(),
            Some(denied)
        );
        assert_eq!(
            connect_if_listening(&endpoint)
                .await
                .unwrap_err()
                .raw_os_error(),
            Some(denied)
        );
    }

    #[tokio::test]
    async fn listener_rejects_network_pipe_open_via_loopback() {
        let endpoint = endpoint("remote");
        let listener = LocalListener::bind(&endpoint).unwrap();
        let network = listener.name.replacen(r"\\.\", r"\\127.0.0.1\", 1);
        assert!(ClientOptions::new().open(network).is_err());
        connect(&endpoint)
            .await
            .expect("same-user local path remains available");
    }

    #[tokio::test]
    async fn concurrent_clients_exchange_multiple_frames_on_distinct_instances() {
        const N: u32 = 8;
        let ep = endpoint("concurrent");
        let mut listener = LocalListener::bind(&ep).unwrap();
        let mut clients = tokio::task::JoinSet::new();
        for id in 0..N {
            clients.spawn(async move {
                let mut conn = connect(&endpoint("concurrent")).await.unwrap();
                for value in [id, id + N] {
                    write_frame(&mut conn, &value).await.unwrap();
                    assert_eq!(read_frame::<_, u32>(&mut conn).await.unwrap(), Some(value));
                }
            });
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut servers = tokio::task::JoinSet::new();
            for _ in 0..N {
                let mut conn = listener.accept().await.unwrap();
                servers.spawn(async move {
                    for _ in 0..2 {
                        let value = read_frame::<_, u32>(&mut conn).await.unwrap().unwrap();
                        write_frame(&mut conn, &value).await.unwrap();
                    }
                });
            }
            clients.join_all().await;
            servers.join_all().await;
        })
        .await
        .expect("all eight clients completed");
    }
}
