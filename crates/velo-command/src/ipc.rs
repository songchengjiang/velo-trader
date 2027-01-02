// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bounded JSON frames (IPC v8.0, 4 MiB single frame) and current-user local transport.

use std::{env, io};

use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[cfg(unix)]
#[path = "ipc/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "ipc/windows.rs"]
mod platform;

#[cfg(windows)]
pub use platform::{app_container_sid, current_sid};

pub use platform::{
    LocalClient, LocalConnection, LocalListener, SyncLocalClient, connect, connect_sync,
    endpoint_in_use,
};

use crate::protocol::Environment;

/// IPC v8.0: typed `Command` payloads over 4 MiB single-frame transport (zero fragmentation).
pub const FRAME_VERSION: (u16, u16) = (8, 0);
pub const FRAME_HEADER_BYTES: usize = 8;
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub struct Endpoint(String);

pub const VELOT_ENDPOINT_PREFIX: &str = "velot-v1";

const fn endpoint_prefix(environment: Environment) -> &'static str {
    match environment {
        Environment::Backtest => VELOT_ENDPOINT_PREFIX,
        _ => environment.as_str(),
    }
}

impl Endpoint {
    pub fn velot() -> io::Result<Self> {
        Self::for_environment(Environment::Backtest)
    }

    pub fn velot_with_namespace(namespace: &str) -> io::Result<Self> {
        Self::with_namespace(Environment::Backtest, namespace)
    }

    pub fn for_environment(environment: Environment) -> io::Result<Self> {
        match env::var("VELO_IPC_NAMESPACE") {
            Ok(namespace) => Self::with_namespace(environment, &namespace),
            Err(env::VarError::NotPresent) => Ok(Self(endpoint_prefix(environment).to_owned())),
            Err(env::VarError::NotUnicode(_)) => Err(invalid_namespace()),
        }
    }

    /// Isolates an IPC endpoint for subprocess tests or another local run.
    pub fn with_namespace(environment: Environment, namespace: &str) -> io::Result<Self> {
        let hash = namespace_hash(namespace)?;
        Ok(Self(format!("{}-{hash}", endpoint_prefix(environment))))
    }

    /// Reconstructs an endpoint from its exact validated wire name without re-prefixing or hashing.
    pub fn from_raw_name(name: String) -> io::Result<Self> {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|ch| ch.is_ascii_alphanumeric() || b"-_".contains(&ch))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC endpoint name must contain 1 to 64 ASCII letters, digits, hyphens, or underscores",
            ));
        }
        Ok(Self(name))
    }

    pub fn name(&self) -> &str {
        &self.0
    }
}

pub fn namespace_hash(namespace: &str) -> io::Result<String> {
    validate_namespace(namespace)?;
    let hash = format!("{:x}", Sha256::digest(namespace.as_bytes()));
    Ok(hash[..16].to_owned())
}

pub(crate) fn validate_namespace(namespace: &str) -> io::Result<()> {
    if namespace.is_empty()
        || namespace.len() > 64
        || !namespace
            .bytes()
            .all(|ch| ch.is_ascii_alphanumeric() || b"-_".contains(&ch))
    {
        return Err(invalid_namespace());
    }
    Ok(())
}

fn invalid_namespace() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "VELO_IPC_NAMESPACE must contain 1 to 64 ASCII letters, digits, hyphens, or underscores",
    )
}

#[derive(Debug, Error)]
pub enum FrameError {
    #[error("IPC read or write failed: {0}")]
    Io(#[from] io::Error),
    #[error("IPC payload length {length} is outside 1..={MAX_FRAME_BYTES}")]
    InvalidLength { length: usize },
    #[error("IPC protocol version {major}.{minor} is not supported")]
    UnsupportedVersion { major: u16, minor: u16 },
    #[error("IPC payload is not valid UTF-8")]
    InvalidUtf8,
    #[error("IPC payload does not match the JSON message schema")]
    InvalidMessage(#[source] serde_json::Error),
}

/// Reads one message. `None` means EOF at a frame boundary.
pub async fn read_frame<R, T>(stream: &mut R) -> Result<Option<T>, FrameError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut header = [0; FRAME_HEADER_BYTES];
    if stream.read(&mut header[..1]).await? == 0 {
        return Ok(None);
    }
    stream.read_exact(&mut header[1..]).await?;
    let mut body = vec![0; frame_length(header)?];
    stream.read_exact(&mut body).await?;
    decode_frame(&body).map(Some)
}

/// Reads one message from a blocking stream. `None` means EOF at a frame boundary.
pub fn read_frame_sync<R: io::Read, T: DeserializeOwned>(
    stream: &mut R,
) -> Result<Option<T>, FrameError> {
    let mut header = [0; FRAME_HEADER_BYTES];
    loop {
        match stream.read(&mut header[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    stream.read_exact(&mut header[1..])?;
    let mut body = vec![0; frame_length(header)?];
    stream.read_exact(&mut body)?;
    decode_frame(&body).map(Some)
}

fn frame_length(header: [u8; FRAME_HEADER_BYTES]) -> Result<usize, FrameError> {
    let length = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
    if !(1..=MAX_FRAME_BYTES).contains(&length) {
        return Err(FrameError::InvalidLength { length });
    }
    let major = u16::from_le_bytes(header[4..6].try_into().unwrap());
    let minor = u16::from_le_bytes(header[6..8].try_into().unwrap());
    if major != FRAME_VERSION.0 || minor > FRAME_VERSION.1 {
        return Err(FrameError::UnsupportedVersion { major, minor });
    }
    Ok(length)
}

fn decode_frame<T: DeserializeOwned>(body: &[u8]) -> Result<T, FrameError> {
    let text = std::str::from_utf8(body).map_err(|_| FrameError::InvalidUtf8)?;
    serde_json::from_str(text).map_err(FrameError::InvalidMessage)
}

pub async fn write_frame<W, T>(stream: &mut W, message: &T) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let body = serde_json::to_vec(message).map_err(FrameError::InvalidMessage)?;
    let header = frame_header(body.len())?;
    stream.write_all(&header).await?;
    stream.write_all(&body).await?;
    stream.flush().await?;
    Ok(())
}

pub fn write_frame_sync<W: io::Write, T: Serialize>(
    stream: &mut W,
    message: &T,
) -> Result<(), FrameError> {
    let body = serde_json::to_vec(message).map_err(FrameError::InvalidMessage)?;
    let header = frame_header(body.len())?;
    stream.write_all(&header)?;
    stream.write_all(&body)?;
    stream.flush()?;
    Ok(())
}

fn frame_header(length: usize) -> Result<[u8; FRAME_HEADER_BYTES], FrameError> {
    if !(1..=MAX_FRAME_BYTES).contains(&length) {
        return Err(FrameError::InvalidLength { length });
    }
    let mut header = [0; FRAME_HEADER_BYTES];
    header[..4].copy_from_slice(&(length as u32).to_le_bytes());
    header[4..6].copy_from_slice(&FRAME_VERSION.0.to_le_bytes());
    header[6..8].copy_from_slice(&FRAME_VERSION.1.to_le_bytes());
    Ok(header)
}

#[cfg(test)]
mod tests {
    #[test]
    fn historical_endpoint_is_versioned_and_isolated() {
        // Use private processes to cover the real environment lookup without
        // mutating the namespace of concurrently executing tests.
        if let Ok(expected) = env::var("VELO_TEST_EXPECT_ENDPOINT") {
            assert_eq!(Endpoint::velot().unwrap().name(), expected);
            return;
        }
        let name = "velot-v1-8ed3f6ad685b959e";
        assert_eq!(
            Endpoint::velot_with_namespace("alpha").unwrap().name(),
            name
        );
        for environment in [
            Environment::Paper,
            Environment::Testnet,
            Environment::Mainnet,
        ] {
            assert_ne!(
                Endpoint::with_namespace(environment, "alpha")
                    .unwrap()
                    .name(),
                name
            );
        }
        for expected in ["velot-v1", name] {
            let mut child = std::process::Command::new(env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "ipc::tests::historical_endpoint_is_versioned_and_isolated",
                ])
                .env("VELO_TEST_EXPECT_ENDPOINT", expected)
                .env_remove("VELO_IPC_NAMESPACE");
            if expected == name {
                child.env("VELO_IPC_NAMESPACE", "alpha");
            }
            assert!(child.status().unwrap().success());
        }
    }

    use super::*;

    #[test]
    fn shared_namespace_keeps_environment_endpoints_distinct() {
        let endpoints = [
            Environment::Paper,
            Environment::Testnet,
            Environment::Mainnet,
        ]
        .map(|environment| Endpoint::with_namespace(environment, "environment-test").unwrap());
        let [paper, testnet, mainnet] = endpoints.each_ref().map(Endpoint::name);
        let hash = paper.strip_prefix("paper-").unwrap();
        assert_eq!(hash.len(), 16);
        assert_eq!(testnet, format!("testnet-{hash}"));
        assert_eq!(mainnet, format!("mainnet-{hash}"));
    }

    fn header(length: u32, major: u16, minor: u16) -> [u8; FRAME_HEADER_BYTES] {
        let mut header = [0; FRAME_HEADER_BYTES];
        header[..4].copy_from_slice(&length.to_le_bytes());
        header[4..6].copy_from_slice(&major.to_le_bytes());
        header[6..].copy_from_slice(&minor.to_le_bytes());
        header
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reads_frames_up_to_4mib_and_clean_eof() {
        let (mut writer, mut reader) = tokio::io::duplex(256 * 1024);
        let large = "x".repeat(128 * 1024);
        let large_expected = large.clone();
        let write_task = tokio::spawn(async move {
            write_frame(&mut writer, &"first").await.unwrap();
            write_frame(&mut writer, &large).await.unwrap();
        });
        assert_eq!(
            read_frame(&mut reader).await.unwrap(),
            Some("first".to_string())
        );
        assert_eq!(read_frame(&mut reader).await.unwrap(), Some(large_expected));
        write_task.await.unwrap();
        assert_eq!(read_frame::<_, String>(&mut reader).await.unwrap(), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refuses_out_of_range_header_before_reading_body() {
        for length in [0, MAX_FRAME_BYTES as u32 + 1] {
            let bytes = header(length, FRAME_VERSION.0, FRAME_VERSION.1);
            assert!(matches!(
                read_frame::<_, String>(&mut &bytes[..]).await,
                Err(FrameError::InvalidLength { .. })
            ));
        }
        for (major, minor) in [
            (FRAME_VERSION.0 - 1, 0),
            (FRAME_VERSION.0, FRAME_VERSION.1 + 1),
        ] {
            let bytes = header(12, major, minor);
            assert!(matches!(
                read_frame::<_, String>(&mut &bytes[..]).await,
                Err(FrameError::UnsupportedVersion { .. })
            ));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refuses_truncated_and_invalid_utf8_messages() {
        let mut bytes = header(2, FRAME_VERSION.0, FRAME_VERSION.1).to_vec();
        assert!(matches!(
            read_frame::<_, String>(&mut &bytes[..3]).await,
            Err(FrameError::Io(ref error)) if error.kind() == io::ErrorKind::UnexpectedEof
        ));
        bytes.extend_from_slice(&[0xff, 0xff]);
        assert!(matches!(
            read_frame::<_, String>(&mut &bytes[..]).await,
            Err(FrameError::InvalidUtf8)
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn current_user_can_exchange_frames_with_ephemeral_endpoint() {
        let namespace = format!("transport-test-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let mut client = connect(&endpoint).await.unwrap();
        let mut server = listener.accept().await.unwrap();

        write_frame(&mut client, &"request").await.unwrap();
        assert_eq!(
            read_frame::<_, String>(&mut server)
                .await
                .unwrap()
                .as_deref(),
            Some("request")
        );
        write_frame(&mut server, &"reply").await.unwrap();
        assert_eq!(
            read_frame::<_, String>(&mut client)
                .await
                .unwrap()
                .as_deref(),
            Some("reply")
        );

        assert!(endpoint_in_use(&endpoint).await.unwrap());
        assert!(LocalListener::bind(&endpoint).is_err());
        drop((server, client, listener));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while endpoint_in_use(&endpoint).await.unwrap()
                || LocalListener::bind(&endpoint).is_err()
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("IPC endpoint was not released after the listener closed");
    }

    #[test]
    fn from_raw_name_preserves_exact_name_and_rejects_invalid_names() {
        let ep = Endpoint::with_namespace(Environment::Paper, "strat-1234-nonce").unwrap();
        let raw = ep.name().to_owned();
        let reconstructed = Endpoint::from_raw_name(raw.clone()).unwrap();
        assert_eq!(reconstructed.name(), raw);

        for bad in [
            "",
            "../escape",
            "a/b",
            "a\\b",
            "a.b",
            "has space",
            &"a".repeat(65),
        ] {
            assert!(Endpoint::from_raw_name(bad.to_owned()).is_err(), "{bad:?}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sync_control_and_async_listener_interoperate() {
        let endpoint = Endpoint::with_namespace(
            Environment::Backtest,
            &format!("sync-test-{}", std::process::id()),
        )
        .unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let client = std::thread::spawn(move || {
            let mut client = connect_sync(&endpoint).unwrap();
            write_frame_sync(&mut client, &crate::protocol::ControlRequest::DaemonInfo).unwrap();
            read_frame_sync::<_, String>(&mut client).unwrap().unwrap()
        });
        let mut stream = listener.accept().await.unwrap();
        assert_eq!(
            read_frame::<_, crate::protocol::ControlRequest>(&mut stream)
                .await
                .unwrap(),
            Some(crate::protocol::ControlRequest::DaemonInfo)
        );
        write_frame(&mut stream, &"ready").await.unwrap();
        assert_eq!(client.join().unwrap(), "ready");
    }
}
