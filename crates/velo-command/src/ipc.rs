//! Bounded JSON frames and the current-user local transport.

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

pub use platform::{
    LocalClient, LocalConnection, LocalListener, SyncLocalClient, connect, connect_sync,
    endpoint_in_use,
};

use crate::protocol::Environment;

// Older daemons could ignore an explicit strategy trade dependency.
// Replay balances, starting funds, and single-order queries now use Nautilus models.
pub const FRAME_VERSION: (u16, u16) = (7, 0);
pub const FRAME_HEADER_BYTES: usize = 8;
pub const MAX_FRAME_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub struct Endpoint(String);

impl Endpoint {
    pub fn for_environment(environment: Environment) -> io::Result<Self> {
        match env::var("VELO_IPC_NAMESPACE") {
            Ok(namespace) => Self::with_namespace(environment, &namespace),
            Err(env::VarError::NotPresent) => Ok(Self(environment.as_str().to_owned())),
            Err(env::VarError::NotUnicode(_)) => Err(invalid_namespace()),
        }
    }

    /// Isolates an IPC endpoint for subprocess tests or another local run.
    pub fn with_namespace(environment: Environment, namespace: &str) -> io::Result<Self> {
        let hash = namespace_hash(namespace)?;
        Ok(Self(format!("{environment}-{hash}")))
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

// A large history reply is one immutable JSON document, split on byte
// boundaries. The NUL prefix cannot start a regular JSON frame. Each frame
// declares the total and its offset so an interrupted stream cannot look complete.
// Requests, strategy messages and unrelated replies keep the single-frame limit.
const REPLY_PREFIX: &[u8] = b"\0VR1";
const PART_HEADER: usize = 12;
const MAX_REPLY_BYTES: usize = 16 * 1024 * 1024;

/// Write a complete reply or one legacy-readable error. Size validation
/// precedes the first byte, so a transport failure must never be retried.
pub async fn write_command_reply<W: AsyncWrite + Unpin>(
    stream: &mut W,
    reply: &crate::protocol::Reply,
    accept_reply_fragments: bool,
) -> Result<(), FrameError> {
    use crate::protocol::{CommandError, Reply};
    let result = if accept_reply_fragments {
        write_reply(stream, reply).await
    } else {
        write_frame(stream, reply).await
    };
    if let Err(FrameError::InvalidLength { .. }) = result {
        let message = if !fragmentable(reply) {
            "The result exceeds the 64 KiB response limit. Check the velod output."
        } else if accept_reply_fragments {
            "The result exceeds the 16 MiB response limit. Narrow the query."
        } else {
            "The result exceeds 64 KiB. Upgrade the velo CLI to receive multi-frame replies."
        };
        let error = CommandError::new("response_too_large", message);
        return write_frame(stream, &Reply::CommandError { error }).await;
    }
    result
}

fn fragmentable(reply: &crate::protocol::Reply) -> bool {
    use crate::protocol::{ExchangeResult, Reply};
    matches!(reply, Reply::CommandResult { result, .. } if matches!(
        result.exchange, Some(ExchangeResult::OrderHistory(_) | ExchangeResult::Fills(_))
    ))
}

/// Low-level writer for peers which have already negotiated fragments.
pub async fn write_reply<W: AsyncWrite + Unpin>(
    stream: &mut W,
    reply: &crate::protocol::Reply,
) -> Result<(), FrameError> {
    if !fragmentable(reply) {
        return write_frame(stream, reply).await;
    }
    let body = serde_json::to_vec(reply).map_err(FrameError::InvalidMessage)?;
    write_reply_bytes(stream, &body).await
}

async fn write_reply_bytes<W: AsyncWrite + Unpin>(
    stream: &mut W,
    body: &[u8],
) -> Result<(), FrameError> {
    if body.len() > MAX_REPLY_BYTES {
        return Err(FrameError::InvalidLength { length: body.len() });
    }
    if body.len() <= MAX_FRAME_BYTES {
        stream.write_all(&frame_header(body.len())?).await?;
        stream.write_all(body).await?;
    } else {
        let mut offset = 0u32;
        for bytes in body.chunks(MAX_FRAME_BYTES - PART_HEADER) {
            stream
                .write_all(&frame_header(bytes.len() + PART_HEADER)?)
                .await?;
            stream.write_all(REPLY_PREFIX).await?;
            stream.write_all(&(body.len() as u32).to_le_bytes()).await?;
            stream.write_all(&offset.to_le_bytes()).await?;
            stream.write_all(bytes).await?;
            offset += bytes.len() as u32;
        }
    }
    stream.flush().await?;
    Ok(())
}

/// Read every fragment on the same connection before exposing any rows.
pub async fn read_reply<R: AsyncRead + Unpin>(
    stream: &mut R,
) -> Result<Option<crate::protocol::Reply>, FrameError> {
    read_reply_bytes(stream)
        .await?
        .map(|body| decode_frame(&body))
        .transpose()
}

async fn read_reply_bytes<R: AsyncRead + Unpin>(
    stream: &mut R,
) -> Result<Option<Vec<u8>>, FrameError> {
    let mut header = [0; FRAME_HEADER_BYTES];
    if stream.read(&mut header[..1]).await? == 0 {
        return Ok(None);
    }
    stream.read_exact(&mut header[1..]).await?;
    let mut assembled = Vec::new();
    let mut expected = None;
    loop {
        let mut part = vec![0; frame_length(header)?];
        stream.read_exact(&mut part).await?;
        if expected.is_none() && !part.starts_with(REPLY_PREFIX) {
            return Ok(Some(part));
        }
        let invalid = || FrameError::InvalidLength { length: part.len() };
        if !part.starts_with(REPLY_PREFIX) || part.len() <= PART_HEADER {
            return Err(invalid());
        }
        let total = u32::from_le_bytes(part[4..8].try_into().unwrap()) as usize;
        let offset = u32::from_le_bytes(part[8..12].try_into().unwrap()) as usize;
        if !(MAX_FRAME_BYTES + 1..=MAX_REPLY_BYTES).contains(&total)
            || *expected.get_or_insert(total) != total
            || offset != assembled.len()
            || part.len() - PART_HEADER
                != (total - assembled.len()).min(MAX_FRAME_BYTES - PART_HEADER)
        {
            return Err(invalid());
        }
        assembled.extend_from_slice(&part[PART_HEADER..]);
        if assembled.len() == total {
            return Ok(Some(assembled));
        }
        stream.read_exact(&mut header).await?;
    }
}

#[cfg(test)]
#[tokio::test]
async fn reply_fragments_round_trip_and_reject_truncation_or_reordering() {
    for size in [
        MAX_FRAME_BYTES,
        MAX_FRAME_BYTES + 1,
        MAX_FRAME_BYTES * 3 + 8,
    ] {
        let body = vec![b'x'; size];
        let mut wire = vec![];
        write_reply_bytes(&mut wire, &body).await.unwrap();
        assert_eq!(
            read_reply_bytes(&mut wire.as_slice())
                .await
                .unwrap()
                .unwrap(),
            body
        );
        assert!(
            read_reply_bytes(&mut &wire[..wire.len() - 1])
                .await
                .is_err()
        );
        if size > MAX_FRAME_BYTES {
            wire[FRAME_HEADER_BYTES + MAX_FRAME_BYTES + FRAME_HEADER_BYTES + 8] ^= 1;
            assert!(read_reply_bytes(&mut wire.as_slice()).await.is_err());
        }
    }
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
    use super::*;

    #[test]
    fn reply_capability_is_opt_in_and_preserves_the_command_envelope() {
        use crate::protocol::{IpcRequest, RequestFrame};
        use serde_json::json;
        for envelope in [
            json!({"expression":"query history"}),
            json!({"guarded_command":{"expression":"query fills"}, "expected_execute_mode":false}),
            json!({"control":"daemon_info"}),
            json!({"control":"shutdown"}),
        ] {
            let legacy: RequestFrame = serde_json::from_value(envelope.clone()).unwrap();
            assert!(!legacy.accept_reply_fragments);
            let wire = serde_json::to_value(legacy.request.with_reply_fragments()).unwrap();
            let current: RequestFrame = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(
                current.accept_reply_fragments,
                envelope.get("control").is_none()
            );
            let old: IpcRequest = serde_json::from_value(wire).unwrap();
            assert_eq!(serde_json::to_value(old).unwrap(), envelope);
            assert_eq!(serde_json::to_value(current.request).unwrap(), envelope);
        }
        assert!(
            serde_json::from_value::<RequestFrame>(
                json!({"expression":"query history","accept_reply_fragments":"true"})
            )
            .is_err()
        );
    }

    fn sized_reply(len: usize, fills: bool) -> crate::protocol::Reply {
        use crate::{
            dsl::compile,
            protocol::{CommandResult, ExchangeResult, Reply},
        };
        let mut command = compile(if fills {
            "query fills"
        } else {
            "query history"
        })
        .unwrap();
        command.instrument = Some("".into());
        let mut reply = Reply::CommandResult {
            simulated: true,
            result: CommandResult {
                command,
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(if fills {
                    ExchangeResult::Fills(vec![])
                } else {
                    ExchangeResult::OrderHistory(vec![])
                }),
            },
        };
        let pad = len - serde_json::to_vec(&reply).unwrap().len();
        if let Reply::CommandResult { result, .. } = &mut reply {
            result.command.instrument = Some("x".repeat(pad - 3) + "终");
        }
        assert_eq!(serde_json::to_vec(&reply).unwrap().len(), len);
        reply
    }

    #[tokio::test]
    async fn negotiated_history_and_fills_return_whole_results_or_one_json_error() {
        use crate::protocol::Reply;
        for n in [
            MAX_FRAME_BYTES,
            MAX_FRAME_BYTES + 1,
            MAX_REPLY_BYTES,
            MAX_REPLY_BYTES + 1,
        ] {
            for fills in [false, true] {
                let reply = sized_reply(n, fills);
                for capable in [false, true] {
                    let mut wire = Vec::new();
                    write_command_reply(&mut wire, &reply, capable)
                        .await
                        .unwrap();
                    let mut bytes = wire.as_slice();
                    if n > if capable {
                        MAX_REPLY_BYTES
                    } else {
                        MAX_FRAME_BYTES
                    } {
                        let Some(Reply::CommandError { error }) =
                            read_frame(&mut bytes).await.unwrap()
                        else {
                            panic!("missing single frame error")
                        };
                        assert_eq!(error.code, "response_too_large");
                        assert!(
                            error
                                .message
                                .contains(if capable { "16 MiB" } else { "Upgrade" })
                        );
                    } else {
                        let read = if capable {
                            read_reply(&mut bytes).await.unwrap()
                        } else {
                            read_frame(&mut bytes).await.unwrap()
                        };
                        assert_eq!(
                            serde_json::to_vec(&read.unwrap()).unwrap(),
                            serde_json::to_vec(&reply).unwrap()
                        );
                    }
                    assert!(bytes.is_empty());
                }
            }
        }
    }

    #[test]
    fn shared_namespace_keeps_environment_endpoints_distinct() {
        let endpoints = [
            Environment::Paper,
            Environment::Testnet,
            Environment::Mainnet,
            Environment::Replay,
        ]
        .map(|environment| Endpoint::with_namespace(environment, "environment-test").unwrap());
        let [paper, testnet, mainnet, replay] = endpoints.each_ref().map(Endpoint::name);
        let hash = paper.strip_prefix("paper-").unwrap();
        assert_eq!(hash.len(), 16);
        assert_eq!(testnet, format!("testnet-{hash}"));
        assert_eq!(mainnet, format!("mainnet-{hash}"));
        assert_eq!(replay, format!("replay-{hash}"));
    }

    fn header(length: u32, major: u16, minor: u16) -> [u8; FRAME_HEADER_BYTES] {
        let mut header = [0; FRAME_HEADER_BYTES];
        header[..4].copy_from_slice(&length.to_le_bytes());
        header[4..6].copy_from_slice(&major.to_le_bytes());
        header[6..].copy_from_slice(&minor.to_le_bytes());
        header
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reads_frames_and_clean_eof() {
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        for message in ["first", "second"] {
            write_frame(&mut writer, &message).await.unwrap();
        }
        drop(writer);
        assert_eq!(
            read_frame(&mut reader).await.unwrap(),
            Some("first".to_string())
        );
        assert_eq!(
            read_frame(&mut reader).await.unwrap(),
            Some("second".to_string())
        );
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
        assert!(matches!(
            read_frame::<_, String>(&mut &bytes[..]).await,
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
        // The Windows I/O driver may need a scheduling turn to release overlapped handles.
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

    #[tokio::test(flavor = "current_thread")]
    async fn endpoint_in_use_returns_true_promptly_for_non_accepting_listener_with_queued_clients()
    {
        let namespace = format!("non-accepting-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let listener = LocalListener::bind(&endpoint).unwrap();

        // Queue connections without calling listener.accept().
        let mut queued = Vec::new();
        for _ in 0..4 {
            if let Ok(Ok(stream)) =
                tokio::time::timeout(std::time::Duration::from_millis(50), connect(&endpoint)).await
            {
                queued.push(stream);
            }
        }

        let started = std::time::Instant::now();
        let busy = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            endpoint_in_use(&endpoint),
        )
        .await
        .expect("endpoint_in_use must not block on a non-accepting listener")
        .unwrap();
        assert!(busy);
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "endpoint_in_use took too long: {:?}",
            started.elapsed()
        );

        drop((queued, listener));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while endpoint_in_use(&endpoint).await.unwrap() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("endpoint should report free once listener is dropped");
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
    async fn connect_sync_exchanges_strategy_wire_frames_with_async_listener() {
        use std::io::Write as _;

        use tokio::io::AsyncReadExt as _;

        use crate::strategy_wire::{
            AsyncWireReader, AsyncWireWriter, SyncWireReader, SyncWireWriter, WIRE_TOKEN_BYTES,
            WireReply, WireRequest,
        };

        let namespace = format!("sync-wire-test-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let raw_name = endpoint.name().to_owned();
        let token = [0xABu8; WIRE_TOKEN_BYTES];
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let client_handle = std::thread::spawn(move || {
            let ep = Endpoint::from_raw_name(raw_name).unwrap();
            let mut client = connect_sync(&ep).unwrap();
            client.write_all(&token).unwrap();
            client.flush().unwrap();
            let write_client = client.try_clone().unwrap();
            let mut reader = SyncWireReader::new(client);
            let mut writer = SyncWireWriter::new(write_client);

            writer
                .write_reply(&WireReply::Ready {
                    callbacks: crate::strategy::StrategyMarketCallbacks::default(),
                    indicators: crate::strategy::StrategyIndicatorSubscriptions::default(),
                    execution_callbacks: false,
                    param_schema: std::collections::BTreeMap::new(),
                    initial_params: std::collections::BTreeMap::new(),
                    commands: Vec::new(),
                })
                .unwrap();
            assert_eq!(reader.read_request().unwrap(), Some(WireRequest::Stop));
            writer
                .write_reply(&WireReply::Completed { logs: Vec::new() })
                .unwrap();
            assert_eq!(
                reader.read_request().unwrap(),
                Some(WireRequest::FinishStop)
            );
            writer
                .write_reply(&WireReply::Completed {
                    logs: vec!["bye".into()],
                })
                .unwrap();
        });

        let mut conn = listener.accept().await.unwrap();
        drop(listener);
        let mut received = [0u8; WIRE_TOKEN_BYTES];
        conn.read_exact(&mut received).await.unwrap();
        assert_eq!(received, token);

        let (read_half, write_half) = tokio::io::split(conn);
        let mut reader = AsyncWireReader::new(read_half);
        let mut writer = AsyncWireWriter::new(write_half);

        assert!(matches!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Ready { .. })
        ));
        writer.write_request(&WireRequest::Stop).await.unwrap();
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );
        writer
            .write_request(&WireRequest::FinishStop)
            .await
            .unwrap();
        assert_eq!(
            reader.read_reply().await.unwrap(),
            Some(WireReply::Completed {
                logs: vec!["bye".into()],
            })
        );

        client_handle.join().unwrap();
    }

    #[test]
    fn connect_sync_works_inside_tokio_runtime_without_io_driver() {
        use std::io::{Read as _, Write as _};

        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let namespace = format!("sync-no-io-rt-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &namespace).unwrap();
        let raw_name = endpoint.name().to_owned();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();

        let server_thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .build()
                .unwrap();
            rt.block_on(async move {
                let mut listener = LocalListener::bind(&endpoint).unwrap();
                ready_tx.send(()).unwrap();
                let mut conn = listener.accept().await.unwrap();
                drop(listener);
                let mut buf = [0u8; 4];
                conn.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"ping");
                conn.write_all(b"pong").await.unwrap();
                conn.flush().await.unwrap();
            });
        });

        ready_rx.recv().unwrap();

        // Runtime intentionally constructed WITHOUT `.enable_io()`.
        let no_io_rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        no_io_rt.block_on(async move {
            let ep = Endpoint::from_raw_name(raw_name).unwrap();
            let mut client = connect_sync(&ep).unwrap();
            client.write_all(b"ping").unwrap();
            client.flush().unwrap();
            let mut reply = [0u8; 4];
            client.read_exact(&mut reply).unwrap();
            assert_eq!(&reply, b"pong");
        });

        server_thread.join().unwrap();
    }
}
