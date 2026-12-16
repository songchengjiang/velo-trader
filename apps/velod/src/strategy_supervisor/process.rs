use super::{
    CALLBACK_TIMEOUT, HOST_CONNECT_TIMEOUT, HOST_START_TIMEOUT,
    registry::{StartupCancel, error},
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    env,
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    process::{Child, Command},
    time::timeout,
};
use velo_command::{
    ipc::{Endpoint, LocalConnection, LocalListener},
    protocol::{CommandError, Environment},
    strategy::{
        STRATEGY_PENDING_TRADES_ENV, StrategyIndicatorSubscriptions, StrategyMarketCallbacks,
        StrategyParamSpec,
    },
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST,
        STRATEGY_ENDPOINT_ENV, STRATEGY_INDICATORS_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV,
        WIRE_TOKEN_BYTES, WireReply, encode_token_hex,
    },
};

static NEXT_HOST_NONCE: AtomicU64 = AtomicU64::new(0);

pub(super) fn next_strategy_endpoint(environment: Environment) -> io::Result<Endpoint> {
    let seq = NEXT_HOST_NONCE.fetch_add(1, Ordering::Relaxed);
    let uuid = nautilus_core::UUID4::new().to_string();
    Endpoint::with_namespace(
        environment,
        &format!("strat-{}-{seq}-{}", std::process::id(), &uuid[..8]),
    )
}

pub(super) fn generate_wire_token() -> [u8; WIRE_TOKEN_BYTES] {
    let mut token = [0u8; WIRE_TOKEN_BYTES];
    token[..16].copy_from_slice(&nautilus_core::UUID4::new_bytes());
    token[16..].copy_from_slice(&nautilus_core::UUID4::new_bytes());
    token
}

fn constant_time_eq(a: &[u8; WIRE_TOKEN_BYTES], b: &[u8; WIRE_TOKEN_BYTES]) -> bool {
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (&l, &r)| acc | (l ^ r))
        == 0
}

pub(super) fn collect_whitelisted_host_env<F: FnMut(&str) -> Option<OsString>>(
    mut lookup: F,
    include_xdg_runtime_dir: bool,
) -> Vec<(&'static str, OsString)> {
    const BASE: &[&str] = &[
        "PATH",
        "SystemRoot",
        "WINDIR",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
    ];
    let mut out: Vec<_> = BASE
        .iter()
        .filter_map(|&k| lookup(k).map(|v| (k, v)))
        .collect();
    if include_xdg_runtime_dir && let Some(v) = lookup("XDG_RUNTIME_DIR") {
        out.push(("XDG_RUNTIME_DIR", v));
    }
    out
}

pub(super) fn build_strategy_host_command(
    executable: &Path,
    source_path: &Path,
    indicators_path: Option<&Path>,
    pending_trade_limit: usize,
    endpoint: &Endpoint,
    token: &[u8; WIRE_TOKEN_BYTES],
) -> Command {
    let mut cmd = Command::new(executable);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_clear()
        .env(RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST)
        .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
        .env(STRATEGY_TOKEN_ENV, encode_token_hex(token))
        .env(STRATEGY_SOURCE_ENV, source_path)
        .env(STRATEGY_PENDING_TRADES_ENV, pending_trade_limit.to_string())
        .kill_on_drop(true);
    #[cfg(windows)]
    cmd.creation_flags(0x0800_0000);
    if let Some(indicators) = indicators_path {
        cmd.env(STRATEGY_INDICATORS_ENV, indicators);
    }
    for (name, value) in collect_whitelisted_host_env(|name| env::var_os(name), cfg!(unix)) {
        cmd.env(name, value);
    }
    cmd
}

pub(super) async fn kill_child(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = timeout(CALLBACK_TIMEOUT, child.kill()).await;
    }
}

pub(super) struct WireHostHandshake {
    pub(super) child: Child,
    pub(super) reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    pub(super) writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
    pub(super) callbacks: StrategyMarketCallbacks,
    pub(super) indicators: StrategyIndicatorSubscriptions,
    pub(super) execution_callbacks: bool,
    pub(super) param_schema: BTreeMap<String, StrategyParamSpec>,
    pub(super) initial_params: BTreeMap<String, Value>,
}

fn shutdown_err() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "The service is shutting down")
}
async fn wait_cancel(cancel: Option<&StartupCancel>) {
    match cancel {
        Some(c) => c.cancelled().await,
        None => std::future::pending().await,
    }
}
async fn fail_child<T>(child: &mut Child, err: io::Error) -> io::Result<T> {
    kill_child(child).await;
    Err(err)
}

pub(super) async fn spawn_and_handshake(
    executable: &Path,
    environment: Environment,
    source_path: &Path,
    indicators_path: Option<&Path>,
    pending_trade_limit: usize,
    cancel: Option<Arc<StartupCancel>>,
) -> io::Result<WireHostHandshake> {
    if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
        return Err(shutdown_err());
    }
    let endpoint = next_strategy_endpoint(environment)?;
    let token = generate_wire_token();
    let listener = LocalListener::bind(&endpoint)?;
    let child = build_strategy_host_command(
        executable,
        source_path,
        indicators_path,
        pending_trade_limit,
        &endpoint,
        &token,
    )
    .spawn()?;
    complete_host_handshake(child, listener, token, cancel).await
}

pub(super) async fn complete_host_handshake(
    mut child: Child,
    mut listener: LocalListener,
    token: [u8; WIRE_TOKEN_BYTES],
    cancel: Option<Arc<StartupCancel>>,
) -> io::Result<WireHostHandshake> {
    let conn = {
        let accept_and_auth = async {
            let mut conn = listener.accept().await?;
            drop(listener);
            let mut received = [0u8; WIRE_TOKEN_BYTES];
            conn.read_exact(&mut received).await?;
            if !constant_time_eq(&received, &token) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "Strategy host authentication token mismatch",
                ));
            }
            conn.write_all(&velo_command::strategy_wire::PREFACE)
                .await?;
            Ok::<_, io::Error>(conn)
        };
        tokio::pin!(accept_and_auth);
        tokio::select! {
            biased;
            accepted = timeout(HOST_CONNECT_TIMEOUT, &mut accept_and_auth) => match accepted {
                Ok(Ok(conn)) => conn,
                Ok(Err(err)) => return fail_child(&mut child, err).await,
                Err(_) => return fail_child(&mut child, io::Error::new(io::ErrorKind::TimedOut, "Strategy host connection handshake timed out")).await,
            },
            exit = child.wait() => return Err(io::Error::other(format!("Strategy host exited during startup ({})", exit?))),
            _ = wait_cancel(cancel.as_deref()) => return fail_child(&mut child, shutdown_err()).await,
        }
    };

    let (read_half, write_half) = tokio::io::split(conn);
    let (mut reader, writer) = (
        AsyncWireReader::new(read_half),
        AsyncWireWriter::new(write_half),
    );
    let ready = {
        let read_ready = reader.read_reply();
        tokio::pin!(read_ready);
        tokio::select! {
            biased;
            res = timeout(HOST_START_TIMEOUT, &mut read_ready) => match res {
                Ok(Ok(Some(reply))) => reply,
                Ok(Ok(None)) => return fail_child(&mut child, io::Error::other("Strategy host exited during startup")).await,
                Ok(Err(err)) => return fail_child(&mut child, io::Error::other(err)).await,
                Err(_) => return fail_child(&mut child, io::Error::new(io::ErrorKind::TimedOut, "Strategy host startup timed out")).await,
            },
            exit = child.wait() => {
                if let Ok(Ok(Some(WireReply::Failed { message }))) = timeout(Duration::from_millis(200), &mut read_ready).await {
                    return Err(io::Error::other(message));
                }
                return Err(io::Error::other(format!("Strategy host exited during startup ({})", exit?)));
            }
            _ = wait_cancel(cancel.as_deref()) => return fail_child(&mut child, shutdown_err()).await,
        }
    };

    match ready {
        WireReply::Ready {
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
        } => Ok(WireHostHandshake {
            child,
            reader,
            writer,
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
        }),
        WireReply::Failed { message } => fail_child(&mut child, io::Error::other(message)).await,
        _ => {
            fail_child(
                &mut child,
                io::Error::other("Invalid strategy host startup message"),
            )
            .await
        }
    }
}

pub(super) fn strategy_host_executable(daemon: &Path) -> Result<PathBuf, CommandError> {
    for env_key in ["VELO_RUNNER", "VELO_STRATEGY_HOST"] {
        if let Some(explicit) = env::var_os(env_key) {
            let path = PathBuf::from(explicit);
            if path.is_file() {
                return Ok(path);
            }
        }
    }
    let path = daemon.with_file_name(format!("velo-runner{}", env::consts::EXE_SUFFIX));
    match path.metadata() {
        Ok(m) if m.is_file() => return Ok(path),
        Err(e) if e.kind() != io::ErrorKind::NotFound => {
            return Err(error(
                "strategy_host_unavailable",
                format!("Could not access {} ({e})", path.display()),
            ));
        }
        _ => {}
    }
    Err(error(
        "strategy_host_missing",
        format!(
            "Expected {}. Run 'cargo build --locked -p velo-runner' with the same target directory and profile as velod.",
            path.display()
        ),
    ))
}
