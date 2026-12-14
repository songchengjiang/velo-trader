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

use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    process::{Child, Command},
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    ipc::{Endpoint, LocalConnection, LocalListener},
    protocol::{CommandError, Environment},
    strategy::{
        STRATEGY_PENDING_TRADES_ENV, StrategyCustomCommandSpec, StrategyIndicatorSubscriptions,
        StrategyMarketCallbacks, StrategyParamSpec,
    },
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST,
        STRATEGY_ENDPOINT_ENV, STRATEGY_INDICATORS_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV,
        WIRE_TOKEN_BYTES, WireReply, encode_token_hex,
    },
};

use super::{
    CALLBACK_TIMEOUT, HOST_CONNECT_TIMEOUT, HOST_START_TIMEOUT,
    registry::{StartupCancel, error},
};

static NEXT_HOST_NONCE: AtomicU64 = AtomicU64::new(0);

pub(super) fn next_strategy_endpoint(environment: Environment) -> io::Result<Endpoint> {
    let seq = NEXT_HOST_NONCE.fetch_add(1, Ordering::Relaxed);
    let uuid = nautilus_core::UUID4::new().to_string();
    let nonce = format!("{seq}-{}", &uuid[..8]);
    Endpoint::with_namespace(
        environment,
        &format!("strat-{}-{nonce}", std::process::id()),
    )
}

pub(super) fn generate_wire_token() -> [u8; WIRE_TOKEN_BYTES] {
    let mut token = [0u8; WIRE_TOKEN_BYTES];
    token[..16].copy_from_slice(&nautilus_core::UUID4::new_bytes());
    token[16..].copy_from_slice(&nautilus_core::UUID4::new_bytes());
    token
}

fn constant_time_eq(a: &[u8; WIRE_TOKEN_BYTES], b: &[u8; WIRE_TOKEN_BYTES]) -> bool {
    let mut diff = 0u8;
    for (&lhs, &rhs) in a.iter().zip(b.iter()) {
        diff |= lhs ^ rhs;
    }
    diff == 0
}

pub(super) fn collect_whitelisted_host_env<F>(
    mut lookup: F,
    include_xdg_runtime_dir: bool,
) -> Vec<(&'static str, OsString)>
where
    F: FnMut(&str) -> Option<OsString>,
{
    const BASE_WHITELIST: &[&str] = &[
        "PATH",
        "SystemRoot",
        "WINDIR",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
    ];
    let mut out = Vec::with_capacity(BASE_WHITELIST.len() + usize::from(include_xdg_runtime_dir));
    for &name in BASE_WHITELIST {
        if let Some(value) = lookup(name) {
            out.push((name, value));
        }
    }
    if include_xdg_runtime_dir && let Some(value) = lookup("XDG_RUNTIME_DIR") {
        out.push(("XDG_RUNTIME_DIR", value));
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
    let mut command = Command::new(executable);
    command
        .stdin(Stdio::null())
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
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    if let Some(indicators) = indicators_path {
        command.env(STRATEGY_INDICATORS_ENV, indicators);
    }
    for (name, value) in collect_whitelisted_host_env(|name| env::var_os(name), cfg!(unix)) {
        command.env(name, value);
    }
    command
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
    pub(super) commands: Vec<StrategyCustomCommandSpec>,
    pub(super) smart_orders_allowed: bool,
}

pub(super) async fn spawn_and_handshake(
    executable: &Path,
    environment: Environment,
    source_path: &Path,
    indicators_path: Option<&Path>,
    pending_trade_limit: usize,
    cancel: Option<Arc<StartupCancel>>,
) -> io::Result<WireHostHandshake> {
    spawn_and_handshake_with_deadline(
        executable,
        environment,
        source_path,
        indicators_path,
        pending_trade_limit,
        cancel,
        None,
    )
    .await
}

pub(super) async fn spawn_and_handshake_with_deadline(
    executable: &Path,
    environment: Environment,
    source_path: &Path,
    indicators_path: Option<&Path>,
    pending_trade_limit: usize,
    cancel: Option<Arc<StartupCancel>>,
    deadline: Option<Instant>,
) -> io::Result<WireHostHandshake> {
    if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "The service is shutting down",
        ));
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "Strategy host startup timed out",
        ));
    }
    let endpoint = next_strategy_endpoint(environment)?;
    let token = generate_wire_token();
    let listener = LocalListener::bind(&endpoint)?;

    let mut command = build_strategy_host_command(
        executable,
        source_path,
        indicators_path,
        pending_trade_limit,
        &endpoint,
        &token,
    );
    let child = command.spawn()?;
    complete_host_handshake_with_deadline(child, listener, token, cancel, deadline).await
}

#[cfg_attr(not(test), allow(dead_code))]
pub(super) async fn complete_host_handshake(
    child: Child,
    listener: LocalListener,
    token: [u8; WIRE_TOKEN_BYTES],
    cancel: Option<Arc<StartupCancel>>,
) -> io::Result<WireHostHandshake> {
    complete_host_handshake_with_deadline(child, listener, token, cancel, None).await
}

async fn complete_host_handshake_with_deadline(
    mut child: Child,
    mut listener: LocalListener,
    token: [u8; WIRE_TOKEN_BYTES],
    cancel: Option<Arc<StartupCancel>>,
    deadline: Option<Instant>,
) -> io::Result<WireHostHandshake> {
    let now = Instant::now();
    if deadline.is_some_and(|dl| now >= dl) {
        kill_child(&mut child).await;
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "Strategy host startup timed out",
        ));
    }
    let connect_deadline = deadline.map_or(now + HOST_CONNECT_TIMEOUT, |dl| {
        (now + HOST_CONNECT_TIMEOUT).min(dl)
    });
    let start_deadline = deadline.map_or(now + HOST_START_TIMEOUT, |dl| {
        (now + HOST_START_TIMEOUT).min(dl)
    });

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
            accepted = timeout_at(connect_deadline, &mut accept_and_auth) => {
                match accepted {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(err)) => {
                        kill_child(&mut child).await;
                        return Err(err);
                    }
                    Err(_) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "Strategy host connection handshake timed out",
                        ));
                    }
                }
            }
            exit = child.wait() => {
                let status = exit?;
                return Err(io::Error::other(format!(
                    "Strategy host exited during startup ({status})"
                )));
            }
            _ = async {
                if let Some(cancel) = &cancel {
                    cancel.cancelled().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                kill_child(&mut child).await;
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "The service is shutting down",
                ));
            }
        }
    };

    let (read_half, write_half) = tokio::io::split(conn);
    let mut reader = AsyncWireReader::new(read_half);
    let writer = AsyncWireWriter::new(write_half);

    let ready = {
        let read_ready = reader.read_reply();
        tokio::pin!(read_ready);
        tokio::select! {
            biased;
            res = timeout_at(start_deadline, &mut read_ready) => {
                match res {
                    Ok(Ok(Some(reply))) => reply,
                    Ok(Ok(None)) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::other("Strategy host exited during startup"));
                    }
                    Ok(Err(err)) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::other(err));
                    }
                    Err(_) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "Strategy host startup timed out",
                        ));
                    }
                }
            }
            exit = child.wait() => {
                if let Ok(Ok(Some(WireReply::Failed { message }))) =
                    timeout(Duration::from_millis(200), &mut read_ready).await
                {
                    return Err(io::Error::other(message));
                }
                let status = exit?;
                return Err(io::Error::other(format!(
                    "Strategy host exited during startup ({status})"
                )));
            }
            _ = async {
                if let Some(cancel) = &cancel {
                    cancel.cancelled().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                kill_child(&mut child).await;
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "The service is shutting down",
                ));
            }
        }
    };

    let (callbacks, indicators, execution_callbacks, param_schema, initial_params, commands) =
        match ready {
            WireReply::Ready {
                callbacks,
                indicators,
                execution_callbacks,
                param_schema,
                initial_params,
                commands,
            } => (
                callbacks,
                indicators,
                execution_callbacks,
                param_schema,
                initial_params,
                commands,
            ),
            WireReply::Failed { message } => {
                kill_child(&mut child).await;
                return Err(io::Error::other(message));
            }
            _ => {
                kill_child(&mut child).await;
                return Err(io::Error::other("Invalid strategy host startup message"));
            }
        };

    Ok(WireHostHandshake {
        child,
        reader,
        writer,
        callbacks,
        indicators,
        execution_callbacks,
        param_schema,
        initial_params,
        commands,
        smart_orders_allowed: true,
    })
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
        Ok(metadata) if metadata.is_file() => return Ok(path),
        Err(failure) if failure.kind() != io::ErrorKind::NotFound => {
            return Err(error(
                "strategy_host_unavailable",
                format!("Could not access {} ({failure})", path.display()),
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
