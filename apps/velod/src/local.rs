//! Local IPC v8.0 command dispatcher running on the single-threaded `tokio::task::LocalSet`
//! alongside Nautilus `LiveNode`.
//!
//! Supports persistent multi-request connections so the CLI REPL reuses a single `LocalConnection`
//! with zero per-command reconnect overhead.

use std::{cell::RefCell, future::Future, io, rc::Rc, sync::Arc, time::Duration};

use nautilus_model::instruments::{Instrument, InstrumentAny};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    sync::{Semaphore, mpsc, watch},
    time::timeout,
};
use velo_command::{
    command::{Command, QueryTarget},
    ipc::{FrameError, LocalListener, read_frame, write_frame},
    protocol::{
        CommandError, CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult,
        InstrumentPage, IpcRequest, Reply, Request,
    },
};

use velod::live_host::{LiveNodeContext, ManualMarket, instrument_to_info};

use crate::{
    reporting::{Report, Reports},
    strategies::{SupervisorBackend, VeloStrategySupervisor},
};

const MAX_CONNECTIONS: usize = 32;
const MAX_CONTROL_CONNECTIONS: usize = 8;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(test)]
mod tests;

/// Live `LiveNodeContext` slot shared between IPC dispatch and `VeloStrategySupervisor`.
#[derive(Clone)]
pub struct LiveBackendSlot {
    pub ctx: LiveNodeContext,
    pub execute_enabled: bool,
    pub ws_action_inflight: Option<usize>,
}

pub type SharedLiveState = Rc<RefCell<LiveBackendSlot>>;

pub fn new_shared_live_state(
    ctx: LiveNodeContext,
    execute_enabled: bool,
    ws_action_inflight: Option<usize>,
) -> SharedLiveState {
    Rc::new(RefCell::new(LiveBackendSlot {
        ctx,
        execute_enabled,
        ws_action_inflight,
    }))
}

fn register_supervisor_emergency_participant(
    ctx: &LiveNodeContext,
    supervisor: &Rc<VeloStrategySupervisor>,
) {
    let participant: std::rc::Weak<dyn velod::nuke_manager::EmergencyStopParticipant> =
        Rc::downgrade(supervisor)
            as std::rc::Weak<dyn velod::nuke_manager::EmergencyStopParticipant>;
    ctx.register_emergency_participant(participant);
}

/// Active engine backend attached to the IPC listener.
#[derive(Clone)]
pub enum LocalBackend {
    Live { state: SharedLiveState },
    OfflinePaperFixture,
    OfflineUnavailable,
}

pub async fn run(
    listener: &mut LocalListener,
    environment: Environment,
    shutdown: impl Future<Output = io::Result<()>>,
    backend: LocalBackend,
    reports: Reports,
    daemon_info: DaemonInfo,
) -> io::Result<()> {
    run_with_node_exit(
        listener,
        environment,
        shutdown,
        backend,
        reports,
        daemon_info,
        None,
    )
    .await
}

pub async fn run_with_node_exit(
    listener: &mut LocalListener,
    environment: Environment,
    shutdown: impl Future<Output = io::Result<()>>,
    backend: LocalBackend,
    reports: Reports,
    daemon_info: DaemonInfo,
    mut unexpected_exit_rx: Option<mpsc::UnboundedReceiver<anyhow::Result<()>>>,
) -> io::Result<()> {
    let total_connection_slots = MAX_CONNECTIONS + MAX_CONTROL_CONNECTIONS;
    let connection_permits = Arc::new(Semaphore::new(total_connection_slots));
    let command_permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let supervisor_backend = match &backend {
        LocalBackend::Live { state } => SupervisorBackend::Live {
            environment,
            state: Rc::clone(state),
        },
        LocalBackend::OfflinePaperFixture => SupervisorBackend::OfflinePaperFixture,
        LocalBackend::OfflineUnavailable => SupervisorBackend::OfflineUnavailable(environment),
    };
    let supervisor = Rc::new(VeloStrategySupervisor::with_history(supervisor_backend).await);
    if let LocalBackend::Live { state } = &backend {
        register_supervisor_emergency_participant(&state.borrow().ctx, &supervisor);
    }
    let (accepting, stop_accepting) = watch::channel(());
    let (ipc_shutdown_tx, mut ipc_shutdown_rx) = watch::channel(false);
    let daemon_info = Rc::new(RefCell::new(daemon_info));
    tokio::pin!(shutdown);

    let result = loop {
        tokio::select! {
            result = &mut shutdown => break result,
            changed = ipc_shutdown_rx.changed() => {
                if changed.is_err() || *ipc_shutdown_rx.borrow() {
                    break Ok(());
                }
            }
            node_exit = async {
                match unexpected_exit_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match node_exit {
                    Some(Ok(())) => break Ok(()),
                    Some(Err(err)) => break Err(io::Error::other(err.to_string())),
                    None => unexpected_exit_rx = None,
                }
            }
            connection = listener.accept() => {
                let stream = match connection {
                    Ok(stream) => stream,
                    Err(error) => break Err(error),
                };
                if let Ok(permit) = connection_permits.clone().try_acquire_owned() {
                    let backend = backend.clone();
                    let reports = reports.clone();
                    let supervisor = Rc::clone(&supervisor);
                    let stop_accepting = stop_accepting.clone();
                    let daemon_info = Rc::clone(&daemon_info);
                    let ipc_shutdown_tx = ipc_shutdown_tx.clone();
                    let command_permits = Arc::clone(&command_permits);
                    tokio::task::spawn_local(async move {
                        let _permit = permit;
                        serve(
                            stream,
                            environment,
                            &backend,
                            &reports,
                            &supervisor,
                            &daemon_info,
                            &command_permits,
                            ipc_shutdown_tx,
                            stop_accepting,
                        )
                        .await;
                    });
                }
            }
        }
    };

    drop(accepting);
    supervisor.shutdown().await;
    let _drained = connection_permits
        .acquire_many(total_connection_slots as u32)
        .await
        .map_err(io::Error::other)?;
    result
}

// REPL and watch sessions can idle indefinitely between requests. Replay the
// first byte into the shared v8 decoder so header and body share one deadline.
async fn read_request(
    stream: &mut (impl AsyncRead + Unpin),
) -> Result<Option<IpcRequest>, FrameError> {
    let mut first = [0];
    if stream.read(&mut first).await? == 0 {
        return Ok(None);
    }
    let mut frame = first.as_slice().chain(stream);
    tokio::select! {
        biased;
        // Treat expiry as a disconnect. An error reply could hold the slot
        // for another write timeout when the peer is no longer reading.
        () = tokio::time::sleep(FRAME_TIMEOUT) => Ok(None),
        result = read_frame(&mut frame) => result,
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    environment: Environment,
    backend: &LocalBackend,
    reports: &Reports,
    supervisor: &Rc<VeloStrategySupervisor>,
    daemon_info: &RefCell<DaemonInfo>,
    command_permits: &Semaphore,
    ipc_shutdown_tx: watch::Sender<bool>,
    mut stop_accepting: watch::Receiver<()>,
) {
    // Drop the session's subscription on every exit, including EOF and write failure.
    let mut selected = None;
    loop {
        let next = tokio::select! {
            biased;
            _ = stop_accepting.changed() => break,
            req = read_request(&mut stream) => req,
        };

        let ipc_req = match next {
            Ok(Some(req)) => req,
            Ok(None) => break,
            Err(error) => {
                let reply = Reply::CommandError {
                    error: frame_error(error),
                };
                let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
                reports.send(Report::Command(Box::new(reply)));
                break;
            }
        };

        let request = match ipc_req {
            IpcRequest::Control(ControlRequest::DaemonInfo) => {
                let reply = Reply::DaemonInfo {
                    info: effective_daemon_info(daemon_info, backend),
                };
                if timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply))
                    .await
                    .is_err()
                {
                    break;
                }
                continue;
            }
            IpcRequest::Control(ControlRequest::Shutdown) => {
                let _ = ipc_shutdown_tx.send(true);
                let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &Reply::ShutdownAck)).await;
                break;
            }
            IpcRequest::Backtest(_) => {
                let reply = Reply::CommandError {
                    error: CommandError::new(
                        "wrong_environment",
                        "Backtest jobs require the backtest service",
                    ),
                };
                let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
                break;
            }
            IpcRequest::Command(request) => request,
        };

        let Ok(_command_permit) = command_permits.try_acquire() else {
            let reply = Reply::CommandError {
                error: CommandError::new(
                    "too_many_requests",
                    "velod is busy processing the maximum number of concurrent commands; retry shortly",
                ),
            };
            let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
            reports.send(Report::Command(Box::new(reply)));
            continue;
        };

        let reply = match dispatch_request(request, environment, backend, supervisor, &mut selected)
            .await
        {
            Ok((simulated, result)) => Reply::CommandResult { simulated, result },
            Err(error) => Reply::CommandError { error },
        };

        let write_ok = matches!(
            timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await,
            Ok(Ok(()))
        );
        reports.send(Report::Command(Box::new(reply)));
        if !write_ok {
            break;
        }
    }
}

fn effective_daemon_info(base: &RefCell<DaemonInfo>, backend: &LocalBackend) -> DaemonInfo {
    let mut info = base.borrow().clone();
    if matches!(info.environment, Environment::Paper) {
        info.execute_enabled = false;
        info.ws_action_inflight = None;
    }
    if let LocalBackend::Live { state } = backend {
        let slot = state.borrow();
        let live_venue_exec = matches!(
            info.environment,
            Environment::Testnet | Environment::Mainnet
        ) && slot.execute_enabled;
        info.execute_enabled = live_venue_exec;
        if live_venue_exec || info.environment == Environment::Paper {
            let cfg = slot.ctx.execution.risk_gate.config();
            info.max_order_notional = cfg.max_order_notional;
            info.max_market_exposure = cfg.max_market_exposure;
            info.max_account_exposure = cfg.max_account_exposure;
            info.max_adverse_price_bps = cfg
                .max_adverse_price_bps
                .or(Some(velo_command::protocol::DEFAULT_MAX_ADVERSE_PRICE_BPS));
            info.max_spread_bps = cfg
                .max_spread_bps
                .or(Some(velo_command::protocol::DEFAULT_MAX_SPREAD_BPS));
        }
        if live_venue_exec {
            info.ws_action_inflight = slot.ws_action_inflight;
        }
    }
    info
}

async fn dispatch_request(
    request: Request,
    environment: Environment,
    backend: &LocalBackend,
    supervisor: &Rc<VeloStrategySupervisor>,
    selected: &mut Option<Rc<ManualMarket>>,
) -> Result<(bool, CommandResult), CommandError> {
    let command = request.command.canonicalize();
    let mut result = CommandResult {
        command: command.clone(),
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };

    if let LocalBackend::Live { state } = backend {
        let ctx = &state.borrow().ctx;
        if let Command::Use { symbol, clear } = &command {
            if *clear {
                *selected = None;
            } else if let Some(symbol) = symbol {
                let inst = ctx.resolve_instrument(symbol)?;
                // Acquire first so an invalid selection cannot disturb the active one.
                *selected = Some(ctx.subscribe_manual_market(inst.id())?);
                result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
            }
            return Ok((environment == Environment::Paper, result));
        }
        // --instrument and reconnected CLI sessions carry their selection on the request.
        // Subscription recovery must never block unrelated commands such as a cancel.
        if selected.is_none()
            && let Some(symbol) = request.instrument.as_deref()
            && let Ok(inst) = ctx.resolve_instrument(symbol)
        {
            *selected = ctx.subscribe_manual_market(inst.id()).ok();
        }
    }

    // 2. Strategy lifecycle & hot params
    if let Command::Strat { cmd } = &command {
        let runs = supervisor
            .handle(
                cmd,
                request.instrument.as_deref(),
                request.workdir.as_deref(),
            )
            .await?;
        result.exchange = Some(ExchangeResult::StrategyRuns(runs));
        return Ok((environment == Environment::Paper, result));
    }

    let query_selection =
        if matches!(command, Command::Query { .. }) && request.instrument.is_none() {
            selected
                .as_ref()
                .map(|market| market.instrument_id.to_string())
        } else {
            None
        };
    let explicit_or_session = command
        .explicit_symbol()
        .or(request.instrument.as_deref())
        .or(query_selection.as_deref());

    match backend {
        LocalBackend::Live { state } => {
            let slot = state.borrow().clone();
            if environment != Environment::Paper && !slot.execute_enabled {
                return dispatch_readonly_live(&slot.ctx, result, environment, explicit_or_session)
                    .await;
            }
            if requires_explicit_instrument(&command) && explicit_or_session.is_none() {
                return Err(instrument_required());
            }
            let res = slot
                .ctx
                .execute_manual_command(&command, explicit_or_session)
                .await?;
            let simulated = environment == Environment::Paper;
            Ok((simulated, res))
        }
        LocalBackend::OfflinePaperFixture | LocalBackend::OfflineUnavailable => {
            let res = dispatch_offline(result, environment, explicit_or_session)?;
            Ok((true, res))
        }
    }
}

async fn dispatch_readonly_live(
    ctx: &LiveNodeContext,
    result: CommandResult,
    environment: Environment,
    instrument_query: Option<&str>,
) -> Result<(bool, CommandResult), CommandError> {
    match &result.command {
        Command::Use { .. } => {
            let res = ctx
                .execute_manual_command(&result.command, instrument_query)
                .await?;
            Ok((false, res))
        }
        Command::Query { target } => match target {
            QueryTarget::Quote { .. } | QueryTarget::Book { .. } => {
                let selected = target
                    .symbol()
                    .or(instrument_query)
                    .ok_or_else(instrument_required)?;
                let res = ctx
                    .execute_manual_command(&result.command, Some(selected))
                    .await?;
                Ok((false, res))
            }
            QueryTarget::Instrument { .. } | QueryTarget::Instruments { .. } => {
                let res = ctx
                    .execute_manual_command(&result.command, instrument_query)
                    .await?;
                Ok((false, res))
            }
            _ => Err(crate::command::unconfigured_account(
                environment,
                "query account or execution state",
            )),
        },
        Command::Halt | Command::Resume | Command::Risk { .. } => Err(
            crate::command::unconfigured_account(environment, "manage account trading risk"),
        ),
        Command::Leverage { .. } => Err(crate::command::unconfigured_account(
            environment,
            "change margin settings",
        )),
        Command::Cancel { .. }
        | Command::CancelAll { .. }
        | Command::Amend { .. }
        | Command::Close { .. }
        | Command::Nuke { .. } => Err(crate::command::unconfigured_account(
            environment,
            "manage live orders or positions",
        )),
        Command::Limit {
            reduce_only: false, ..
        }
        | Command::Market {
            reduce_only: false, ..
        } => {
            let inst = match instrument_query {
                Some(q) => ctx.resolve_instrument(q)?,
                None => return Err(instrument_required()),
            };
            let quote = ctx.query_quote(&inst).await.ok();
            let evaluated = crate::command::evaluate_command(result, environment, &inst, quote)?;
            if evaluated.limit.is_some() || evaluated.market_estimate.is_some() {
                return Ok((true, evaluated));
            }
            Err(crate::command::unconfigured_account(
                environment,
                "submit live orders",
            ))
        }
        _ => Err(crate::command::unconfigured_account(
            environment,
            "submit live orders",
        )),
    }
}

fn dispatch_offline(
    mut result: CommandResult,
    environment: Environment,
    instrument_query: Option<&str>,
) -> Result<CommandResult, CommandError> {
    let fixture = InstrumentAny::CryptoPerpetual(crate::command::instrument()?);

    let resolve_fixture = |q: &str| -> Result<&InstrumentAny, CommandError> {
        let trimmed = q.trim();
        let upper = trimmed.to_ascii_uppercase();
        if fixture.raw_symbol().as_str().eq_ignore_ascii_case(&upper)
            || fixture.id().to_string().eq_ignore_ascii_case(trimmed)
            || fixture.id().symbol.as_str().eq_ignore_ascii_case(&upper)
        {
            Ok(&fixture)
        } else {
            Err(CommandError::new(
                "unknown_instrument",
                format!(
                    "Unknown instrument {q:?}; run `query instruments` to see available markets"
                ),
            ))
        }
    };

    match &result.command {
        Command::Use { symbol, clear } => {
            if !clear && let Some(sym) = symbol.as_deref() {
                let inst = resolve_fixture(sym)?;
                result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(inst)));
            }
            return Ok(result);
        }
        Command::Query { target } => {
            let effective = target.symbol().or(instrument_query);
            match target {
                QueryTarget::Instruments { .. } => {
                    result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                        page: 1,
                        page_size: 50,
                        total: 1,
                        instruments: vec![instrument_to_info(&fixture)],
                    }));
                    return Ok(result);
                }
                QueryTarget::Instrument { .. } => {
                    let q = effective.ok_or_else(instrument_required)?;
                    let inst = resolve_fixture(q)?;
                    result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(inst)));
                    return Ok(result);
                }
                QueryTarget::Quote { .. } | QueryTarget::Book { .. } => {
                    let q = effective.ok_or_else(instrument_required)?;
                    let _ = resolve_fixture(q)?;
                }
                _ => {}
            }
        }
        _ => {
            if requires_explicit_instrument(&result.command) {
                let q = instrument_query.ok_or_else(instrument_required)?;
                let _ = resolve_fixture(q)?;
            } else if let Some(explicit) = result.command.explicit_symbol() {
                let _ = resolve_fixture(explicit)?;
            }
        }
    }

    crate::command::evaluate_command(result, environment, &fixture, None)
}

fn requires_explicit_instrument(command: &Command) -> bool {
    match command {
        Command::Close { all, .. } => !all,
        Command::Cancel { .. }
        | Command::Amend { .. }
        | Command::Twap { .. }
        | Command::Market { .. }
        | Command::Buy { .. }
        | Command::Sell { .. }
        | Command::Limit { .. }
        | Command::Stop { .. }
        | Command::Take { .. }
        | Command::Leverage { .. } => true,
        Command::Query { target } => {
            matches!(target, QueryTarget::Quote { .. } | QueryTarget::Book { .. })
        }
        _ => false,
    }
}

fn instrument_required() -> CommandError {
    CommandError::new(
        "instrument_required",
        "Select an instrument first with `use <symbol>` or run `query instruments`.",
    )
}

fn frame_error(error: FrameError) -> CommandError {
    match error {
        FrameError::InvalidLength { .. } => {
            CommandError::new("frame_too_large", "IPC frame exceeds the size limit")
        }
        FrameError::UnsupportedVersion { major, minor } => CommandError::new(
            "unsupported_protocol_version",
            format!("IPC protocol version {major}.{minor} is not supported"),
        ),
        FrameError::InvalidUtf8 | FrameError::InvalidMessage(_) => {
            CommandError::new("invalid_frame", "IPC frame payload is malformed")
        }
        FrameError::Io(err) => CommandError::new("ipc_io_error", err.to_string()),
    }
}
