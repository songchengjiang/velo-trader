//! Local IPC command dispatcher running on the single-threaded `tokio::task::LocalSet`
//! alongside Nautilus `LiveNode` (or `ReplayJobManager` for historical modes).
//!
//! Zero direct Hyperliquid coupling: interacts solely through [`LiveNodeContext`],
//! [`ReplayJobManager`], and [`VeloStrategySupervisor`].

use std::{cell::RefCell, future::Future, io, rc::Rc, sync::Arc, time::Duration};

use nautilus_model::instruments::{Instrument, InstrumentAny};
use tokio::{
    io::AsyncReadExt,
    sync::{Semaphore, mpsc, watch},
    time::timeout,
};
use velo_command::{
    dsl::{Action, CompiledCommand},
    ipc::{FrameError, LocalConnection, LocalListener, read_frame, write_frame},
    protocol::{
        CommandError, CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult,
        InstrumentPage, IpcRequest, Reply, Request, RequestFrame,
    },
};

use velod::live_host::{LiveNodeContext, instrument_to_info};

use crate::{
    replay_manager::ReplayJobManager,
    reporting::{Report, Reports},
    strategy_supervisor::{SupervisorBackend, VeloStrategySupervisor},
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

#[derive(Clone)]
pub enum LiveSlotState {
    Ready(Box<LiveBackendSlot>),
    #[allow(dead_code)]
    Unavailable(String),
}

pub type SharedLiveState = Rc<RefCell<LiveSlotState>>;

pub fn new_shared_live_state(
    ctx: LiveNodeContext,
    execute_enabled: bool,
    ws_action_inflight: Option<usize>,
) -> SharedLiveState {
    Rc::new(RefCell::new(LiveSlotState::Ready(Box::new(
        LiveBackendSlot {
            ctx,
            execute_enabled,
            ws_action_inflight,
        },
    ))))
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
    /// Live (`testnet`/`mainnet`) or online/simulated `paper` hosted on Nautilus `LiveNode`.
    Live { state: SharedLiveState },
    /// Historical `--environment replay` backed by `BacktestEngine`.
    Historical(Arc<ReplayJobManager>),
    /// Offline `--environment paper --offline` dry-run & deterministic fixture mode.
    OfflinePaperFixture,
    /// Offline `--environment testnet|mainnet --offline` mode (no live network clients).
    OfflineUnavailable,
}

/// Runs the local IPC accept loop on the current `LocalSet` until `shutdown` resolves or an
/// IPC `Shutdown` control request arrives, then gracefully stops all TS strategies and drains
/// in-flight IPC connections.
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

/// Variant of [`run`] that also terminates cleanly if the active hosted `LiveNode` exits
/// unexpectedly.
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
        LocalBackend::Historical(jobs) => SupervisorBackend::Backtest {
            environment,
            jobs: Arc::clone(jobs),
        },
        LocalBackend::OfflinePaperFixture => SupervisorBackend::OfflinePaperFixture,
        LocalBackend::OfflineUnavailable => SupervisorBackend::OfflineUnavailable(environment),
    };
    let supervisor = Rc::new(VeloStrategySupervisor::new(supervisor_backend));
    if let LocalBackend::Live { state } = &backend
        && let LiveSlotState::Ready(slot) = &*state.borrow()
    {
        register_supervisor_emergency_participant(&slot.ctx, &supervisor);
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
    if let LocalBackend::Historical(jobs) = &backend {
        jobs.shutdown_nonblocking();
    }
    supervisor.shutdown().await;
    let _drained = connection_permits
        .acquire_many(total_connection_slots as u32)
        .await
        .map_err(io::Error::other)?;
    result
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    mut stream: LocalConnection,
    environment: Environment,
    backend: &LocalBackend,
    reports: &Reports,
    supervisor: &Rc<VeloStrategySupervisor>,
    daemon_info: &RefCell<DaemonInfo>,
    command_permits: &Semaphore,
    ipc_shutdown_tx: watch::Sender<bool>,
    mut stop_accepting: watch::Receiver<()>,
) {
    let request = tokio::select! {
        biased;
        _ = stop_accepting.changed() => return,
        request = timeout(FRAME_TIMEOUT, read_frame::<_, RequestFrame>(&mut stream)) => request,
    };

    let frame = match request {
        Ok(Ok(Some(frame))) => frame,
        Ok(Err(error)) => {
            let reply = Reply::CommandError {
                error: frame_error(error),
            };
            let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
            reports.send(Report::Command(Box::new(reply)));
            return;
        }
        Ok(Ok(None)) | Err(_) => return,
    };

    let request = match frame.request {
        IpcRequest::Control(ControlRequest::DaemonInfo) => {
            let reply = Reply::DaemonInfo {
                info: effective_daemon_info(daemon_info, backend),
            };
            let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
            return;
        }
        IpcRequest::Control(ControlRequest::Shutdown) => {
            let _ = ipc_shutdown_tx.send(true);
            let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &Reply::ShutdownAck)).await;
            return;
        }
        IpcRequest::GuardedCommand(guarded) => guarded.guarded_command,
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
        return;
    };

    let (mut read_half, mut write_half) = tokio::io::split(stream);
    let (client_disconnected_tx, client_disconnected_rx) = watch::channel(false);
    let disconnect_watcher = tokio::task::spawn_local(async move {
        let mut byte = [0u8; 1];
        loop {
            match read_half.read(&mut byte).await {
                Ok(0) | Err(_) => {
                    let _ = client_disconnected_tx.send(true);
                    break;
                }
                Ok(_) => {}
            }
        }
    });

    let reply = match dispatch_request(
        request,
        environment,
        backend,
        supervisor,
        Some(client_disconnected_rx),
    )
    .await
    {
        Ok((simulated, result)) => Reply::CommandResult { simulated, result },
        Err(error) => Reply::CommandError { error },
    };

    disconnect_watcher.abort();
    let _ = disconnect_watcher.await;

    let _ = timeout(
        FRAME_TIMEOUT,
        velo_command::ipc::write_command_reply(
            &mut write_half,
            &reply,
            frame.accept_reply_fragments,
        ),
    )
    .await;
    reports.send(Report::Command(Box::new(reply)));
}

fn effective_daemon_info(base: &RefCell<DaemonInfo>, backend: &LocalBackend) -> DaemonInfo {
    let mut info = base.borrow().clone();
    if matches!(info.environment, Environment::Paper | Environment::Replay) {
        info.execute_enabled = false;
        info.ws_action_inflight = None;
    }
    if let LocalBackend::Live { state } = backend
        && let LiveSlotState::Ready(slot) = &*state.borrow()
    {
        let live_venue_exec = matches!(
            info.environment,
            Environment::Testnet | Environment::Mainnet
        ) && slot.execute_enabled;
        info.execute_enabled = live_venue_exec;
        if live_venue_exec || info.environment == Environment::Paper {
            let settings = slot.ctx.risk_gate.settings();
            info.max_order_notional = settings.max_order_notional;
            info.max_market_exposure = settings.max_market_exposure;
            info.max_account_exposure = settings.max_account_exposure;
            info.max_adverse_price_bps = Some(settings.effective_max_adverse_price_bps());
            info.max_spread_bps = Some(settings.effective_max_spread_bps());
            info.db_health = slot.ctx.db_health();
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
    client_disconnected: Option<watch::Receiver<bool>>,
) -> Result<(bool, CommandResult), CommandError> {
    let mut result = crate::command::compile_result(&request.expression)?;

    match &result.command.action {
        Action::Connect { .. } | Action::Disconnect => {
            return Err(CommandError::new(
                "unsupported_command",
                format!(
                    "Runtime `connect`/`disconnect` has been removed; restart with `velo start --environment {environment} --live` for live execution."
                ),
            ));
        }
        Action::Handover { .. } => {
            return Err(CommandError::new(
                "unsupported_command",
                "Strategy `handover` has been removed; stop and start the replacement strategy instead.",
            ));
        }
        Action::CustomStrategyCommand { .. } => {
            return Err(CommandError::new(
                "unsupported_command",
                "Custom strategy commands have been removed.",
            ));
        }
        _ => {}
    }

    // 1. Replay control commands
    if let Action::Replay { command } = &result.command.action {
        let LocalBackend::Historical(jobs) = backend else {
            return Err(CommandError::new(
                "replay_environment_required",
                "Connect to velod --environment replay to use replay commands",
            ));
        };
        if environment != Environment::Replay {
            return Err(CommandError::new(
                "replay_environment_required",
                "Connect to velod --environment replay to use replay commands",
            ));
        }
        let status = jobs.handle_replay(command).await?;
        result.exchange = Some(ExchangeResult::ReplayStatus(status));
        return Ok((false, result));
    }

    // 2. Strategy lifecycle & hot params
    if let Action::Strategy { command } = &result.command.action {
        if result.command.edge || result.command.condition.is_some() {
            return Err(CommandError::new(
                "unsupported_strategy_control",
                "Strategy controls require a local command without conditions",
            ));
        }
        let runs = supervisor
            .handle(
                command,
                result.command.instrument.as_deref(),
                request.instrument.as_deref(),
                request.workdir.as_deref(),
            )
            .await?;
        result.exchange = Some(ExchangeResult::StrategyRuns(runs));
        return Ok((environment == Environment::Paper, result));
    }

    let explicit_or_session: Option<String> = result
        .command
        .instrument
        .clone()
        .or_else(|| request.instrument.clone());
    let explicit_or_session = if result.command.account_scope {
        None
    } else {
        explicit_or_session.as_deref()
    };
    if result.command.account_scope && matches!(backend, LocalBackend::Historical(_)) {
        return Err(CommandError::new(
            "instrument_required",
            "Replay close requires an explicit instrument",
        ));
    }

    match backend {
        LocalBackend::Historical(jobs) => {
            let res = jobs
                .execute_command(&result.command, request.instrument.as_deref())
                .await?;
            let simulated = result.command.action.creates_order()
                || matches!(
                    result.command.action,
                    Action::Cancel { .. } | Action::CancelAll
                );
            Ok((simulated, res))
        }
        LocalBackend::Live { state } => {
            let slot = match &*state.borrow() {
                LiveSlotState::Ready(slot) => (**slot).clone(),
                LiveSlotState::Unavailable(reason) => {
                    return Err(CommandError::new(
                        "live_node_unavailable",
                        format!("Live node is currently unavailable ({reason})."),
                    ));
                }
            };
            if environment != Environment::Paper && !slot.execute_enabled {
                return dispatch_readonly_live(&slot.ctx, result, environment, explicit_or_session)
                    .await;
            }
            if requires_explicit_instrument(&result.command) && explicit_or_session.is_none() {
                return Err(instrument_required());
            }
            let res = slot
                .ctx
                .execute_manual_command_with_cancel(
                    &result.command,
                    explicit_or_session,
                    client_disconnected,
                )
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
    mut result: CommandResult,
    environment: Environment,
    instrument_query: Option<&str>,
) -> Result<(bool, CommandResult), CommandError> {
    match &result.command.action {
        Action::Use { .. } => {
            let res = ctx
                .execute_manual_command(&result.command, instrument_query)
                .await?;
            Ok((false, res))
        }
        Action::Query {
            target, instrument, ..
        } if target == "quote" => {
            let selected = instrument
                .as_deref()
                .or(instrument_query)
                .ok_or_else(instrument_required)?;
            let inst = ctx.resolve_instrument(selected)?;
            result.quote = Some(ctx.query_venue_quote(&inst).await?);
            Ok((false, result))
        }
        Action::Query { target, .. } if matches!(target.as_str(), "instrument" | "instruments") => {
            let res = ctx
                .execute_manual_command(&result.command, instrument_query)
                .await?;
            Ok((false, res))
        }
        Action::Query { .. } => Err(crate::command::unconfigured_account(
            environment,
            "query account or execution state",
        )),
        Action::Halt | Action::Resume => Err(crate::command::unconfigured_account(
            environment,
            "manage account trading risk",
        )),
        Action::Leverage { .. } | Action::Margin { .. } | Action::IsolatedMargin { .. } => Err(
            crate::command::unconfigured_account(environment, "change margin settings"),
        ),
        Action::Cancel { .. }
        | Action::CancelAll
        | Action::Amend { .. }
        | Action::Protect { .. }
        | Action::Close { .. }
        | Action::CloseAll
        | Action::Nuke { .. } => Err(crate::command::unconfigured_account(
            environment,
            "manage live orders or positions",
        )),
        Action::Limit { .. } | Action::Market { .. } => {
            let plain = result.command.condition.is_none()
                && !result.command.reduce_only
                && !result.command.edge;
            if !plain {
                return Err(crate::command::unconfigured_account(
                    environment,
                    "submit live orders",
                ));
            }
            let inst = match instrument_query {
                Some(q) => ctx.resolve_instrument(q)?,
                None => return Err(instrument_required()),
            };
            let quote = ctx.query_quote(&inst).await.ok();
            let evaluated = crate::command::evaluate_compiled(result, environment, &inst, quote)?;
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

    match &result.command.action {
        Action::Use { symbol } => {
            let inst = resolve_fixture(symbol)?;
            result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(inst)));
            return Ok(result);
        }
        Action::Query {
            target, instrument, ..
        } => {
            let effective = instrument.as_deref().or(instrument_query);
            match target.as_str() {
                "instruments" => {
                    result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                        page: 1,
                        page_size: 50,
                        total: 1,
                        instruments: vec![instrument_to_info(&fixture)],
                    }));
                    return Ok(result);
                }
                "instrument" => {
                    let q = effective.ok_or_else(instrument_required)?;
                    let inst = resolve_fixture(q)?;
                    result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(inst)));
                    return Ok(result);
                }
                "quote" => {
                    let q = effective.ok_or_else(instrument_required)?;
                    let _ = resolve_fixture(q)?;
                }
                "status" | "recovery" | "risk" | "pending" | "orders" | "positions"
                | "balance" | "balances" | "order" | "fills" | "history" | "funding"
                | "leverage" => {}
                other => {
                    return Err(CommandError::new(
                        "unsupported_query",
                        format!("Unsupported query target {other:?} in {environment}"),
                    ));
                }
            }
        }
        _ => {
            if requires_explicit_instrument(&result.command) {
                let q = instrument_query.ok_or_else(instrument_required)?;
                let _ = resolve_fixture(q)?;
            } else if let Some(explicit) = result.command.instrument.as_deref() {
                let _ = resolve_fixture(explicit)?;
            }
        }
    }

    crate::command::evaluate_compiled(result, environment, &fixture, None)
}

fn requires_explicit_instrument(command: &CompiledCommand) -> bool {
    match &command.action {
        Action::CloseAll => !command.account_scope,
        Action::CancelAll
        | Action::Cancel { .. }
        | Action::Amend { .. }
        | Action::Market { .. }
        | Action::Limit { .. }
        | Action::Stop { .. }
        | Action::Take { .. }
        | Action::Scale { .. }
        | Action::TrailingStop { .. }
        | Action::Protect { .. }
        | Action::Close { .. }
        | Action::Leverage { .. }
        | Action::Margin { .. }
        | Action::IsolatedMargin { .. } => true,
        Action::Query { target, .. } => target == "quote",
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
