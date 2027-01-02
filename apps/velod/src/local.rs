//! Local IPC v8.0 command dispatcher running on the single-threaded `tokio::task::LocalSet`
//! alongside Nautilus `LiveNode`.
//!
//! Supports persistent multi-request connections so the CLI REPL reuses a single `LocalConnection`
//! with zero per-command reconnect overhead.

use std::{
    cell::RefCell,
    collections::VecDeque,
    future::{Future, poll_fn},
    io,
    pin::Pin,
    rc::Rc,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use futures::Stream;

use nautilus_model::instruments::{Instrument, InstrumentAny};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    sync::{Semaphore, mpsc, watch},
    time::{Instant, timeout},
};
use velo_command::{
    command::{Command, QueryTarget, StratCmd},
    ipc::{FrameError, LocalListener, read_frame, write_frame},
    protocol::{
        CommandError, CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult,
        InstrumentPage, IpcRequest, Reply, Request,
    },
};

use velod::{
    live_host::{LiveNodeContext, ManualMarket, instrument_to_info},
    risk_guard::LiveRiskSupervisor,
};

use crate::{
    reporting::{Report, Reports},
    strategies::{SupervisorBackend, VeloStrategySupervisor},
};

const MAX_CONNECTIONS: usize = 32;
const MAX_CONTROL_CONNECTIONS: usize = 8;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "../tests/support/cli_session.rs"]
mod cli_session;
#[cfg(test)]
#[path = "../tests/supervision/ipc.rs"]
mod supervision_tests;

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

#[cfg(test)]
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

// Exercise the actual accept loop with a bounded duplex connection and
// deterministic listener failures on both Unix sockets and Windows pipes.
pub(crate) trait IpcListener {
    type Stream: AsyncRead + AsyncWrite + Unpin + 'static;
    async fn accept(&mut self) -> io::Result<Self::Stream>;
}

impl IpcListener for LocalListener {
    type Stream = velo_command::ipc::LocalConnection;
    async fn accept(&mut self) -> io::Result<Self::Stream> {
        LocalListener::accept(self).await
    }
}

// Cancellation can drop IPC during history initialization or while draining.
// The hosted node and a queued blocking resume can both outlive this future.
struct IpcGuard(Option<LiveRiskSupervisor>);

impl Drop for IpcGuard {
    fn drop(&mut self) {
        if let Some(gate) = &self.0 {
            gate.fail_live_session();
        }
    }
}

#[cfg(test)]
pub async fn run_with_node_exit(
    listener: &mut impl IpcListener,
    environment: Environment,
    shutdown: impl Future<Output = io::Result<()>>,
    backend: LocalBackend,
    reports: Reports,
    daemon_info: DaemonInfo,
    unexpected_exit_rx: Option<mpsc::UnboundedReceiver<anyhow::Result<()>>>,
) -> io::Result<()> {
    run_with_audit(
        listener,
        environment,
        shutdown,
        backend,
        reports,
        daemon_info,
        unexpected_exit_rx,
        None,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
pub async fn run_with_audit(
    listener: &mut impl IpcListener,
    environment: Environment,
    shutdown: impl Future<Output = io::Result<()>>,
    backend: LocalBackend,
    reports: Reports,
    daemon_info: DaemonInfo,
    mut unexpected_exit_rx: Option<mpsc::UnboundedReceiver<anyhow::Result<()>>>,
    audit: Option<velo_storage::audit_log::AuditLog>,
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
    let mut guard = IpcGuard(match &backend {
        LocalBackend::Live { state } => Some(state.borrow().ctx.risk_gate()),
        _ => None,
    });
    // The service has reported readiness. Poll both stop sources while
    // opening diagnostic history, but accept no commands until it resolves.
    // Dropping this future cannot release the listener: the runtime owner
    // retains it until all blocking work (including a late open) has ended.
    let history = VeloStrategySupervisor::with_history(supervisor_backend);
    let mut supervisor = None;
    let (accepting, stop_accepting) = watch::channel(());
    let (ipc_shutdown_tx, mut ipc_shutdown_rx) = watch::channel(false);
    let daemon_info = Rc::new(RefCell::new(daemon_info));
    tokio::pin!(shutdown, history);

    let result = loop {
        tokio::select! {
            biased;
            node_exit = async {
                match unexpected_exit_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let error = match node_exit {
                    Some(Ok(())) => io::Error::other("LiveNode exited unexpectedly"),
                    Some(Err(err)) => io::Error::other(err),
                    None => io::Error::other("LiveNode exit channel closed unexpectedly"),
                };
                break Err(error);
            }
            result = &mut shutdown => break result,
            changed = ipc_shutdown_rx.changed() => {
                if changed.is_err() {
                    break Err(io::Error::other("IPC shutdown channel closed unexpectedly"));
                }
                if *ipc_shutdown_rx.borrow() {
                    break Ok(());
                }
            }
            ready = &mut history, if supervisor.is_none() => {
                let mut ready=ready;
                ready.audit=audit.clone();
                let ready = Rc::new(ready);
                if let LocalBackend::Live { state } = &backend {
                    register_supervisor_emergency_participant(&state.borrow().ctx, &ready);
                }
                supervisor = Some(ready);
            }
            connection = listener.accept(), if supervisor.is_some() => {
                let stream = match connection {
                    Ok(stream) => stream,
                    Err(error) => break Err(error),
                };
                if let Ok(permit) = connection_permits.clone().try_acquire_owned() {
                    let backend = backend.clone();
                    let reports = reports.clone();
                    let supervisor = Rc::clone(supervisor.as_ref().expect("history initialized"));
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

    // Every exit, including signal and listener errors, invalidates pending
    // openings in this poll, before a connection or strategy can run again.
    let deadline = guard.0.as_ref().map(|gate| {
        let deadline = gate.live_drain_deadline();
        if result.is_err() {
            gate.fail_live_session();
        } else {
            gate.begin_live_drain();
        }
        deadline
    });
    drop(accepting);
    let drain = async {
        if let Some(supervisor) = supervisor {
            supervisor.shutdown().await;
        }
        let _drained = connection_permits
            .acquire_many(total_connection_slots as u32)
            .await
            .map_err(io::Error::other)?;
        Ok(())
    };
    let drained = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, drain)
            .await
            .unwrap_or_else(|_| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Timed out draining live IPC",
                ))
            }),
        None => drain.await,
    };
    if drained.is_ok() {
        guard.0 = None;
    }
    // Always await drain, but never replace the originating error with a
    // secondary timeout. On drain failure the guard also vetoes clean exit.
    result.and(drained)
}

// REPL and watch sessions can idle indefinitely between requests. Replay the
// first byte into the shared v8 decoder so header and body share one deadline.
#[cfg(test)]
async fn read_request(
    stream: &mut (impl AsyncRead + Unpin),
) -> Result<Option<IpcRequest>, FrameError> {
    Ok(read_timed_request(stream)
        .await?
        .map(|(_, request)| request))
}

type IncomingFrame = Result<Option<(Instant, IpcRequest)>, FrameError>;

async fn read_timed_request(stream: &mut (impl AsyncRead + Unpin)) -> IncomingFrame {
    let mut first = [0];
    if stream.read(&mut first).await? == 0 {
        return Ok(None);
    }
    let received = Instant::now();
    let mut frame = first.as_slice().chain(stream);
    tokio::select! {
        biased;
        // Treat expiry as a disconnect. An error reply could hold the slot
        // for another write timeout when the peer is no longer reading.
        () = tokio::time::sleep(FRAME_TIMEOUT) => Ok(None),
        result = read_frame(&mut frame) => result.map(|req| req.map(|req| (received, req))),
    }
}

// The same decoder owns any partial header/body across a parameter reply.
// Read ahead to observe EOF, but never dispatch two commands concurrently.
struct Incoming {
    frames: Pin<Box<dyn Stream<Item = IncomingFrame>>>,
    buffered: VecDeque<(Instant, IpcRequest)>,
    closed: bool,
}

impl Incoming {
    fn new(reader: impl AsyncRead + Unpin + 'static) -> Self {
        Self {
            frames: Box::pin(futures::stream::unfold(reader, |mut reader| async move {
                let frame = read_timed_request(&mut reader).await;
                Some((frame, reader))
            })),
            buffered: VecDeque::new(),
            closed: false,
        }
    }

    fn next(&mut self, cx: &mut Context<'_>) -> Poll<IncomingFrame> {
        if let Some(frame) = self.buffered.pop_front() {
            return Poll::Ready(Ok(Some(frame)));
        }
        self.frames
            .as_mut()
            .poll_next(cx)
            .map(|frame| frame.unwrap_or(Ok(None)))
    }

    fn disconnected(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // Bound lookahead. A peer that exceeds this window must wait for
        // a response before another update can safely be admitted.
        while !self.closed && self.buffered.len() < 2 {
            match self.frames.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(Some(frame)))) => self.buffered.push_back(frame),
                Poll::Ready(_) => self.closed = true,
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(())
    }
}

#[derive(Clone)]
pub(crate) struct ParamLease {
    pub deadline: Instant,
    pub connected: Rc<dyn Fn() -> bool>,
}

tokio::task_local! {
    // Scoped to this IPC dispatch only. Direct supervisor callers use their
    // own oneshot lifetime and the normal control deadline.
    pub(crate) static PARAM_LEASE: ParamLease;
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    stream: impl AsyncRead + AsyncWrite + Unpin + 'static,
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
    let (reader, mut stream) = tokio::io::split(stream);
    let incoming = Rc::new(RefCell::new(Incoming::new(reader)));
    let mut selected = None;
    loop {
        let next = tokio::select! {
            biased;
            _ = stop_accepting.changed() => break,
            req = poll_fn(|cx| incoming.borrow_mut().next(cx)) => req,
        };

        let (received, ipc_req) = match next {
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

        let is_set = matches!(
            &request.command,
            Command::Strat {
                cmd: StratCmd::Set { .. }
            }
        );
        let is_close = matches!(request.command, Command::Close { .. });
        let dispatch = |cancel| {
            dispatch_request(
                request,
                environment,
                backend,
                supervisor,
                &mut selected,
                cancel,
            )
        };
        let result = if is_close {
            supervise_close(&incoming, |cancel| dispatch(Some(cancel))).await
        } else if is_set {
            // Leave time to reply before the Paper CLI's 10 s deadline.
            let budget = if environment == Environment::Paper {
                9
            } else {
                15
            };
            let waker = poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
            let reader = Rc::downgrade(&incoming);
            let lease = ParamLease {
                deadline: received + Duration::from_secs(budget),
                connected: Rc::new(move || {
                    reader.upgrade().is_some_and(|reader| {
                        reader
                            .borrow_mut()
                            .disconnected(&mut Context::from_waker(&waker))
                            .is_pending()
                    })
                }),
            };
            tokio::select! {
                biased;
                _ = stop_accepting.changed() => break,
                _ = poll_fn(|cx| incoming.borrow_mut().disconnected(cx)) => {
                    if incoming.borrow().closed { break; }
                    Err(CommandError::new("strategy_control_unavailable",
                        "Too many pipelined commands. Check 'strat status' with --json before retrying."))
                }
                // Keep the extra select future off the Windows LocalSet
                // stack. Ordinary queries still await dispatch directly.
                result = Box::pin(PARAM_LEASE.scope(lease, dispatch(None))) => result,
            }
        } else {
            dispatch(None).await
        };
        let reply = match result {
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

// Keep the normal close state machine alive after EOF. It distinguishes
// unsubmitted legs from an IOC whose receipt is already outstanding.
async fn supervise_close<T, F: Future<Output = T>>(
    incoming: &RefCell<Incoming>,
    dispatch: impl FnOnce(watch::Receiver<bool>) -> F,
) -> T {
    let (cancel, cancelled) = watch::channel(false);
    let mut run = Box::pin(dispatch(cancelled));
    tokio::select! {
        biased;
        () = poll_fn(|cx| incoming.borrow_mut().disconnected(cx)) => {
            cancel.send_replace(true);
            run.await
        }
        result = &mut run => result,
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
    cancel: Option<watch::Receiver<bool>>,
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
        // A one-shot CLI also sends --instrument on every account poll.
        // Rehydrate streams only for market queries or trading commands.
        // Account queries still get their symbol via explicit_or_session.
        let needs_stream = match &command {
            Command::Query { target } => matches!(
                target,
                QueryTarget::Quote { .. }
                    | QueryTarget::Book { .. }
                    | QueryTarget::Instrument { .. }
            ),
            Command::Halt | Command::Resume | Command::Risk { .. } => false,
            _ => true,
        };
        if needs_stream
            && selected.is_none()
            && let Some(symbol) = request.instrument.as_deref()
            && let Ok(inst) = ctx.resolve_instrument(symbol)
        {
            *selected = ctx.subscribe_manual_market(inst.id()).ok();
        }
    }

    if let Command::Audit { cmd } = &command {
        let query = cmd.clone();
        let dropped = supervisor.audit.as_ref().map_or(0, |a| a.dropped_count());
        let page = tokio::task::spawn_blocking(move || {
            velo_storage::audit_log::query_page(environment, &query, dropped)
        })
        .await
        .map_err(|e| CommandError::new("audit_log_failed", e.to_string()))?
        .map_err(|e| CommandError::new("audit_log_failed", e.to_string()))?;
        result.exchange = Some(ExchangeResult::AuditLogs(page));
        return Ok((environment == Environment::Paper, result));
    }

    // 2. Strategy lifecycle & hot params
    if let Command::Strat { cmd } = &command {
        result.exchange = Some(if let StratCmd::Deploy { name, payload, .. } = cmd {
            let payload = payload
                .as_deref()
                .filter(|p| p.manifest.name == *name)
                .ok_or_else(|| {
                    CommandError::new("bundle_invalid", "Missing verified deployment payload")
                })?;
            // Do not echo source or parameter values into replies or daemon reports.
            result.command = Command::Strat {
                cmd: StratCmd::Deploy {
                    name: name.clone(),
                    payload: None,
                    prebuilt: false,
                    params: Vec::new(),
                },
            };
            ExchangeResult::StrategyDeployed(supervisor.deploy(payload).await?)
        } else if matches!(cmd, StratCmd::Logs { .. }) {
            ExchangeResult::StrategyLogs(supervisor.logs(cmd, request.project_scoped).await?)
        } else {
            ExchangeResult::StrategyRuns(
                supervisor
                    .handle(cmd, request.instrument.as_deref(), request.project_scoped)
                    .await?,
            )
        });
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
                .execute_manual_command_with_cancel(&command, explicit_or_session, cancel)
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

#[cfg(test)]
mod param_tests {
    use super::*;
    use crate::reporting::Reporter;
    use nautilus_common::msgbus::{publish_bar, switchboard::get_bars_topic};
    use nautilus_model::{
        data::{Bar, BarType},
        identifiers::{TraderId, Venue},
        types::{Money, Price, Quantity},
    };
    use tokio::io::AsyncWriteExt;
    use velo_command::{
        ipc::{Endpoint, LocalClient, connect},
        strategy::{StrategyState, StrategyStatus},
    };
    use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};

    fn command_request(expression: impl AsRef<str>) -> IpcRequest {
        IpcRequest::Command(Request {
            command: Command::parse_repl(expression.as_ref()).unwrap(),
            instrument: None,
            project_scoped: false,
        })
    }

    fn paper_info() -> DaemonInfo {
        DaemonInfo {
            daemon_kind: velo_command::protocol::DaemonKind::Velod,
            daemon_version: env!("CARGO_PKG_VERSION").into(),
            ipc_schema_version: velo_command::protocol::IPC_SCHEMA_VERSION,
            engine_parity_version: velo_command::protocol::ENGINE_PARITY_VERSION,
            sdk_version: velo_command::sdk_assets::SDK_VERSION.into(),
            sdk_sha256: velo_command::sdk_assets::SDK_SHA256.clone(),
            capabilities: Vec::new(),
            server_instance_id: None,
            active_jobs: None,
            pid: std::process::id(),
            environment: Environment::Paper,
            execute_enabled: false,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: Some("velod-paper.log".into()),
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            perp_dexes: None,
            ws_action_inflight: None,
            dms_timeout_secs: None,
        }
    }

    async fn read_status(peer: &mut LocalClient) -> StrategyStatus {
        let reply: Reply = timeout(Duration::from_secs(12), read_frame(peer))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Reply::CommandResult {
            result:
                CommandResult {
                    exchange: Some(ExchangeResult::StrategyRuns(mut runs)),
                    ..
                },
            ..
        } = reply
        else {
            panic!("{reply:?}")
        };
        runs.remove(0)
    }

    async fn command(endpoint: &Endpoint, text: &str) -> StrategyStatus {
        let mut peer = connect(endpoint).await.unwrap();
        write_frame(&mut peer, &command_request(text))
            .await
            .unwrap();
        read_status(&mut peer).await
    }

    #[tokio::test(start_paused = true)]
    async fn prefetch_retains_partial_frames_without_extending_the_deadline() {
        let (mut peer, reader) = tokio::io::duplex(4096);
        let mut incoming = Incoming::new(reader);
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &command_request("strat status"))
            .await
            .unwrap();
        peer.write_all(&bytes[..1]).await.unwrap();
        assert!(futures::poll!(poll_fn(|cx| incoming.disconnected(cx))).is_pending());
        tokio::time::advance(FRAME_TIMEOUT / 2).await;
        peer.write_all(&bytes[1..]).await.unwrap();
        assert!(matches!(
            poll_fn(|cx| incoming.next(cx)).await.unwrap(),
            Some((_, IpcRequest::Command(_)))
        ));
        peer.write_all(&bytes[..1]).await.unwrap();
        assert!(futures::poll!(poll_fn(|cx| incoming.disconnected(cx))).is_pending());
        tokio::time::advance(FRAME_TIMEOUT / 2).await;
        peer.write_all(&bytes[1..10]).await.unwrap();
        assert!(futures::poll!(poll_fn(|cx| incoming.next(cx))).is_pending());
        tokio::time::advance(FRAME_TIMEOUT / 2).await;
        assert!(poll_fn(|cx| incoming.next(cx)).await.unwrap().is_none());
    }

    #[test]
    fn paper_pipe_expires_or_withdraws_only_unsubmitted_updates() {
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("strategies")).unwrap();
        velo_command::test_project::write_test_strategy_project(
            dir.path().join("strategies/pcheck"),
            r#"export default {
            params:{size:{type:"integer",default:1,min:1,max:9}},on_bar(c){c.log("B"+c.params.size)}
        }"#,
        )
        .unwrap();
        let exercise = |ctx: LiveNodeContext| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let environment = Environment::Paper;
            let namespace = format!("pcheck-{}", std::process::id());
            let endpoint = Endpoint::with_namespace(environment, &namespace)?;
            let mut listener = LocalListener::bind(&endpoint)?;
            let reporter = Reporter::start()?;
            let reports = reporter.sender();
            let state = new_shared_live_state(ctx, true, None);
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment,
                state: state.clone(),
            }));
            let server = tokio::task::spawn_local({
                let supervisor = supervisor.clone();
                async move {
                    let (_accepting, stopped) = watch::channel(());
                    loop {
                        let stream = listener.accept().await.unwrap();
                        let backend = LocalBackend::Live {
                            state: state.clone(),
                        };
                        let supervisor = supervisor.clone();
                        let stopped = stopped.clone();
                        let reports = reports.clone();
                        tokio::task::spawn_local(async move {
                            serve(
                                stream,
                                environment,
                                &backend,
                                &reports,
                                &supervisor,
                                &RefCell::new(paper_info()),
                                &Semaphore::new(MAX_CONNECTIONS),
                                watch::channel(false).0,
                                stopped,
                            )
                            .await;
                        });
                    }
                }
            });
            let mut main = connect(&endpoint).await?;
            let IpcRequest::Command(mut start) = command_request(
                "strat start pcheck --symbol BTC --candle 1m --bar-source external",
            ) else {
                unreachable!()
            };
            velo_command::test_project::bind_start(
                &mut start.command,
                &dir.path().join("strategies"),
            );
            write_frame(&mut main, &IpcRequest::Command(start))
                .await
                .unwrap();
            let id = read_status(&mut main).await.run_id;
            let status = format!("strat status {id}");
            let pause = format!("strat pause {id}");
            let resume = format!("strat resume {id}");
            let wait = |bars| {
                let status = &status;
                let endpoint = &endpoint;
                async move {
                    timeout(FRAME_TIMEOUT, async {
                        loop {
                            let s = command(endpoint, status).await;
                            if s.state == StrategyState::Running && s.bars_processed == bars {
                                break s;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .unwrap()
                }
            };
            wait(0).await;
            let publish = |n: u64| {
                let bt = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
                let px = Price::from("50000.0");
                let ts = (n * 60_000_000_000).into();
                publish_bar(
                    get_bars_topic(bt),
                    &Bar::new(bt, px, px, px, px, Quantity::from("0.001"), ts, ts),
                );
            };
            let set = |value| format!("strat set {id} -p size={value}");
            let cli = |value| {
                let test_bin = std::env::current_exe().unwrap();
                let bin = test_bin
                    .ancestors()
                    .find(|p| p.ends_with("deps") || p.ends_with("build"))
                    .unwrap()
                    .parent()
                    .unwrap()
                    .join(format!("velo{}", std::env::consts::EXE_SUFFIX));
                let mut cmd = std::process::Command::new(bin);
                cmd.env("VELO_IPC_NAMESPACE", &namespace)
                    .env("VELO_DATA_DIR", dir.path())
                    .env("VELO_DAEMON_BIN", dir.path().join("no-autostart"))
                    .env("VELO_ALIASES_FILE", dir.path().join("aliases.json"))
                    .args(["--environment", "paper"]);
                let input = set(value);
                tokio::task::spawn_blocking(move || cli_session::run(&mut cmd, &input))
            };
            command(&endpoint, &pause).await;
            publish(1);
            let started = Instant::now();
            let first = cli(2);
            tokio::time::sleep(Duration::from_millis(350)).await;
            publish(2);
            let second = cli(3);
            publish(3);
            for _ in 0..10 {
                let mut early = connect(&endpoint).await?;
                write_frame(&mut early, &command_request(set(4)))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
                drop(early);
            }
            for result in [first.await?, second.await?] {
                assert!(!result.status.success());
                assert!(
                    String::from_utf8_lossy(&result.stderr).contains("expired before submission"),
                    "{result:?}"
                );
            }
            tokio::time::sleep_until(started + Duration::from_secs(11)).await;
            assert_eq!(command(&endpoint, &status).await.param_version, 1);
            publish(4);
            command(&endpoint, &resume).await;
            let s = wait(4).await;
            assert_eq!(s.param_version, 1);
            assert_eq!(s.recent_logs, ["B1"; 4]);
            command(&endpoint, &pause).await;
            publish(5);
            let started = Instant::now();
            assert!(!cli(5).await?.status.success());
            tokio::time::sleep_until(started + Duration::from_secs(16)).await;
            command(&endpoint, &resume).await;
            assert_eq!(wait(5).await.param_version, 1);

            // Resume on this pipe cannot overtake Set. Independent resume
            // releases the barrier, and the prefetched command gets reply #2.
            command(&endpoint, &pause).await;
            publish(6);
            for _ in 0..9 {
                let mut early = connect(&endpoint).await?;
                write_frame(&mut early, &command_request(set(4)))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            write_frame(&mut main, &command_request(set(6)))
                .await
                .unwrap();
            write_frame(&mut main, &command_request(&resume))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                command(&endpoint, &status).await.state,
                StrategyState::Paused
            );
            publish(7);
            command(&endpoint, &resume).await;
            let applied = read_status(&mut main).await;
            assert_eq!(applied.param_version, 2);
            assert_eq!(applied.bars_processed, 6);
            assert!(matches!(
                read_frame::<_, Reply>(&mut main).await.unwrap(),
                Some(Reply::CommandError { .. })
            ));
            assert_eq!(
                wait(7).await.recent_logs,
                ["B1", "B1", "B1", "B1", "B1", "B1", "B6"]
            );

            // Lose the response after commitment. Do not roll back.
            write_frame(&mut main, &command_request(set(7)))
                .await
                .unwrap();
            timeout(FRAME_TIMEOUT, async {
                while command(&endpoint, &status).await.param_version != 3 {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            drop(main);
            assert_eq!(command(&endpoint, &status).await.params["size"], 7);
            server.abort();
            supervisor.shutdown().await;
            Ok(())
        };
        tokio::task::LocalSet::new().block_on(&rt, async {
            LiveNodeHost::build_paper(
                TraderId::from("PAPER-RUN-001"),
                Venue::from("HYPERLIQUID"),
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap()
            .run_hosted(exercise)
            .await
            .unwrap();
        });
    }
}
