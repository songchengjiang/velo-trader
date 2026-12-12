//! Local IPC command dispatcher running on the single-threaded `tokio::task::LocalSet`
//! alongside Nautilus `LiveNode` (or `BacktestJobManager` for historical modes).
//!
//! Zero direct Hyperliquid coupling: interacts solely through [`LiveNodeContext`],
//! [`BacktestJobManager`], and [`VeloStrategySupervisor`].

use std::{future::Future, io, rc::Rc, sync::Arc, time::Duration};

use nautilus_model::instruments::{Instrument, InstrumentAny};
use tokio::{
    sync::{Semaphore, watch},
    time::timeout,
};
use velo_command::{
    dsl::{Action, CompiledCommand, StrategyCommand},
    ipc::{FrameError, LocalConnection, LocalListener, MAX_FRAME_BYTES, read_frame, write_frame},
    protocol::{
        CancelBatchResult, CancelBatchStatus, CommandError, CommandResult, ControlRequest,
        DaemonInfo, Environment, ExchangeResult, InstrumentPage, IpcRequest, Reply, Request,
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
const MAX_CANCEL_DETAILS: usize = 100;
const MAX_CANCEL_MESSAGE_BYTES: usize = 400;

#[cfg(test)]
mod tests;

/// Active engine backend attached to the IPC listener.
#[derive(Clone)]
pub enum LocalBackend {
    /// Live (`testnet`/`mainnet`) or online/simulated `paper` hosted on Nautilus `LiveNode`.
    Live {
        ctx: LiveNodeContext,
        execute_enabled: bool,
    },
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
    let total_connection_slots = MAX_CONNECTIONS + MAX_CONTROL_CONNECTIONS;
    let connection_permits = Arc::new(Semaphore::new(total_connection_slots));
    let command_permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let supervisor_backend = match &backend {
        LocalBackend::Live {
            ctx,
            execute_enabled,
        } => SupervisorBackend::Live {
            environment,
            ctx: ctx.clone(),
            execute_enabled: *execute_enabled,
        },
        LocalBackend::Historical(jobs) => SupervisorBackend::Backtest {
            environment,
            jobs: Arc::clone(jobs),
        },
        LocalBackend::OfflinePaperFixture => SupervisorBackend::OfflinePaperFixture,
        LocalBackend::OfflineUnavailable => SupervisorBackend::OfflineUnavailable(environment),
    };
    let supervisor = Rc::new(VeloStrategySupervisor::new(supervisor_backend));
    if let LocalBackend::Live { ctx, .. } = &backend {
        let participant: std::rc::Weak<dyn velod::nuke_manager::EmergencyStopParticipant> =
            Rc::downgrade(&supervisor)
                as std::rc::Weak<dyn velod::nuke_manager::EmergencyStopParticipant>;
        ctx.register_emergency_participant(participant);
    }
    let (accepting, stop_accepting) = watch::channel(());
    let (ipc_shutdown_tx, mut ipc_shutdown_rx) = watch::channel(false);
    let daemon_info = Arc::new(daemon_info);
    tokio::pin!(shutdown);

    let result = loop {
        tokio::select! {
            result = &mut shutdown => break result,
            changed = ipc_shutdown_rx.changed() => {
                if changed.is_err() || *ipc_shutdown_rx.borrow() {
                    break Ok(());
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
                    let daemon_info = Arc::clone(&daemon_info);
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
    supervisor: &VeloStrategySupervisor,
    daemon_info: &DaemonInfo,
    command_permits: &Semaphore,
    ipc_shutdown_tx: watch::Sender<bool>,
    mut stop_accepting: watch::Receiver<()>,
) {
    let request = tokio::select! {
        biased;
        _ = stop_accepting.changed() => return,
        request = timeout(FRAME_TIMEOUT, read_frame::<_, IpcRequest>(&mut stream)) => request,
    };

    let request = match request {
        Ok(Ok(Some(IpcRequest::Control(ControlRequest::DaemonInfo)))) => {
            let reply = Reply::DaemonInfo {
                info: effective_daemon_info(daemon_info, backend),
            };
            let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
            return;
        }
        Ok(Ok(Some(IpcRequest::Control(ControlRequest::Shutdown)))) => {
            // Trigger graceful shutdown, acknowledge immediately, and exit serve() so the
            // connection permit is dropped before `connection_permits.acquire_many(...)`.
            let _ = ipc_shutdown_tx.send(true);
            let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &Reply::ShutdownAck)).await;
            return;
        }
        Ok(Ok(Some(IpcRequest::Command(request)))) => request,
        Ok(Err(error)) => {
            let reply = Reply::CommandError {
                error: frame_error(error),
            };
            let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
            reports.send(Report::Command(reply));
            return;
        }
        Ok(Ok(None)) | Err(_) => return,
    };

    // Never park DSL commands waiting for a command permit while holding one of the reserved
    // connection/control admission slots; reject overflow immediately so DaemonInfo/Shutdown
    // remain guaranteed admission under full 32-command saturation.
    let Ok(_command_permit) = command_permits.try_acquire() else {
        let reply = Reply::CommandError {
            error: CommandError::new(
                "too_many_requests",
                "velod is busy processing the maximum number of concurrent commands; retry shortly",
            ),
        };
        let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
        reports.send(Report::Command(reply));
        return;
    };

    let mut reply = match dispatch_request(request, environment, backend, supervisor).await {
        Ok((simulated, result)) => Reply::CommandResult { simulated, result },
        Err(error) => Reply::CommandError { error },
    };

    if matches!(backend, LocalBackend::Live { .. }) {
        limit_cancel_batch_reply(&mut reply);
    }

    let sent = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
    reports.send(Report::Command(reply));
    if matches!(sent, Ok(Err(FrameError::InvalidLength { .. }))) {
        let reply = Reply::CommandError {
            error: CommandError::new(
                "response_too_large",
                "The result exceeds the CLI response size limit. Check the velod output.",
            ),
        };
        let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
    }
}

fn effective_daemon_info(base: &DaemonInfo, backend: &LocalBackend) -> DaemonInfo {
    let mut info = base.clone();
    if let LocalBackend::Live { ctx, .. } = backend {
        let settings = ctx.risk_gate.settings();
        info.max_order_notional = settings.max_order_notional;
        info.max_market_exposure = settings.max_market_exposure;
        info.db_health = ctx.db_health();
    }
    info
}

fn cancel_batch_mut(reply: &mut Reply) -> Option<&mut CancelBatchResult> {
    match reply {
        Reply::CommandResult {
            result:
                CommandResult {
                    exchange: Some(ExchangeResult::CancelBatch(batch)),
                    ..
                },
            ..
        } => Some(batch),
        _ => None,
    }
}

fn limit_cancel_batch_reply(reply: &mut Reply) {
    let Some(batch) = cancel_batch_mut(reply) else {
        return;
    };
    let mut candidates = std::mem::take(&mut batch.items);
    batch.omitted += candidates.len();

    // Use the actual JSON envelope and rows, including escaping and the array separators.
    // Counting the initial, largest omitted value leaves room for the final count.
    let Ok(envelope) = serde_json::to_vec(reply) else {
        return;
    };
    let mut payload_bytes = envelope.len();
    let batch = cancel_batch_mut(reply).expect("reply still contains the cancel batch");

    candidates.sort_by_key(|item| item.status == CancelBatchStatus::Canceled);
    for mut item in candidates {
        if batch.items.len() == MAX_CANCEL_DETAILS {
            break;
        }
        if let Some(message) = &mut item.message
            && message.len() > MAX_CANCEL_MESSAGE_BYTES
        {
            let end = message.floor_char_boundary(MAX_CANCEL_MESSAGE_BYTES - '…'.len_utf8());
            message.truncate(end);
            message.push('…');
        }
        let Ok(row) = serde_json::to_vec(&item) else {
            continue;
        };
        let next_size = payload_bytes + row.len() + usize::from(!batch.items.is_empty());
        if next_size <= MAX_FRAME_BYTES {
            payload_bytes = next_size;
            batch.items.push(item);
            batch.omitted -= 1;
        }
    }
}

async fn dispatch_request(
    request: Request,
    environment: Environment,
    backend: &LocalBackend,
    supervisor: &VeloStrategySupervisor,
) -> Result<(bool, CommandResult), CommandError> {
    let mut result = crate::command::compile_result(&request.expression)?;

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

    // 3. Strategy lifecycle, hot params, custom commands, and handover controls
    if let Action::Strategy { command } = &result.command.action {
        if result.command.edge || result.command.condition.is_some() {
            return Err(CommandError::new(
                "unsupported_strategy_control",
                "Strategy controls require a local command without conditions",
            ));
        }
        match command {
            StrategyCommand::Commands { target } => {
                let cmds = supervisor.list_commands(target.as_deref()).await?;
                result.exchange = Some(ExchangeResult::StrategyCommands(cmds));
            }
            StrategyCommand::InvokeCommand {
                target,
                command: cmd_name,
                args,
                expected_version,
            } => {
                let exec = supervisor
                    .invoke_command(target, cmd_name, args, expected_version.as_deref())
                    .await?;
                result.exchange = Some(ExchangeResult::StrategyCommandResult(exec));
            }
            _ => {
                let runs = supervisor
                    .handle(
                        command,
                        result.command.instrument.as_deref(),
                        request.instrument.as_deref(),
                        request.workdir.as_deref(),
                    )
                    .await?;
                result.exchange = Some(ExchangeResult::StrategyRuns(runs));
            }
        }
        return Ok((environment == Environment::Paper, result));
    }

    if let Action::Handover { from, to } = &result.command.action {
        if result.command.edge || result.command.condition.is_some() {
            return Err(CommandError::new(
                "unsupported_strategy_control",
                "Strategy handover requires a local command without conditions",
            ));
        }
        let report = supervisor
            .handover(
                from,
                to,
                result.command.instrument.as_deref(),
                request.workdir.as_deref(),
            )
            .await?;
        result.exchange = Some(ExchangeResult::StrategyHandover(report));
        return Ok((environment == Environment::Paper, result));
    }

    if let Action::CustomStrategyCommand { command, args } = &result.command.action {
        if result.command.edge || result.command.condition.is_some() {
            return Err(CommandError::new(
                "unsupported_strategy_control",
                "Strategy custom commands require a local command without conditions",
            ));
        }
        let exec = supervisor.invoke_shorthand_command(command, args).await?;
        result.exchange = Some(ExchangeResult::StrategyCommandResult(exec));
        return Ok((environment == Environment::Paper, result));
    }

    let explicit_or_session: Option<String> = result
        .command
        .instrument
        .clone()
        .or_else(|| request.instrument.clone());
    let explicit_or_session = explicit_or_session.as_deref();

    match backend {
        LocalBackend::Historical(jobs) => {
            let res = jobs
                .execute_command(&result.command, explicit_or_session)
                .await?;
            let simulated = result.command.action.creates_order()
                || matches!(
                    result.command.action,
                    Action::Cancel { .. } | Action::CancelAll
                );
            Ok((simulated, res))
        }
        LocalBackend::Live {
            ctx,
            execute_enabled,
        } => {
            if environment != Environment::Paper && !*execute_enabled {
                // Read-only live market data mode (no `--execute`)
                let simulated = environment != Environment::Mainnet;
                let res =
                    dispatch_readonly_live(ctx, result, environment, explicit_or_session).await?;
                return Ok((simulated, res));
            }
            if requires_explicit_instrument(&result.command) && explicit_or_session.is_none() {
                return Err(instrument_required());
            }
            let res = ctx
                .execute_manual_command(&result.command, explicit_or_session)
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
) -> Result<CommandResult, CommandError> {
    match &result.command.action {
        Action::Use { .. } => {
            return ctx
                .execute_manual_command(&result.command, instrument_query)
                .await;
        }
        Action::Query { target, .. }
            if matches!(target.as_str(), "instrument" | "instruments" | "quote") =>
        {
            if target != "instruments" && instrument_query.is_none() {
                return Err(instrument_required());
            }
            return ctx
                .execute_manual_command(&result.command, instrument_query)
                .await;
        }
        _ => {}
    }

    let inst = match instrument_query {
        Some(q) => ctx.resolve_instrument(q)?,
        None if requires_explicit_instrument(&result.command) => {
            return Err(instrument_required());
        }
        None => InstrumentAny::CryptoPerpetual(crate::command::instrument()?),
    };
    let quote = ctx.query_quote(&inst).await.ok();
    crate::command::evaluate_compiled(result, environment, &inst, quote)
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
                _ => {}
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
        Action::Market { .. }
        | Action::Limit { .. }
        | Action::Stop { .. }
        | Action::Take { .. }
        | Action::Chase { .. }
        | Action::Scale { .. }
        | Action::Swarm { .. }
        | Action::Twap { .. }
        | Action::NativeTwap { .. }
        | Action::TrailingStop { .. }
        | Action::Protect { .. }
        | Action::Close { .. }
        | Action::Leverage { .. }
        | Action::Margin { .. }
        | Action::IsolatedMargin { .. } => true,
        Action::Query { target, .. } => matches!(target.as_str(), "quote" | "instrument"),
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
mod cancel_batch_tests {
    use super::*;
    use velo_command::{
        ipc::{read_frame_sync, write_frame_sync},
        protocol::CancelBatchItem,
    };

    #[test]
    fn cancel_batch_prioritizes_failures_and_fits_the_serialized_frame() {
        let canceled = 1200;
        let rejected = 100;
        let reason = format!(
            "venue rejected: {}{}",
            "\0".repeat(375),
            "é🦀\\\"".repeat(1000)
        );
        let items = (0..canceled + rejected)
            .map(|index| {
                let failed = index >= canceled;
                CancelBatchItem {
                    order_id: format!("VELO-TEST-{index}"),
                    status: if failed {
                        CancelBatchStatus::Rejected
                    } else {
                        CancelBatchStatus::Canceled
                    },
                    message: failed.then(|| reason.clone()),
                }
            })
            .collect();
        let mut reply = Reply::CommandResult {
            simulated: true,
            result: CommandResult {
                command: velo_command::dsl::compile("cancel all for BTC").unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(ExchangeResult::CancelBatch(CancelBatchResult {
                    canceled,
                    rejected,
                    unknown: 0,
                    not_sent: 0,
                    omitted: 0,
                    items,
                })),
            },
        };

        limit_cancel_batch_reply(&mut reply);
        let mut frame = Vec::new();
        write_frame_sync(&mut frame, &reply).unwrap();
        let mut decoded: Reply = read_frame_sync(&mut frame.as_slice()).unwrap().unwrap();
        let batch = cancel_batch_mut(&mut decoded).unwrap();
        assert_eq!((batch.canceled, batch.rejected), (canceled, rejected));
        let detail_count = batch.items.len();
        let failures = batch
            .items
            .iter()
            .take_while(|item| item.status == CancelBatchStatus::Rejected)
            .count();
        assert!((1..MAX_CANCEL_DETAILS).contains(&failures));
        assert_eq!(batch.omitted + detail_count, canceled + rejected);
        assert!(
            batch.items[failures..]
                .iter()
                .all(|item| item.status == CancelBatchStatus::Canceled)
        );
        for item in &batch.items[..failures] {
            let clipped = item.message.as_deref().unwrap();
            assert!(clipped.starts_with("venue rejected: ") && clipped.ends_with('…'));
            assert!(clipped.len() <= MAX_CANCEL_MESSAGE_BYTES);
        }
    }
}
