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
    dsl::{Action, CompiledCommand},
    ipc::{FrameError, LocalConnection, LocalListener, read_frame, write_frame},
    protocol::{
        CommandError, CommandResult, Environment, ExchangeResult, InstrumentPage, Reply, Request,
    },
};

use velod::live_host::{LiveNodeContext, instrument_to_info};

use crate::{
    backtest_manager::BacktestJobManager,
    reporting::{Report, Reports},
    strategy_supervisor::{SupervisorBackend, VeloStrategySupervisor},
};

const MAX_CONNECTIONS: usize = 32;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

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
    /// Historical `--environment backtest` or `--environment replay` backed by `BacktestEngine`.
    Historical(Arc<BacktestJobManager>),
    /// Offline `--environment paper --offline` dry-run & deterministic fixture mode.
    OfflinePaperFixture,
    /// Offline `--environment testnet|mainnet --offline` mode (no live network clients).
    OfflineUnavailable,
}

/// Runs the local IPC accept loop on the current `LocalSet` until `shutdown` resolves,
/// then gracefully stops all TS strategies and drains in-flight IPC connections.
pub async fn run(
    mut listener: LocalListener,
    environment: Environment,
    shutdown: impl Future<Output = io::Result<()>>,
    backend: LocalBackend,
    reports: Reports,
) -> io::Result<()> {
    let available = Arc::new(Semaphore::new(MAX_CONNECTIONS));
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
    let (accepting, stop_accepting) = watch::channel(());
    tokio::pin!(shutdown);

    let result = loop {
        tokio::select! {
            result = &mut shutdown => break result,
            connection = listener.accept() => {
                let stream = match connection {
                    Ok(stream) => stream,
                    Err(error) => break Err(error),
                };
                if let Ok(permit) = available.clone().try_acquire_owned() {
                    let backend = backend.clone();
                    let reports = reports.clone();
                    let supervisor = Rc::clone(&supervisor);
                    let stop_accepting = stop_accepting.clone();
                    tokio::task::spawn_local(async move {
                        let _permit = permit;
                        serve(
                            stream,
                            environment,
                            &backend,
                            &reports,
                            &supervisor,
                            stop_accepting,
                        )
                        .await;
                    });
                }
            }
        }
    };

    drop(listener);
    drop(accepting);
    if let LocalBackend::Historical(jobs) = &backend {
        jobs.shutdown_nonblocking();
    }
    supervisor.shutdown().await;
    let _drained = available
        .acquire_many(MAX_CONNECTIONS as u32)
        .await
        .map_err(io::Error::other)?;
    result
}

async fn serve(
    mut stream: LocalConnection,
    environment: Environment,
    backend: &LocalBackend,
    reports: &Reports,
    supervisor: &VeloStrategySupervisor,
    mut stop_accepting: watch::Receiver<()>,
) {
    let request = tokio::select! {
        biased;
        _ = stop_accepting.changed() => return,
        request = timeout(FRAME_TIMEOUT, read_frame(&mut stream)) => request,
    };

    let reply = match request {
        Ok(Ok(Some(request))) => {
            match dispatch_request(request, environment, backend, supervisor).await {
                Ok((simulated, result)) => Reply::CommandResult { simulated, result },
                Err(error) => Reply::CommandError { error },
            }
        }
        Ok(Err(error)) => Reply::CommandError {
            error: frame_error(error),
        },
        Ok(Ok(None)) | Err(_) => return,
    };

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

async fn dispatch_request(
    request: Request,
    environment: Environment,
    backend: &LocalBackend,
    supervisor: &VeloStrategySupervisor,
) -> Result<(bool, CommandResult), CommandError> {
    let mut result = crate::command::compile_result(&request.expression)?;

    // 1. Backtest control commands
    if let Action::Backtest { command } = &result.command.action {
        let LocalBackend::Historical(jobs) = backend else {
            return Err(CommandError::new(
                "backtest_environment_required",
                "Connect to velod --environment backtest to use backtest commands",
            ));
        };
        if environment != Environment::Backtest {
            return Err(CommandError::new(
                "backtest_environment_required",
                "Connect to velod --environment backtest to use backtest commands",
            ));
        }
        let status = jobs.handle_backtest(command).await?;
        result.exchange = Some(ExchangeResult::BacktestStatus(status));
        return Ok((false, result));
    }

    // 2. Replay control commands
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

    // 3. Strategy lifecycle commands (`strat start/status/pause/resume/stop/set`)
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
                let res = dispatch_readonly_live(ctx, result, environment, explicit_or_session).await?;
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
                format!("Unknown instrument {q:?}; run `query instruments` to see available markets"),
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
