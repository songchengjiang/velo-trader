//! Local IPC command dispatcher running on the single-threaded `tokio::task::LocalSet`
//! alongside Nautilus `LiveNode` (or `BacktestJobManager` for historical modes).
//!
//! Zero direct Hyperliquid coupling: interacts solely through [`LiveNodeContext`],
//! [`BacktestJobManager`], and [`VeloStrategySupervisor`].

use std::{
    cell::RefCell,
    future::Future,
    io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use nautilus_model::instruments::{Instrument, InstrumentAny};
use rust_decimal::Decimal;
use tokio::{
    io::AsyncReadExt,
    sync::{Semaphore, mpsc, watch},
    time::timeout,
};
#[cfg(test)]
use velo_command::data_dir::open_private_read_write;
use velo_command::{
    dsl::{Action, CompiledCommand, StrategyCommand},
    ipc::{FrameError, LocalConnection, LocalListener, MAX_FRAME_BYTES, read_frame, write_frame},
    protocol::{
        AccountConnectionStatus, CLOSE_RESPONSE_TRUNCATED_CODE, CancelBatchResult,
        CancelBatchStatus, CloseBatchItem, CloseBatchOutcome, CloseBatchResult, CloseBatchSummary,
        CommandError, CommandResult, ControlRequest, DaemonInfo, Environment, ExchangeResult,
        InstrumentPage, IpcRequest, Reply, Request, is_unsubmitted_close_error,
    },
};
use velo_venues::{BookFeedMode, VenueCredentials};

use velod::{
    intent_db::VeloIntentDatabase,
    live_host::{HostedLiveNode, LiveNodeContext, LiveNodeHost, instrument_to_info},
    smart_order_manager::SmartOrderManager,
};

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
const MAX_CLOSE_MESSAGE_BYTES: usize = 400;
/// Total daemon budget for `close all` execution + durable receipt confirmation so the IPC reply
/// stays strictly below the 40-second CLI `EXCHANGE_CLOSE_TIMEOUT` (leaving margin for `write_frame`).
const CLOSE_BATCH_TOTAL_RESPONSE_BUDGET: Duration = Duration::from_secs(37);

#[cfg(test)]
mod tests;

/// Live `LiveNodeContext` slot shared between IPC dispatch and `VeloStrategySupervisor`
/// so hot-swap transitions drop every clone of the old `LiveNodeContext` before rebuilding.
#[derive(Clone)]
pub struct LiveBackendSlot {
    pub ctx: LiveNodeContext,
    pub execute_enabled: bool,
    pub ws_action_inflight: Option<usize>,
}

#[derive(Clone)]
pub enum LiveSlotState {
    Ready(Box<LiveBackendSlot>),
    Transitioning,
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

/// Startup execution presets applied when `connect` activates live trading (overridable inline).
#[derive(Clone, Debug)]
pub struct LiveConnectionPresets {
    pub ws_action_inflight: usize,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
    pub clear_risk_limits: bool,
    pub max_order_submit_rate: String,
    pub max_order_modify_rate: String,
    pub book_feed: BookFeedMode,
}

#[derive(Clone, Debug)]
pub struct LiveHostBuildRequest {
    pub environment: Environment,
    pub connect_execution: bool,
    pub credentials: Option<VenueCredentials>,
    pub preopened_intent_db: Option<VeloIntentDatabase>,
    pub ws_action_inflight: usize,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
    pub clear_risk_limits: bool,
    pub defer_risk_limit_commit: bool,
    pub max_order_submit_rate: String,
    pub max_order_modify_rate: String,
    pub book_feed: BookFeedMode,
    /// Optional absolute deadline matching `LiveHotSwapController::connect`'s `startup_timeout()`
    /// so `spawn_ready_watcher` bounds its inline initial reconciliation grace strictly inside the
    /// remaining connect budget.
    pub startup_deadline: Option<tokio::time::Instant>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ConnectOverrides {
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
    pub clear_risk_limits: bool,
    pub ws_action_inflight: Option<u16>,
}

/// Injectable builder & pre-validator for single-process in-place `LiveNodeHost` hot-swap.
pub trait LiveHostFactory {
    fn load_credentials(&self, environment: Environment) -> Result<VenueCredentials, CommandError>;
    fn open_intent_db(
        &self,
        environment: Environment,
    ) -> Result<Option<VeloIntentDatabase>, CommandError>;
    fn build_host(&self, request: LiveHostBuildRequest) -> Result<LiveNodeHost, CommandError>;
    fn startup_timeout(&self) -> Duration {
        Duration::from_secs(20)
    }
}

enum StartHostFailure {
    Shutdown,
    Failed(CommandError),
}

/// Coordinates single-flight, atomic, fail-closed `connect` / `disconnect` `LiveNodeHost` swaps
/// on the single-threaded `LocalSet` without rebinding `LocalListener` or dropping client sessions.
pub struct LiveHotSwapController {
    environment: Environment,
    presets: LiveConnectionPresets,
    factory: Box<dyn LiveHostFactory>,
    state: SharedLiveState,
    active_host: RefCell<Option<HostedLiveNode>>,
    unexpected_exit_tx: Option<mpsc::UnboundedSender<anyhow::Result<()>>>,
    transition_lock: tokio::sync::Mutex<()>,
    risk_presets_consumed: Arc<AtomicBool>,
    draining_db_liveness: RefCell<Option<Weak<()>>>,
}

impl LiveHotSwapController {
    pub fn new(
        environment: Environment,
        presets: LiveConnectionPresets,
        factory: Box<dyn LiveHostFactory>,
        state: SharedLiveState,
        initial_host: HostedLiveNode,
        unexpected_exit_tx: Option<mpsc::UnboundedSender<anyhow::Result<()>>>,
    ) -> Self {
        Self {
            environment,
            presets,
            factory,
            state,
            active_host: RefCell::new(Some(initial_host)),
            unexpected_exit_tx,
            transition_lock: tokio::sync::Mutex::new(()),
            risk_presets_consumed: Arc::new(AtomicBool::new(false)),
            draining_db_liveness: RefCell::new(None),
        }
    }

    pub fn is_transitioning(&self) -> bool {
        self.transition_lock.try_lock().is_err()
    }

    /// Stops and disposes the currently active `HostedLiveNode` during daemon shutdown.
    pub async fn shutdown_active_host(&self) -> anyhow::Result<()> {
        *self.state.borrow_mut() = LiveSlotState::Transitioning;
        let host = self.active_host.borrow_mut().take();
        if let Some(host) = host {
            host.stop_and_dispose().await
        } else {
            Ok(())
        }
    }

    fn readonly_build_request(&self) -> LiveHostBuildRequest {
        LiveHostBuildRequest {
            environment: self.environment,
            connect_execution: false,
            credentials: None,
            preopened_intent_db: None,
            ws_action_inflight: self.presets.ws_action_inflight,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            defer_risk_limit_commit: false,
            max_order_submit_rate: self.presets.max_order_submit_rate.clone(),
            max_order_modify_rate: self.presets.max_order_modify_rate.clone(),
            book_feed: self.presets.book_feed,
            startup_deadline: None,
        }
    }

    fn execution_init_error_code(&self) -> &'static str {
        match self.environment {
            Environment::Testnet => "testnet_execution_init_failed",
            Environment::Mainnet => "mainnet_execution_init_failed",
            _ => "execution_init_failed",
        }
    }

    async fn start_replacement_host(
        &self,
        req: LiveHostBuildRequest,
        err_code: &'static str,
        supervisor: &Rc<VeloStrategySupervisor>,
        smart_orders: &Rc<SmartOrderManager>,
        stop_accepting: &mut watch::Receiver<()>,
    ) -> Result<(LiveNodeContext, HostedLiveNode), StartHostFailure> {
        let is_live_exec = req.connect_execution;
        let startup_deadline = req.startup_deadline;
        let host = self
            .factory
            .build_host(req)
            .map_err(StartHostFailure::Failed)?;
        let (ctx, mut hosted) = host.spawn_hosted(self.unexpected_exit_tx.clone());
        register_supervisor_emergency_participant(&ctx, supervisor);
        smart_orders.attach_context(&ctx);
        let wait_budget = startup_deadline
            .map(|dl| dl.saturating_duration_since(tokio::time::Instant::now()))
            .unwrap_or_else(|| self.factory.startup_timeout());
        let wait_res = tokio::select! {
            biased;
            () = wait_stop_accepting(stop_accepting) => {
                smart_orders.detach_context();
                drop(ctx);
                let _ = hosted.stop_and_dispose().await;
                return Err(StartHostFailure::Shutdown);
            }
            res = hosted.wait_until_ready(&ctx, wait_budget) => res,
        };
        match wait_res {
            Ok(()) => {
                if is_live_exec {
                    let consumed_flag = Arc::clone(&self.risk_presets_consumed);
                    if ctx.is_startup_intent_cleanup_in_flight()
                        || ctx.risk_gate.startup_intent_cleanup_blocked()
                    {
                        ctx.defer_staged_risk_limit_commit_until_cleanup(Some(consumed_flag));
                    } else {
                        let risk_gate = ctx.risk_gate.clone();
                        let commit_res = tokio::task::spawn_blocking(move || {
                            risk_gate.commit_staged_risk_limits()?;
                            consumed_flag.store(true, Ordering::Release);
                            Ok::<(), anyhow::Error>(())
                        })
                        .await;
                        let commit_err = match commit_res {
                            Ok(Ok(())) => None,
                            Ok(Err(err)) => Some(err.to_string()),
                            Err(join_err) => {
                                Some(format!("risk-limit commit task failed: {join_err}"))
                            }
                        };
                        if let Some(err) = commit_err {
                            smart_orders.detach_context();
                            drop(ctx);
                            let _ = hosted.stop_and_dispose().await;
                            return Err(StartHostFailure::Failed(CommandError::new(
                                err_code,
                                format!("failed to commit risk limits to intent database: {err}"),
                            )));
                        }
                    }
                    if let Err(err) = smart_orders.recover_from_db().await {
                        smart_orders.detach_context();
                        drop(ctx);
                        let _ = hosted.stop_and_dispose().await;
                        return Err(StartHostFailure::Failed(CommandError::new(
                            err_code,
                            format!("failed to recover persisted smart orders: {}", err.message),
                        )));
                    }
                }
                Ok((ctx, hosted))
            }
            Err(err) => {
                smart_orders.detach_context();
                drop(ctx);
                let _ = hosted.stop_and_dispose().await;
                Err(StartHostFailure::Failed(CommandError::new(
                    err_code,
                    err.to_string(),
                )))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn connect(
        &self,
        overrides: ConnectOverrides,
        require_live: bool,
        supervisor: &Rc<VeloStrategySupervisor>,
        smart_orders: &Rc<SmartOrderManager>,
        command_permits: &Semaphore,
        daemon_info: &RefCell<DaemonInfo>,
        reports: &Reports,
        stop_accepting: &mut watch::Receiver<()>,
    ) -> Result<AccountConnectionStatus, CommandError> {
        // 1. Single-flight transition guard BEFORE draining command permits (deadlock prevention).
        let Ok(_transition_guard) = self.transition_lock.try_lock() else {
            return Err(transition_in_progress_error());
        };

        // 2. Idempotency check BEFORE touching the running host.
        {
            let guard = self.state.borrow();
            if let LiveSlotState::Ready(slot) = &*guard
                && slot.execute_enabled
            {
                let active_settings = slot.ctx.risk_gate.settings();
                let active_ws = slot
                    .ws_action_inflight
                    .unwrap_or(self.presets.ws_action_inflight);
                let conflict = (overrides.clear_risk_limits
                    && (active_settings.max_order_notional.is_some()
                        || active_settings.max_market_exposure.is_some()
                        || active_settings.max_account_exposure.is_some()))
                    || overrides
                        .max_order_notional
                        .is_some_and(|v| active_settings.max_order_notional != Some(v))
                    || overrides
                        .max_market_exposure
                        .is_some_and(|v| active_settings.max_market_exposure != Some(v))
                    || overrides
                        .max_account_exposure
                        .is_some_and(|v| active_settings.max_account_exposure != Some(v))
                    || overrides
                        .max_adverse_price_bps
                        .is_some_and(|v| active_settings.effective_max_adverse_price_bps() != v)
                    || overrides
                        .max_spread_bps
                        .is_some_and(|v| active_settings.effective_max_spread_bps() != v)
                    || overrides
                        .ws_action_inflight
                        .is_some_and(|v| active_ws != usize::from(v));
                if conflict {
                    return Err(CommandError::new(
                        "already_connected",
                        "Live execution is already connected with different risk or ws-inflight settings; run `disconnect` first before reconnecting with new overrides.",
                    ));
                }
                return Ok(AccountConnectionStatus {
                    environment: self.environment,
                    connected: true,
                    already_in_state: true,
                    account_id: Some(slot.ctx.account_id.to_string()),
                    max_order_notional: active_settings.max_order_notional,
                    max_market_exposure: active_settings.max_market_exposure,
                    max_account_exposure: active_settings.max_account_exposure,
                    max_adverse_price_bps: Some(active_settings.effective_max_adverse_price_bps()),
                    max_spread_bps: Some(active_settings.effective_max_spread_bps()),
                    ws_action_inflight: Some(active_ws),
                    db: slot.ctx.db_health(),
                });
            }
        }

        // A client reusing a LIVE host must not initiate a new connection if a concurrent
        // disconnect completed between its readiness probe and this locked confirmation.
        if require_live {
            return Err(CommandError::new(
                "mode_changed_to_readonly",
                format!(
                    "The daemon is no longer LIVE. Run `velo start --environment {} --connect` again to enable live execution.",
                    self.environment
                ),
            ));
        }

        // 3. Fail-closed active strategy check BEFORE stopping read-only host.
        if supervisor.has_active_runs().await {
            return Err(CommandError::new(
                "active_strategies_present",
                format!(
                    "Active strategies are running; stop them with `strat stop *` before running `velo start --environment {} --connect`.",
                    self.environment
                ),
            ));
        }

        // 4. If a prior disconnected host still has a detached blocking DB task winding down
        //    its final `IntentDbInner::drop` (releasing `DbFileLock`), wait briefly for it to
        //    finish before opening the database. If an external lock is still held, we fall
        //    through and `open_intent_db` fails closed with `db_locked`.
        let draining_token = self.draining_db_liveness.borrow().clone();
        if let Some(weak) = draining_token {
            let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while weak.strong_count() > 0 && tokio::time::Instant::now() < drain_deadline {
                tokio::select! {
                    biased;
                    () = wait_stop_accepting(stop_accepting) => {
                        return Err(CommandError::new("shutting_down", "velod is shutting down"));
                    }
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
            if weak.strong_count() == 0 {
                *self.draining_db_liveness.borrow_mut() = None;
            }
        }

        // Pre-validate credentials & open/lock/validate intent DB BEFORE stopping read-only host.
        let credentials = self.factory.load_credentials(self.environment)?;
        let preopened_intent_db = self.factory.open_intent_db(self.environment)?;
        if let Some(db) = &preopened_intent_db {
            let code = self.execution_init_error_code();
            db.load_risk_settings().map_err(|err| {
                let err_code = err
                    .downcast_ref::<velod::IntentDbError>()
                    .map_or(code, |e| e.code());
                CommandError::new(
                    err_code,
                    format!("failed to read persisted risk settings: {err}"),
                )
            })?;
            db.load_latest_nuke_task().map_err(|err| {
                let err_code = err
                    .downcast_ref::<velod::IntentDbError>()
                    .map_or(code, |e| e.code());
                CommandError::new(
                    err_code,
                    format!("failed to read persisted emergency stop state: {err}"),
                )
            })?;
            db.load_active_smart_order_parents().map_err(|err| {
                let err_code = err
                    .downcast_ref::<velod::IntentDbError>()
                    .map_or(code, |e| e.code());
                CommandError::new(
                    err_code,
                    format!("failed to read persisted smart orders: {err}"),
                )
            })?;
        }

        // Resolve effective overrides: inline connect > one-shot startup preset > persisted DB / default.
        let effective_ws = overrides
            .ws_action_inflight
            .map(usize::from)
            .unwrap_or(self.presets.ws_action_inflight);
        let presets_pending = !self.risk_presets_consumed.load(Ordering::Acquire);
        let (effective_clear, effective_notional, effective_exposure, effective_account_exposure) =
            if overrides.clear_risk_limits {
                (true, None, None, None)
            } else if overrides.max_order_notional.is_some()
                || overrides.max_market_exposure.is_some()
                || overrides.max_account_exposure.is_some()
            {
                if presets_pending {
                    (
                        false,
                        overrides
                            .max_order_notional
                            .or(self.presets.max_order_notional),
                        overrides
                            .max_market_exposure
                            .or(self.presets.max_market_exposure),
                        overrides
                            .max_account_exposure
                            .or(self.presets.max_account_exposure),
                    )
                } else {
                    (
                        false,
                        overrides.max_order_notional,
                        overrides.max_market_exposure,
                        overrides.max_account_exposure,
                    )
                }
            } else if presets_pending {
                if self.presets.clear_risk_limits {
                    (true, None, None, None)
                } else {
                    (
                        false,
                        self.presets.max_order_notional,
                        self.presets.max_market_exposure,
                        self.presets.max_account_exposure,
                    )
                }
            } else {
                (false, None, None, None)
            };
        let effective_adverse_bps = overrides.max_adverse_price_bps.or(if presets_pending {
            self.presets.max_adverse_price_bps
        } else {
            None
        });
        let effective_spread_bps = overrides.max_spread_bps.or(if presets_pending {
            self.presets.max_spread_bps
        } else {
            None
        });

        // 5. Drain all other in-flight DSL commands (control requests stay unblocked).
        let _drain_permits = tokio::select! {
            biased;
            () = wait_stop_accepting(stop_accepting) => {
                return Err(CommandError::new("shutting_down", "velod is shutting down"));
            }
            permits = command_permits.acquire_many((MAX_CONNECTIONS - 1) as u32) => {
                permits.map_err(|_| CommandError::new("internal", "command semaphore closed"))?
            }
        };

        // 6. Re-verify no active strategies started while draining.
        if supervisor.has_active_runs().await {
            return Err(CommandError::new(
                "active_strategies_present",
                format!(
                    "Active strategies are running; stop them with `strat stop *` before running `velo start --environment {} --connect`.",
                    self.environment
                ),
            ));
        }

        // 7. Enter Transitioning, detach smart orders, stop & dispose old LiveNodeHost (releases TLS + MessageBus).
        smart_orders.detach_context();
        *self.state.borrow_mut() = LiveSlotState::Transitioning;
        let old_host = self.active_host.borrow_mut().take();
        if let Some(old_host) = old_host {
            let _ = old_host.stop_and_dispose().await;
        }

        // 8. Build & start execution LiveNodeHost (with fail-closed rollback to read-only on error).
        let startup_deadline = tokio::time::Instant::now() + self.factory.startup_timeout();
        let build_req = LiveHostBuildRequest {
            environment: self.environment,
            connect_execution: true,
            credentials: Some(credentials),
            preopened_intent_db,
            ws_action_inflight: effective_ws,
            max_order_notional: effective_notional,
            max_market_exposure: effective_exposure,
            max_account_exposure: effective_account_exposure,
            max_adverse_price_bps: effective_adverse_bps,
            max_spread_bps: effective_spread_bps,
            clear_risk_limits: effective_clear,
            defer_risk_limit_commit: true,
            max_order_submit_rate: self.presets.max_order_submit_rate.clone(),
            max_order_modify_rate: self.presets.max_order_modify_rate.clone(),
            book_feed: self.presets.book_feed,
            startup_deadline: Some(startup_deadline),
        };
        let init_code = self.execution_init_error_code();
        match self
            .start_replacement_host(
                build_req,
                init_code,
                supervisor,
                smart_orders,
                stop_accepting,
            )
            .await
        {
            Ok((new_ctx, new_hosted)) => {
                let settings = new_ctx.risk_gate.settings();
                let db = new_ctx.db_health();
                let account_id = new_ctx.account_id.to_string();

                new_hosted.arm_unexpected_exit();
                *self.active_host.borrow_mut() = Some(new_hosted);
                *self.state.borrow_mut() = LiveSlotState::Ready(Box::new(LiveBackendSlot {
                    ctx: new_ctx,
                    execute_enabled: true,
                    ws_action_inflight: Some(effective_ws),
                }));
                {
                    let mut info = daemon_info.borrow_mut();
                    info.execute_enabled = true;
                    info.ws_action_inflight = Some(effective_ws);
                    info.max_order_notional = settings.max_order_notional;
                    info.max_market_exposure = settings.max_market_exposure;
                    info.max_account_exposure = settings.max_account_exposure;
                    info.max_adverse_price_bps = Some(settings.effective_max_adverse_price_bps());
                    info.max_spread_bps = Some(settings.effective_max_spread_bps());
                    info.db_health = db.clone();
                }
                let event = match self.environment {
                    Environment::Mainnet => "mainnet_execution_ready",
                    _ => "testnet_execution_ready",
                };
                reports.send(Report::Event(serde_json::json!({ "event": event })));

                Ok(AccountConnectionStatus {
                    environment: self.environment,
                    connected: true,
                    already_in_state: false,
                    account_id: Some(account_id),
                    max_order_notional: settings.max_order_notional,
                    max_market_exposure: settings.max_market_exposure,
                    max_account_exposure: settings.max_account_exposure,
                    max_adverse_price_bps: Some(settings.effective_max_adverse_price_bps()),
                    max_spread_bps: Some(settings.effective_max_spread_bps()),
                    ws_action_inflight: Some(effective_ws),
                    db,
                })
            }
            Err(StartHostFailure::Shutdown) => {
                let mut info = daemon_info.borrow_mut();
                info.execute_enabled = false;
                info.db_health = None;
                Err(CommandError::new("shutting_down", "velod is shutting down"))
            }
            Err(StartHostFailure::Failed(connect_err)) => {
                // Fail-closed rollback: immediately restore read-only LiveNodeHost.
                let ro_req = self.readonly_build_request();
                match self
                    .start_replacement_host(
                        ro_req,
                        "readonly_rollback_failed",
                        supervisor,
                        smart_orders,
                        stop_accepting,
                    )
                    .await
                {
                    Ok((ro_ctx, ro_hosted)) => {
                        ro_hosted.arm_unexpected_exit();
                        *self.active_host.borrow_mut() = Some(ro_hosted);
                        *self.state.borrow_mut() =
                            LiveSlotState::Ready(Box::new(LiveBackendSlot {
                                ctx: ro_ctx,
                                execute_enabled: false,
                                ws_action_inflight: Some(self.presets.ws_action_inflight),
                            }));
                        let presets_pending = !self.risk_presets_consumed.load(Ordering::Acquire);
                        {
                            let mut info = daemon_info.borrow_mut();
                            info.execute_enabled = false;
                            info.ws_action_inflight = Some(self.presets.ws_action_inflight);
                            info.max_order_notional = if presets_pending {
                                self.presets.max_order_notional
                            } else {
                                None
                            };
                            info.max_market_exposure = if presets_pending {
                                self.presets.max_market_exposure
                            } else {
                                None
                            };
                            info.max_account_exposure = if presets_pending {
                                self.presets.max_account_exposure
                            } else {
                                None
                            };
                            info.max_adverse_price_bps = if presets_pending {
                                self.presets.max_adverse_price_bps
                            } else {
                                None
                            };
                            info.max_spread_bps = if presets_pending {
                                self.presets.max_spread_bps
                            } else {
                                None
                            };
                            info.db_health = None;
                        }
                        Err(connect_err)
                    }
                    Err(StartHostFailure::Shutdown) => {
                        let mut info = daemon_info.borrow_mut();
                        info.execute_enabled = false;
                        info.db_health = None;
                        Err(CommandError::new("shutting_down", "velod is shutting down"))
                    }
                    Err(StartHostFailure::Failed(rollback_err)) => {
                        let reason = format!(
                            "{}; read-only rollback also failed: {}",
                            connect_err.message, rollback_err.message
                        );
                        *self.state.borrow_mut() = LiveSlotState::Unavailable(reason.clone());
                        let mut info = daemon_info.borrow_mut();
                        info.execute_enabled = false;
                        info.db_health = None;
                        Err(CommandError::new(&connect_err.code, reason))
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn disconnect(
        &self,
        supervisor: &Rc<VeloStrategySupervisor>,
        smart_orders: &Rc<SmartOrderManager>,
        command_permits: &Semaphore,
        daemon_info: &RefCell<DaemonInfo>,
        reports: &Reports,
        stop_accepting: &mut watch::Receiver<()>,
    ) -> Result<AccountConnectionStatus, CommandError> {
        // 1. Single-flight transition guard BEFORE draining command permits.
        let Ok(_transition_guard) = self.transition_lock.try_lock() else {
            return Err(transition_in_progress_error());
        };

        // 2. Idempotency & emergency nuke in-progress check BEFORE touching the running host.
        {
            let guard = self.state.borrow();
            if let LiveSlotState::Ready(slot) = &*guard {
                if !slot.execute_enabled {
                    return Ok(AccountConnectionStatus {
                        environment: self.environment,
                        connected: false,
                        already_in_state: true,
                        account_id: None,
                        max_order_notional: None,
                        max_market_exposure: None,
                        max_account_exposure: None,
                        max_adverse_price_bps: None,
                        max_spread_bps: None,
                        ws_action_inflight: None,
                        db: None,
                    });
                }
                if slot.ctx.is_nuke_in_progress() {
                    return Err(CommandError::new(
                        "nuke_in_progress",
                        "Emergency `nuke` is in progress; wait for completion before running `disconnect`.",
                    ));
                }
            }
        }

        // 3. Fail-closed active strategy and active smart-order checks BEFORE stopping live host.
        if supervisor.has_active_runs().await {
            return Err(CommandError::new(
                "active_strategies_present",
                "Active strategies are running; stop them with `strat stop *` before running `disconnect`.",
            ));
        }
        if smart_orders.has_active_parents() {
            return Err(CommandError::new(
                "active_algos_present",
                "Active smart orders are running; cancel them with `cancel algo <parent-id>` before running `disconnect`.",
            ));
        }

        // 4. Drain all other in-flight DSL commands.
        let _drain_permits = tokio::select! {
            biased;
            () = wait_stop_accepting(stop_accepting) => {
                return Err(CommandError::new("shutting_down", "velod is shutting down"));
            }
            permits = command_permits.acquire_many((MAX_CONNECTIONS - 1) as u32) => {
                permits.map_err(|_| CommandError::new("internal", "command semaphore closed"))?
            }
        };

        // 5. Re-verify no emergency nuke, active strategies, or active smart orders started while draining.
        {
            let guard = self.state.borrow();
            if let LiveSlotState::Ready(slot) = &*guard
                && slot.ctx.is_nuke_in_progress()
            {
                return Err(CommandError::new(
                    "nuke_in_progress",
                    "Emergency `nuke` is in progress; wait for completion before running `disconnect`.",
                ));
            }
        }
        if supervisor.has_active_runs().await {
            return Err(CommandError::new(
                "active_strategies_present",
                "Active strategies are running; stop them with `strat stop *` before running `disconnect`.",
            ));
        }
        if smart_orders.has_active_parents() {
            return Err(CommandError::new(
                "active_algos_present",
                "Active smart orders are running; cancel them with `cancel algo <parent-id>` before running `disconnect`.",
            ));
        }

        // 6. Enter Transitioning, detach smart orders, stop & dispose live LiveNodeHost (flushes WAL + unlocks DbFileLock).
        let old_db_token = {
            let guard = self.state.borrow();
            if let LiveSlotState::Ready(slot) = &*guard {
                slot.ctx
                    .intent_db
                    .as_ref()
                    .map(VeloIntentDatabase::liveness_token)
            } else {
                None
            }
        };
        if old_db_token.is_some() {
            *self.draining_db_liveness.borrow_mut() = old_db_token;
        }
        smart_orders.detach_context();
        *self.state.borrow_mut() = LiveSlotState::Transitioning;
        let old_host = self.active_host.borrow_mut().take();
        if let Some(old_host) = old_host {
            let _ = old_host.stop_and_dispose().await;
        }

        // 7. Build & start read-only LiveNodeHost.
        let ro_req = self.readonly_build_request();
        match self
            .start_replacement_host(
                ro_req,
                "disconnect_failed",
                supervisor,
                smart_orders,
                stop_accepting,
            )
            .await
        {
            Ok((ro_ctx, ro_hosted)) => {
                ro_hosted.arm_unexpected_exit();
                *self.active_host.borrow_mut() = Some(ro_hosted);
                *self.state.borrow_mut() = LiveSlotState::Ready(Box::new(LiveBackendSlot {
                    ctx: ro_ctx,
                    execute_enabled: false,
                    ws_action_inflight: Some(self.presets.ws_action_inflight),
                }));
                let presets_pending = !self.risk_presets_consumed.load(Ordering::Acquire);
                {
                    let mut info = daemon_info.borrow_mut();
                    info.execute_enabled = false;
                    info.ws_action_inflight = Some(self.presets.ws_action_inflight);
                    info.max_order_notional = if presets_pending {
                        self.presets.max_order_notional
                    } else {
                        None
                    };
                    info.max_market_exposure = if presets_pending {
                        self.presets.max_market_exposure
                    } else {
                        None
                    };
                    info.max_account_exposure = if presets_pending {
                        self.presets.max_account_exposure
                    } else {
                        None
                    };
                    info.max_adverse_price_bps = if presets_pending {
                        self.presets.max_adverse_price_bps
                    } else {
                        None
                    };
                    info.max_spread_bps = if presets_pending {
                        self.presets.max_spread_bps
                    } else {
                        None
                    };
                    info.db_health = None;
                }
                reports.send(Report::Event(
                    serde_json::json!({ "event": "live_disconnected" }),
                ));
                Ok(AccountConnectionStatus {
                    environment: self.environment,
                    connected: false,
                    already_in_state: false,
                    account_id: None,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    ws_action_inflight: None,
                    db: None,
                })
            }
            Err(StartHostFailure::Shutdown) => {
                let mut info = daemon_info.borrow_mut();
                info.execute_enabled = false;
                info.db_health = None;
                Err(CommandError::new("shutting_down", "velod is shutting down"))
            }
            Err(StartHostFailure::Failed(err)) => {
                *self.state.borrow_mut() = LiveSlotState::Unavailable(err.message.clone());
                let mut info = daemon_info.borrow_mut();
                info.execute_enabled = false;
                info.db_health = None;
                Err(err)
            }
        }
    }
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

async fn wait_stop_accepting(stop_accepting: &mut watch::Receiver<()>) {
    let _ = stop_accepting.changed().await;
}

/// Active engine backend attached to the IPC listener.
#[derive(Clone)]
pub enum LocalBackend {
    /// Live (`testnet`/`mainnet`) or online/simulated `paper` hosted on Nautilus `LiveNode`.
    Live {
        state: SharedLiveState,
        hot_swap: Option<Rc<LiveHotSwapController>>,
    },
    /// Historical `--environment replay` backed by `BacktestEngine`.
    Historical(Arc<ReplayJobManager>),
    /// Offline `--environment paper --offline` dry-run & deterministic fixture mode.
    OfflinePaperFixture,
    /// Offline `--environment testnet|mainnet --offline` mode (no live network clients).
    OfflineUnavailable,
}

impl LocalBackend {
    fn is_transitioning(&self) -> bool {
        match self {
            Self::Live { state, hot_swap } => {
                matches!(&*state.borrow(), LiveSlotState::Transitioning)
                    || hot_swap
                        .as_ref()
                        .is_some_and(|ctrl| ctrl.is_transitioning())
            }
            _ => false,
        }
    }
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
/// unexpectedly outside an intentional hot-swap transition.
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
        LocalBackend::Live { state, .. } => SupervisorBackend::Live {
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
    let smart_orders = Rc::new(SmartOrderManager::new());
    if let LocalBackend::Live { state, .. } = &backend
        && let LiveSlotState::Ready(slot) = &*state.borrow()
    {
        register_supervisor_emergency_participant(&slot.ctx, &supervisor);
        smart_orders.attach_context(&slot.ctx);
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
                    let smart_orders = Rc::clone(&smart_orders);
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
                            &smart_orders,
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
    smart_orders.shutdown().await;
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
    smart_orders: &Rc<SmartOrderManager>,
    daemon_info: &RefCell<DaemonInfo>,
    command_permits: &Semaphore,
    ipc_shutdown_tx: watch::Sender<bool>,
    mut stop_accepting: watch::Receiver<()>,
) {
    let request = tokio::select! {
        biased;
        _ = stop_accepting.changed() => return,
        request = timeout(FRAME_TIMEOUT, read_frame::<_, IpcRequest>(&mut stream)) => request,
    };

    let (request, expected_execute_mode) = match request {
        Ok(Ok(Some(IpcRequest::Control(ControlRequest::DaemonInfo)))) => {
            let reply = if backend.is_transitioning() {
                Reply::CommandError {
                    error: transition_in_progress_error(),
                }
            } else {
                Reply::DaemonInfo {
                    info: effective_daemon_info(daemon_info, backend),
                }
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
        Ok(Ok(Some(IpcRequest::GuardedCommand(guarded)))) => {
            (guarded.guarded_command, Some(guarded.expected_execute_mode))
        }
        Ok(Ok(Some(IpcRequest::Command(request)))) => (request, None),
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

    // Never park DSL commands waiting for a command permit while holding one of the reserved
    // connection/control admission slots; reject overflow immediately so DaemonInfo/Shutdown
    // remain guaranteed admission under full 32-command saturation or active hot-swap transitions.
    let Ok(_command_permit) = command_permits.try_acquire() else {
        let error = if backend.is_transitioning() {
            transition_in_progress_error()
        } else {
            CommandError::new(
                "too_many_requests",
                "velod is busy processing the maximum number of concurrent commands; retry shortly",
            )
        };
        let reply = Reply::CommandError { error };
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

    let request_started = tokio::time::Instant::now();
    let mut reply = match dispatch_request(
        request,
        expected_execute_mode,
        environment,
        backend,
        supervisor,
        smart_orders,
        command_permits,
        daemon_info,
        reports,
        &mut stop_accepting,
        Some(client_disconnected_rx),
    )
    .await
    {
        Ok((simulated, result)) => Reply::CommandResult { simulated, result },
        Err(error) => Reply::CommandError { error },
    };

    disconnect_watcher.abort();
    let _ = disconnect_watcher.await;

    let is_close_batch = close_batch_mut(&mut reply).is_some();
    let remaining_response_budget =
        CLOSE_BATCH_TOTAL_RESPONSE_BUDGET.saturating_sub(request_started.elapsed());
    let persist_budget = remaining_response_budget.min(reports.close_batch_persist_timeout());
    let persist_outcome =
        record_untruncated_close_report(&mut reply, environment, reports, persist_budget).await;
    if let CloseBatchPersistOutcome::Failed(ref error) = persist_outcome {
        eprintln!(
            "velod [close_batch_journal_failed]: failed to durably persist un-truncated close batch receipt: {error}"
        );
    }

    if matches!(backend, LocalBackend::Live { .. }) {
        limit_cancel_batch_reply(&mut reply);
    }
    limit_close_batch_reply_with_journal(&mut reply, persist_outcome.as_journal_status());

    let sent = timeout(
        FRAME_TIMEOUT,
        velo_command::ipc::write_reply(&mut write_half, &reply),
    )
    .await;
    if !is_close_batch {
        reports.send(Report::Command(Box::new(reply)));
    }
    if matches!(sent, Ok(Err(FrameError::InvalidLength { .. }))) {
        let reply = Reply::CommandError {
            error: CommandError::new(
                "response_too_large",
                "The result exceeds the CLI response size limit. Check the velod output.",
            ),
        };
        let _ = timeout(FRAME_TIMEOUT, write_frame(&mut write_half, &reply)).await;
    }
}

fn transition_in_progress_error() -> CommandError {
    CommandError::new(
        "transition_in_progress",
        "A connect/disconnect transition is in progress; retry after it completes",
    )
}

fn effective_daemon_info(base: &RefCell<DaemonInfo>, backend: &LocalBackend) -> DaemonInfo {
    let mut info = base.borrow().clone();
    if matches!(info.environment, Environment::Paper | Environment::Replay) {
        info.execute_enabled = false;
        info.ws_action_inflight = None;
    }
    if let LocalBackend::Live { state, .. } = backend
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

fn is_mode_guard_exempt_action(action: &Action) -> bool {
    matches!(
        action,
        Action::Connect { .. }
            | Action::Disconnect
            | Action::Use { .. }
            | Action::Query { .. }
            | Action::Replay { .. }
            | Action::Strategy {
                command: StrategyCommand::Status { .. } | StrategyCommand::Commands { .. }
            }
    )
}

fn mode_changed_to_live_error() -> CommandError {
    CommandError::new(
        "mode_changed_to_live",
        "Daemon mode changed to LIVE in another session; prompt refreshed. Re-enter the command to execute live.",
    )
}

fn mode_changed_to_readonly_error(environment: Environment) -> CommandError {
    CommandError::new(
        "mode_changed_to_readonly",
        format!(
            "Daemon mode changed to read-only in another session; prompt refreshed. Run `velo start --environment {environment} --connect` to re-enable live execution."
        ),
    )
}

fn check_stale_execute_mode(
    expected_execute_mode: Option<bool>,
    environment: Environment,
    backend: &LocalBackend,
    action: &Action,
) -> Result<(), CommandError> {
    let Some(expected_live) = expected_execute_mode else {
        return Ok(());
    };
    if !matches!(environment, Environment::Testnet | Environment::Mainnet)
        || is_mode_guard_exempt_action(action)
    {
        return Ok(());
    }
    match backend {
        LocalBackend::Live { state, .. } => {
            if let LiveSlotState::Ready(slot) = &*state.borrow() {
                if !expected_live && slot.execute_enabled {
                    return Err(mode_changed_to_live_error());
                }
                if expected_live && !slot.execute_enabled {
                    return Err(mode_changed_to_readonly_error(environment));
                }
            }
        }
        LocalBackend::OfflineUnavailable
        | LocalBackend::OfflinePaperFixture
        | LocalBackend::Historical(_) => {
            if expected_live {
                return Err(mode_changed_to_readonly_error(environment));
            }
        }
    }
    Ok(())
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

fn close_batch_mut(reply: &mut Reply) -> Option<&mut CloseBatchResult> {
    match reply {
        Reply::CommandResult {
            result:
                CommandResult {
                    exchange: Some(ExchangeResult::CloseBatch(batch)),
                    ..
                },
            ..
        } => Some(batch),
        _ => None,
    }
}

fn close_batch_item_priority(item: &CloseBatchItem) -> u8 {
    match &item.outcome {
        CloseBatchOutcome::Submitted(_) | CloseBatchOutcome::Unknown(_) => 0,
        CloseBatchOutcome::Failed(err) if is_unsubmitted_close_error(err) => 2,
        CloseBatchOutcome::Failed(_) => 1,
        CloseBatchOutcome::Flat => 3,
    }
}

fn clip_close_item_message(item: &mut CloseBatchItem) {
    let message = match &mut item.outcome {
        CloseBatchOutcome::Failed(err) | CloseBatchOutcome::Unknown(err) => &mut err.message,
        CloseBatchOutcome::Flat | CloseBatchOutcome::Submitted(_) => return,
    };
    if message.len() > MAX_CLOSE_MESSAGE_BYTES {
        let end = message.floor_char_boundary(MAX_CLOSE_MESSAGE_BYTES - '…'.len_utf8());
        message.truncate(end);
        message.push('…');
    }
}

fn ensure_close_batch_summary(reply: &mut Reply) {
    if let Some(batch) = close_batch_mut(reply)
        && batch.summary.is_none()
    {
        batch.summary = Some(CloseBatchSummary::from_items(&batch.items));
    }
}

#[cfg(test)]
#[derive(Debug, serde::Deserialize)]
struct DurableCloseBatchRecord {
    event: String,
    environment: Environment,
    recorded_at_ms: u64,
    reply: Reply,
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

#[derive(Debug)]
enum CloseBatchPersistOutcome {
    NotCloseBatch,
    Persisted(PathBuf),
    Failed(io::Error),
}

#[derive(Clone, Copy)]
enum CloseBatchJournalStatus<'a> {
    Persisted(&'a Path),
    Failed(&'a str),
}

impl CloseBatchPersistOutcome {
    fn as_journal_status(&self) -> Option<CloseBatchJournalStatus<'_>> {
        match self {
            Self::NotCloseBatch => None,
            Self::Persisted(path) => Some(CloseBatchJournalStatus::Persisted(path.as_path())),
            Self::Failed(error) => Some(CloseBatchJournalStatus::Failed(match error.kind() {
                io::ErrorKind::TimedOut => "timed out waiting for durable journal",
                io::ErrorKind::WouldBlock => "durable journal write queue is full",
                io::ErrorKind::BrokenPipe => "durable journal writer shutting down",
                _ => "I/O error writing durable journal",
            })),
        }
    }
}

/// Durably persists the full, un-truncated `CloseBatch` reply BEFORE 64 KiB IPC frame compaction
/// on the dedicated `CloseBatchJournalWriter` OS thread (completely off both the single-threaded
/// `LocalSet` AND Tokio's `spawn_blocking` pool so hung storage I/O never blocks trading/IPC or
/// `drop(runtime)`), strictly bounded by `persist_budget` and independent of `Reports::send`.
async fn record_untruncated_close_report(
    reply: &mut Reply,
    environment: Environment,
    reports: &Reports,
    persist_budget: Duration,
) -> CloseBatchPersistOutcome {
    if close_batch_mut(reply).is_none() {
        return CloseBatchPersistOutcome::NotCloseBatch;
    }
    ensure_close_batch_summary(reply);

    let full_json = match serde_json::to_value(&*reply) {
        Ok(value) => value,
        Err(error) => {
            return CloseBatchPersistOutcome::Failed(io::Error::new(
                io::ErrorKind::InvalidData,
                error,
            ));
        }
    };

    // Best-effort live visibility on the bounded stdout stream; durability NEVER depends on this.
    reports.send(Report::Event(full_json.clone()));

    let path = match reports.close_batch_journal_path(environment) {
        Ok(path) => path,
        Err(error) => return CloseBatchPersistOutcome::Failed(error),
    };

    let record = serde_json::json!({
        "event": "close_batch_receipt",
        "environment": environment,
        "recorded_at_ms": unix_timestamp_ms(),
        "reply": full_json,
    });
    let mut line = match serde_json::to_vec(&record) {
        Ok(bytes) => bytes,
        Err(error) => {
            return CloseBatchPersistOutcome::Failed(io::Error::new(
                io::ErrorKind::InvalidData,
                error,
            ));
        }
    };
    line.push(b'\n');

    match reports
        .close_batch_journal_writer()
        .persist(path, line, persist_budget)
        .await
    {
        Ok(persisted_path) => CloseBatchPersistOutcome::Persisted(persisted_path),
        Err(error) => CloseBatchPersistOutcome::Failed(error),
    }
}

#[cfg(test)]
fn limit_close_batch_reply(reply: &mut Reply) {
    limit_close_batch_reply_with_journal(reply, None);
}

#[cfg(test)]
fn is_truncation_indicator(item: &CloseBatchItem) -> bool {
    item.outcome.is_truncation_indicator()
}

// Called only on real receipts, before adding the indicator. Keep the last incomplete
// receipt for legacy clients as long as another row can be removed instead.
fn pop_close_receipt(items: &mut Vec<CloseBatchItem>) -> Option<CloseBatchItem> {
    if items
        .iter()
        .filter(|item| item.outcome.is_incomplete())
        .count()
        == 1
        && let Some(index) = items.iter().rposition(|item| !item.outcome.is_incomplete())
    {
        return Some(items.remove(index));
    }
    items.pop()
}

fn format_truncation_indicator_message(
    omitted_count: usize,
    journal_status: Option<CloseBatchJournalStatus<'_>>,
) -> String {
    let mut message = match journal_status {
        Some(CloseBatchJournalStatus::Persisted(path)) => {
            let mut hint = format!(
                "{omitted_count} close receipts omitted from 64 KiB IPC frame; full receipts durably persisted at "
            );
            let path = path.to_string_lossy();
            let available = MAX_CLOSE_MESSAGE_BYTES - hint.len();
            if path.len() > available {
                // Keep the journal filename, including its environment and namespace suffix.
                hint.push('…');
                let start = path.ceil_char_boundary(path.len() - available + '…'.len_utf8());
                hint.push_str(&path[start..]);
            } else {
                hint.push_str(&path);
            }
            hint
        }
        Some(CloseBatchJournalStatus::Failed(reason)) => format!(
            "{omitted_count} close receipts omitted from 64 KiB IPC frame; durable receipt persistence failed ({reason}) — verify with 'query orders' and 'query positions'"
        ),
        None => format!(
            "{omitted_count} close receipts omitted from 64 KiB IPC frame; durable receipt persistence failed — verify with 'query orders' and 'query positions'"
        ),
    };
    if message.len() > MAX_CLOSE_MESSAGE_BYTES {
        let end = message.floor_char_boundary(MAX_CLOSE_MESSAGE_BYTES - '…'.len_utf8());
        message.truncate(end);
        message.push('…');
    }
    message
}

fn limit_close_batch_reply_with_journal(
    reply: &mut Reply,
    journal_status: Option<CloseBatchJournalStatus<'_>>,
) {
    if close_batch_mut(reply).is_none() {
        return;
    }
    ensure_close_batch_summary(reply);
    if serde_json::to_vec(reply).is_ok_and(|bytes| bytes.len() <= MAX_FRAME_BYTES) {
        return;
    }

    let batch = close_batch_mut(reply).expect("reply still contains the close batch");
    let mut candidates = std::mem::take(&mut batch.items);
    batch.omitted += candidates.len();

    for item in &mut candidates {
        clip_close_item_message(item);
    }

    // Preserve irreplaceable Submitted & Unknown receipts first, then Failed, then Unsubmitted,
    // then Flat (stable sort preserves original order within each priority tier).
    candidates.sort_by_key(close_batch_item_priority);

    // Reserve the highest-priority incomplete item (if any) BEFORE packing Tier 0 `Filled` rows
    // so `items` never becomes all-`Filled` on overflow (guaranteeing legacy v7.0 `8e9a681f`
    // clients that inspect only visible `items` still exit non-zero).
    let reserved_incomplete = candidates
        .iter()
        .position(|item| item.outcome.is_incomplete())
        .map(|idx| candidates.remove(idx));

    // Measure the actual JSON envelope (including `summary` and max-width `omitted`).
    let Ok(envelope) = serde_json::to_vec(reply) else {
        return;
    };
    let reserved_bytes = reserved_incomplete
        .as_ref()
        .and_then(|item| serde_json::to_vec(item).ok())
        .map_or(0, |row| row.len());
    let mut payload_bytes = envelope.len().saturating_add(reserved_bytes);
    let has_reserved = reserved_incomplete.is_some();

    let mut kept = Vec::new();
    let mut first_omitted_instrument = None;
    let mut tier0_full = false;
    for item in candidates {
        let priority = close_batch_item_priority(&item);
        if tier0_full && priority > 0 {
            if first_omitted_instrument.is_none() {
                first_omitted_instrument = Some(item.instrument);
            }
            break;
        }
        let Ok(row) = serde_json::to_vec(&item) else {
            first_omitted_instrument.get_or_insert(item.instrument);
            continue;
        };
        let comma = usize::from(has_reserved || !kept.is_empty());
        let next_size = payload_bytes + row.len() + comma;
        if next_size <= MAX_FRAME_BYTES {
            payload_bytes = next_size;
            kept.push(item);
        } else {
            if first_omitted_instrument.is_none() {
                first_omitted_instrument = Some(item.instrument);
            }
            if priority == 0 {
                tier0_full = true;
            } else {
                break;
            }
        }
    }

    if let Some(sentinel) = reserved_incomplete {
        let sentinel_priority = close_batch_item_priority(&sentinel);
        let insert_at = if sentinel_priority == 0 {
            kept.iter()
                .position(|item| close_batch_item_priority(item) > 0)
                .unwrap_or(kept.len())
        } else {
            kept.iter()
                .position(|item| close_batch_item_priority(item) >= sentinel_priority)
                .unwrap_or(kept.len())
        };
        kept.insert(insert_at, sentinel);
    }

    let batch = close_batch_mut(reply).expect("reply still contains the close batch");
    let kept_real_count = kept.len();
    batch.items = kept;
    batch.omitted = batch.omitted.saturating_sub(kept_real_count);

    // Fit the actual serialized reply, including the hint. Even the reserved incomplete
    // receipt can exceed the frame on its own. Rebuild the hint after every removal so
    // that the first (or last) omission always has an accurate count and journal status.
    loop {
        let batch = close_batch_mut(reply).expect("reply still contains the close batch");
        let indicator = first_omitted_instrument
            .or_else(|| batch.items.last().map(|item| item.instrument))
            .filter(|_| batch.omitted > 0);
        if let Some(instrument) = indicator {
            batch.items.push(CloseBatchItem {
                instrument,
                outcome: CloseBatchOutcome::Failed(CommandError::new(
                    CLOSE_RESPONSE_TRUNCATED_CODE,
                    format_truncation_indicator_message(batch.omitted, journal_status),
                )),
            });
        }
        if serde_json::to_vec(reply).is_ok_and(|bytes| bytes.len() <= MAX_FRAME_BYTES) {
            return;
        }
        let batch = close_batch_mut(reply).expect("reply still contains the close batch");
        if indicator.is_some() {
            batch.items.pop();
        }
        let Some(dropped) = pop_close_receipt(&mut batch.items) else {
            return;
        };
        first_omitted_instrument.get_or_insert(dropped.instrument);
        batch.omitted += 1;
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_request(
    request: Request,
    expected_execute_mode: Option<bool>,
    environment: Environment,
    backend: &LocalBackend,
    supervisor: &Rc<VeloStrategySupervisor>,
    smart_orders: &Rc<SmartOrderManager>,
    command_permits: &Semaphore,
    daemon_info: &RefCell<DaemonInfo>,
    reports: &Reports,
    stop_accepting: &mut watch::Receiver<()>,
    client_disconnected: Option<watch::Receiver<bool>>,
) -> Result<(bool, CommandResult), CommandError> {
    let mut result = crate::command::compile_result(&request.expression)?;

    // 0. Live execution hot-swap (`connect` / `disconnect`)
    match &result.command.action {
        Action::Connect {
            max_order_notional,
            max_market_exposure,
            max_account_exposure,
            max_adverse_price_bps,
            max_spread_bps,
            clear_risk_limits,
            ws_action_inflight,
        } => {
            if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
                return Err(CommandError::new(
                    "live_environment_required",
                    "`connect` is only supported in `testnet` or `mainnet` environments",
                ));
            }
            let status = match backend {
                LocalBackend::OfflineUnavailable | LocalBackend::OfflinePaperFixture => {
                    return Err(CommandError::new(
                        "offline_mode_unsupported",
                        "`connect` is unavailable in `--offline` mode; restart velod without `--offline`",
                    ));
                }
                LocalBackend::Live {
                    hot_swap: Some(controller),
                    ..
                } => {
                    controller
                        .connect(
                            ConnectOverrides {
                                max_order_notional: *max_order_notional,
                                max_market_exposure: *max_market_exposure,
                                max_account_exposure: *max_account_exposure,
                                max_adverse_price_bps: *max_adverse_price_bps,
                                max_spread_bps: *max_spread_bps,
                                clear_risk_limits: *clear_risk_limits,
                                ws_action_inflight: *ws_action_inflight,
                            },
                            expected_execute_mode == Some(true),
                            supervisor,
                            smart_orders,
                            command_permits,
                            daemon_info,
                            reports,
                            stop_accepting,
                        )
                        .await?
                }
                _ => {
                    return Err(CommandError::new(
                        "live_environment_required",
                        "`connect` is only supported in `testnet` or `mainnet` environments",
                    ));
                }
            };
            result.exchange = Some(ExchangeResult::AccountConnection(status));
            return Ok((false, result));
        }
        Action::Disconnect => {
            if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
                return Err(CommandError::new(
                    "live_environment_required",
                    "`disconnect` is only supported in `testnet` or `mainnet` environments",
                ));
            }
            let status = match backend {
                LocalBackend::OfflineUnavailable | LocalBackend::OfflinePaperFixture => {
                    return Err(CommandError::new(
                        "offline_mode_unsupported",
                        "`disconnect` is unavailable in `--offline` mode",
                    ));
                }
                LocalBackend::Live {
                    hot_swap: Some(controller),
                    ..
                } => {
                    controller
                        .disconnect(
                            supervisor,
                            smart_orders,
                            command_permits,
                            daemon_info,
                            reports,
                            stop_accepting,
                        )
                        .await?
                }
                _ => {
                    return Err(CommandError::new(
                        "live_environment_required",
                        "`disconnect` is only supported in `testnet` or `mainnet` environments",
                    ));
                }
            };
            result.exchange = Some(ExchangeResult::AccountConnection(status));
            return Ok((false, result));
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

    // 2. Fail-closed stale-mode prompt guard before dispatching live-mutating commands.
    check_stale_execute_mode(
        expected_execute_mode,
        environment,
        backend,
        &result.command.action,
    )?;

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

    if let Action::Handover { from, to, launch } = &result.command.action {
        if result.command.edge || result.command.condition.is_some() {
            return Err(CommandError::new(
                "unsupported_strategy_control",
                "Strategy handover requires a local command without conditions",
            ));
        }
        let report = supervisor
            .handover(
                launch,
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
                    Action::Cancel { .. } | Action::CancelAll | Action::CancelAlgo { .. }
                );
            Ok((simulated, res))
        }
        LocalBackend::Live { state, .. } => {
            let slot = match &*state.borrow() {
                LiveSlotState::Ready(slot) => (**slot).clone(),
                LiveSlotState::Transitioning => {
                    return Err(CommandError::new(
                        "transition_in_progress",
                        "Live connection transition is in progress; retry shortly",
                    ));
                }
                LiveSlotState::Unavailable(reason) => {
                    return Err(CommandError::new(
                        "live_node_unavailable",
                        format!(
                            "Live node is currently unavailable ({reason}); retry `disconnect` (read-only) or `velo start --environment {environment} --connect`."
                        ),
                    ));
                }
            };
            if environment != Environment::Paper && !slot.execute_enabled {
                // Read-only live market data mode (prior to `connect` or after `disconnect`)
                if expected_execute_mode == Some(true)
                    && matches!(environment, Environment::Testnet | Environment::Mainnet)
                    && !is_mode_guard_exempt_action(&result.command.action)
                {
                    return Err(mode_changed_to_readonly_error(environment));
                }
                return dispatch_readonly_live(&slot.ctx, result, environment, explicit_or_session)
                    .await;
            }
            if expected_execute_mode == Some(false)
                && matches!(environment, Environment::Testnet | Environment::Mainnet)
                && slot.execute_enabled
                && !is_mode_guard_exempt_action(&result.command.action)
            {
                return Err(mode_changed_to_live_error());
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
            if expected_execute_mode == Some(true)
                && matches!(environment, Environment::Testnet | Environment::Mainnet)
                && !is_mode_guard_exempt_action(&result.command.action)
            {
                return Err(mode_changed_to_readonly_error(environment));
            }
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
            // A cached one-shot snapshot may wait indefinitely for a stream update.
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
        | Action::CancelTwap { .. }
        | Action::CancelAlgo { .. }
        | Action::ResolveTwap { .. }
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
                // Always mark read-only order previews as `simulated = true` (including mainnet)
                // so the CLI renders `ok (simulated)` rather than `velo: ok`.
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
                "status" | "recovery" | "risk" | "pending" | "orders" | "algos" | "positions"
                | "balance" | "balances" | "order" | "fills" | "history" | "twap" | "funding"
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

    #[test]
    fn close_batch_exact_frame_boundaries_preserve_summary_and_journal_hint() {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };
        use velo_command::protocol::CLOSE_UNSUBMITTED_DEADLINE_CODE;

        let submitted = |index: usize, filled: bool| {
            let instrument =
                InstrumentId::from(format!("POS{index:03}-USD-PERP.HYPERLIQUID").as_str());
            let mut report = OrderStatusReport::new(
                AccountId::new("HYPERLIQUID-001"),
                instrument,
                Some(ClientOrderId::from(
                    format!("CLS-FRAME-{index:03}").as_str(),
                )),
                VenueOrderId::new(format!("{}", 90_000 + index)),
                Some(OrderSide::Sell),
                OrderType::Market,
                TimeInForce::Ioc,
                if filled {
                    OrderStatus::Filled
                } else {
                    OrderStatus::Canceled
                },
                Quantity::from("0.01000"),
                Quantity::from(if filled { "0.01000" } else { "0.00500" }),
                1.into(),
                2.into(),
                3.into(),
                None,
            );
            if !filled {
                report.cancel_reason = Some(String::new());
            }
            CloseBatchItem {
                instrument,
                outcome: CloseBatchOutcome::Submitted(report),
            }
        };
        let journal = Path::new("logs/velod-testnet.1234567890abcdef.close-batches.jsonl");
        for (count, target, omitted) in [
            (10, 65_535, 0),
            (10, 65_536, 0),
            (10, 65_537, 3),
            (2, 67_000, 2),
            (1, 65_537, 1),
            (120, 0, 49),
        ] {
            let mut items: Vec<_> = (0..count)
                .map(|index| submitted(index, count == 120 || (count == 10 && index % 2 == 1)))
                .collect();
            if count == 10 {
                for (item, outcome) in items[4..].iter_mut().zip([
                    CloseBatchOutcome::Unknown(CommandError::new("unknown", "timeout")),
                    CloseBatchOutcome::Unknown(CommandError::new("unknown", "timeout")),
                    CloseBatchOutcome::Failed(CommandError::new("rejected", "denied")),
                    CloseBatchOutcome::Failed(CommandError::new("rejected", "denied")),
                    CloseBatchOutcome::unsubmitted(CommandError::new(
                        CLOSE_UNSUBMITTED_DEADLINE_CODE,
                        "deadline",
                    )),
                    CloseBatchOutcome::Flat,
                ]) {
                    item.outcome = outcome;
                }
            }
            let mut reply = Reply::CommandResult {
                simulated: false,
                result: CommandResult {
                    command: velo_command::dsl::compile("close all").unwrap(),
                    limit: None,
                    quote: None,
                    market_estimate: None,
                    exchange: Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                        items,
                    ))),
                },
            };
            let summary = close_batch_mut(&mut reply).unwrap().summary.unwrap();
            if target > 0 {
                let padding = target - serde_json::to_vec(&reply).unwrap().len();
                let batch = close_batch_mut(&mut reply).unwrap();
                let CloseBatchOutcome::Submitted(order) = &mut batch.items[0].outcome else {
                    unreachable!()
                };
                order.cancel_reason = Some("x".repeat(padding));
                assert_eq!(serde_json::to_vec(&reply).unwrap().len(), target);
            }
            let original = serde_json::to_vec(&reply).unwrap();
            limit_close_batch_reply_with_journal(
                &mut reply,
                Some(CloseBatchJournalStatus::Persisted(journal)),
            );
            let payload = serde_json::to_vec(&reply).unwrap();
            assert!(payload.len() <= MAX_FRAME_BYTES);
            if omitted == 0 {
                assert_eq!(payload, original);
            }
            let mut decoded: Reply = serde_json::from_slice(&payload).unwrap();
            let batch = close_batch_mut(&mut decoded).unwrap();
            assert_eq!(batch.summary, Some(summary));
            assert_eq!(batch.omitted, omitted, "count={count}, target={target}");
            assert_eq!(
                batch
                    .items
                    .iter()
                    .filter(|item| !is_truncation_indicator(item))
                    .count(),
                count - omitted
            );
            assert_eq!(
                batch.items.len(),
                count - omitted + usize::from(omitted > 0)
            );
            assert!(batch.is_incomplete());
            if omitted > 0 {
                let CloseBatchOutcome::Failed(error) = &batch.items.last().unwrap().outcome else {
                    panic!("missing journal hint")
                };
                assert_eq!(error.code, CLOSE_RESPONSE_TRUNCATED_CODE);
                assert!(
                    error
                        .message
                        .starts_with(&format!("{omitted} close receipts omitted"))
                );
                assert!(error.message.ends_with(journal.to_str().unwrap()));
            }
        }
    }

    #[test]
    fn close_batch_long_journal_hint_keeps_the_filename_on_a_utf8_boundary() {
        let name = "velod-testnet.1234567890abcdef.close-batches.jsonl";
        let path = PathBuf::from("深い/".repeat(200)).join("logs").join(name);
        let hint =
            format_truncation_indicator_message(1, Some(CloseBatchJournalStatus::Persisted(&path)));
        assert!(hint.len() <= MAX_CLOSE_MESSAGE_BYTES);
        assert!(hint.contains("persisted at …"));
        assert!(hint.ends_with(name));
    }

    #[test]
    fn close_batch_large_mixed_payload_fits_64kib_preserves_submitted_and_stays_v70_compatible() {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };
        use velo_command::protocol::CLOSE_UNSUBMITTED_DEADLINE_CODE;

        // Exact `8e9a681f` v7.0 client wire schema (NO `Unsubmitted` variant, NO `summary` field).
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "event", rename_all = "snake_case")]
        enum Legacy8e9a681fReply {
            CommandResult { result: Legacy8e9a681fCommandResult },
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCommandResult {
            exchange: Option<Legacy8e9a681fExchangeResult>,
        }
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "kind", content = "data", rename_all = "snake_case")]
        enum Legacy8e9a681fExchangeResult {
            CloseBatch(Legacy8e9a681fCloseBatchResult),
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCloseBatchResult {
            items: Vec<Legacy8e9a681fCloseBatchItem>,
            #[serde(default)]
            omitted: usize,
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCloseBatchItem {
            instrument: InstrumentId,
            outcome: Legacy8e9a681fCloseBatchOutcome,
        }
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "status", content = "data", rename_all = "snake_case")]
        #[expect(
            clippy::large_enum_variant,
            reason = "Exact mirror of 8e9a681f v7.0 CloseBatchOutcome"
        )]
        enum Legacy8e9a681fCloseBatchOutcome {
            Flat,
            Submitted(OrderStatusReport),
            Failed(CommandError),
            Unknown(CommandError),
        }

        let unsubmitted_item = |index: usize| CloseBatchItem {
            instrument: InstrumentId::from(format!("POS{index:03}-USD-PERP.HYPERLIQUID").as_str()),
            outcome: CloseBatchOutcome::unsubmitted(CommandError::new(
                CLOSE_UNSUBMITTED_DEADLINE_CODE,
                "Close batch deadline reached before submission; order was not submitted",
            )),
        };

        // Put 160 unsubmitted items BEFORE the Submitted/Unknown/Failed items and 160 AFTER
        // so priority ordering is actively exercised!
        let mut items = Vec::with_capacity(323);
        for index in 0..160 {
            items.push(unsubmitted_item(index));
        }
        let btc_report = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Some(ClientOrderId::from("VELO-CLS-BTC-FILLED")),
            VenueOrderId::new("98001"),
            Some(OrderSide::Sell),
            OrderType::Market,
            TimeInForce::Ioc,
            OrderStatus::Filled,
            Quantity::from("0.0100"),
            Quantity::from("0.0100"),
            1.into(),
            2.into(),
            3.into(),
            None,
        );
        items.push(CloseBatchItem {
            instrument: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            outcome: CloseBatchOutcome::Submitted(btc_report),
        });
        items.push(CloseBatchItem {
            instrument: InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
            outcome: CloseBatchOutcome::Unknown(CommandError::new(
                "order_outcome_unknown",
                "Close order VELO-CLS-ETH-UNK timed out awaiting confirmation",
            )),
        });
        items.push(CloseBatchItem {
            instrument: InstrumentId::from("ARB-USD-PERP.HYPERLIQUID"),
            outcome: CloseBatchOutcome::Failed(CommandError::new(
                "risk_rate_limited",
                "Order submit rate limit exceeded",
            )),
        });
        for index in 160..320 {
            items.push(unsubmitted_item(index));
        }

        let mut reply = Reply::CommandResult {
            simulated: false,
            result: CommandResult {
                command: velo_command::dsl::compile("close all").unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                    items,
                ))),
            },
        };

        let raw_len = serde_json::to_vec(&reply).unwrap().len();
        assert!(
            raw_len > MAX_FRAME_BYTES,
            "test fixture must exceed 64 KiB before bounding (raw_len={raw_len})"
        );

        limit_close_batch_reply(&mut reply);
        let bounded_json = serde_json::to_vec(&reply).unwrap();
        assert!(
            bounded_json.len() <= MAX_FRAME_BYTES,
            "bounded close batch must fit within 64 KiB, got {}",
            bounded_json.len()
        );

        let mut frame = Vec::new();
        write_frame_sync(&mut frame, &reply)
            .expect("bounded close batch must encode into a valid IPC frame");
        let mut decoded: Reply = read_frame_sync(&mut frame.as_slice()).unwrap().unwrap();
        let batch = close_batch_mut(&mut decoded).unwrap();

        let summary = batch
            .summary
            .expect("bounded close batch must carry truthful summary counts");
        assert_eq!(summary.total, 323);
        assert_eq!(summary.submitted, 1);
        assert_eq!(summary.filled, 1);
        assert_eq!(summary.incomplete, 0);
        assert_eq!(summary.unknown, 1);
        assert_eq!(summary.failed, 1);
        assert_eq!(summary.unsubmitted, 320);
        assert!(batch.omitted > 0);
        let real_items: Vec<_> = batch
            .items
            .iter()
            .filter(|item| !is_truncation_indicator(item))
            .collect();
        let truncation_indicators: Vec<_> = batch
            .items
            .iter()
            .filter(|item| is_truncation_indicator(item))
            .collect();
        assert_eq!(truncation_indicators.len(), 1);
        assert_eq!(real_items.len() + batch.omitted, 323);
        assert!(batch.is_incomplete());

        // Strict priority order: Submitted & Unknown first, then Failed, then Unsubmitted,
        // followed by the truncation recovery/failure indicator.
        assert_eq!(
            real_items[0].instrument,
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
        );
        match &real_items[0].outcome {
            CloseBatchOutcome::Submitted(report) => {
                assert_eq!(report.venue_order_id.as_str(), "98001");
                assert_eq!(
                    report.client_order_id.unwrap().as_str(),
                    "VELO-CLS-BTC-FILLED"
                );
                assert_eq!(report.filled_qty, Quantity::from("0.0100"));
            }
            other => panic!("expected BTC Submitted at index 0, got {other:?}"),
        }
        assert_eq!(
            real_items[1].instrument,
            InstrumentId::from("ETH-USD-PERP.HYPERLIQUID")
        );
        assert!(matches!(
            &real_items[1].outcome,
            CloseBatchOutcome::Unknown(err) if err.message.contains("VELO-CLS-ETH-UNK")
        ));
        assert_eq!(
            real_items[2].instrument,
            InstrumentId::from("ARB-USD-PERP.HYPERLIQUID")
        );
        assert!(matches!(
            &real_items[2].outcome,
            CloseBatchOutcome::Failed(err) if err.code == "risk_rate_limited"
        ));
        assert!(
            real_items[3..]
                .iter()
                .all(|item| item.outcome.is_unsubmitted()),
            "remaining real items must be unsubmitted"
        );

        // Verify exact `8e9a681f` v7.0 client deserializes the bounded wire bytes cleanly!
        let Legacy8e9a681fReply::CommandResult { result } = serde_json::from_slice(&bounded_json)
            .expect("8e9a681f client must deserialize bounded large CloseBatch cleanly");
        let Some(Legacy8e9a681fExchangeResult::CloseBatch(legacy)) = result.exchange else {
            panic!("expected legacy CloseBatch");
        };
        assert_eq!(legacy.omitted, batch.omitted);
        assert_eq!(legacy.items.len(), batch.items.len());
        assert_eq!(
            legacy.items[0].instrument,
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")
        );
        assert!(matches!(
            &legacy.items[0].outcome,
            Legacy8e9a681fCloseBatchOutcome::Submitted(r)
                if r.venue_order_id.as_str() == "98001" && r.filled_qty == Quantity::from("0.0100")
        ));
        assert!(matches!(
            &legacy.items[1].outcome,
            Legacy8e9a681fCloseBatchOutcome::Unknown(err) if err.message.contains("VELO-CLS-ETH-UNK")
        ));
        assert!(
            legacy.items[3..legacy.items.len() - 1].iter().all(|item| matches!(
                &item.outcome,
                Legacy8e9a681fCloseBatchOutcome::Failed(err) if err.code == CLOSE_UNSUBMITTED_DEADLINE_CODE
            ))
        );
        assert!(matches!(
            &legacy.items[legacy.items.len() - 1].outcome,
            Legacy8e9a681fCloseBatchOutcome::Failed(err) if err.code == CLOSE_RESPONSE_TRUNCATED_CODE
        ));
    }

    #[test]
    fn close_batch_overflowing_submitted_items_preserves_legacy_incomplete_exit_and_full_report() {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };
        use velo_command::protocol::CLOSE_UNSUBMITTED_DEADLINE_CODE;

        // Exact `8e9a681f` v7.0 wire schema + `main.rs:1265` legacy CLI incomplete check.
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "event", rename_all = "snake_case")]
        enum Legacy8e9a681fReply {
            CommandResult { result: Legacy8e9a681fCommandResult },
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCommandResult {
            exchange: Option<Legacy8e9a681fExchangeResult>,
        }
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "kind", content = "data", rename_all = "snake_case")]
        enum Legacy8e9a681fExchangeResult {
            CloseBatch(Legacy8e9a681fCloseBatchResult),
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCloseBatchResult {
            items: Vec<Legacy8e9a681fCloseBatchItem>,
            #[serde(default)]
            omitted: usize,
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCloseBatchItem {
            #[expect(dead_code)]
            instrument: InstrumentId,
            outcome: Legacy8e9a681fCloseBatchOutcome,
        }
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "status", content = "data", rename_all = "snake_case")]
        #[expect(
            clippy::large_enum_variant,
            reason = "Exact mirror of 8e9a681f v7.0 CloseBatchOutcome"
        )]
        enum Legacy8e9a681fCloseBatchOutcome {
            Flat,
            Submitted(OrderStatusReport),
            Failed(CommandError),
            Unknown(#[expect(dead_code)] CommandError),
        }
        let legacy_is_incomplete = |outcome: &Legacy8e9a681fCloseBatchOutcome| match outcome {
            Legacy8e9a681fCloseBatchOutcome::Flat => false,
            Legacy8e9a681fCloseBatchOutcome::Submitted(order) => {
                order.order_status != OrderStatus::Filled || order.filled_qty < order.quantity
            }
            Legacy8e9a681fCloseBatchOutcome::Failed(_)
            | Legacy8e9a681fCloseBatchOutcome::Unknown(_) => true,
        };

        let mut items = Vec::with_capacity(350);
        for index in 0..250 {
            let sym = format!("SUB{index:03}-USD-PERP.HYPERLIQUID");
            let report = OrderStatusReport::new(
                AccountId::new("HYPERLIQUID-001"),
                InstrumentId::from(sym.as_str()),
                Some(ClientOrderId::from(
                    format!("VELO-CLS-SUB-{index:03}").as_str(),
                )),
                VenueOrderId::new(format!("{}", 99_000 + index)),
                Some(OrderSide::Sell),
                OrderType::Market,
                TimeInForce::Ioc,
                OrderStatus::Filled,
                Quantity::from("0.0100"),
                Quantity::from("0.0100"),
                1.into(),
                2.into(),
                3.into(),
                None,
            );
            items.push(CloseBatchItem {
                instrument: InstrumentId::from(sym.as_str()),
                outcome: CloseBatchOutcome::Submitted(report),
            });
        }
        for index in 0..100 {
            items.push(CloseBatchItem {
                instrument: InstrumentId::from(
                    format!("UNS{index:03}-USD-PERP.HYPERLIQUID").as_str(),
                ),
                outcome: CloseBatchOutcome::unsubmitted(CommandError::new(
                    CLOSE_UNSUBMITTED_DEADLINE_CODE,
                    "Close batch deadline reached before submission; order was not submitted",
                )),
            });
        }

        let mut reply = Reply::CommandResult {
            simulated: false,
            result: CommandResult {
                command: velo_command::dsl::compile("close all").unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                    items,
                ))),
            },
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        // Saturate the bounded 128-slot `Reports` channel BEFORE calling
        // `record_untruncated_close_report` so `Reports::send` is guaranteed to drop the event.
        // Confirmed durable persistence MUST still write, flush, sync_data, and recover all 350 items!
        let dir = tempfile::tempdir().unwrap();
        let journal_path = dir
            .path()
            .join("logs")
            .join("velod-testnet.close-batches.jsonl");
        let (reports, _report_rx) = Reports::capture_for_test_with_journal(journal_path.clone());
        for i in 0..crate::reporting::TEST_LOG_CAPACITY {
            reports.send(Report::Event(serde_json::json!({ "filler": i })));
        }
        assert_eq!(reports.dropped_count(), 0);

        let persist_outcome = rt.block_on(record_untruncated_close_report(
            &mut reply,
            Environment::Testnet,
            &reports,
            Duration::from_secs(3),
        ));
        let CloseBatchPersistOutcome::Persisted(ref persisted) = persist_outcome else {
            panic!(
                "durable close-batch persistence must succeed even when Reports channel is 128/128 full, got: {persist_outcome:?}"
            );
        };
        assert_eq!(persisted, &journal_path);
        assert_eq!(
            reports.dropped_count(),
            1,
            "Reports::send must have dropped the best-effort stream event due to full 128-cap queue"
        );

        limit_close_batch_reply_with_journal(&mut reply, persist_outcome.as_journal_status());
        let wire = serde_json::to_vec(&reply).unwrap();
        assert!(wire.len() <= MAX_FRAME_BYTES);
        let mut frame = Vec::new();
        write_frame_sync(&mut frame, &reply)
            .expect("250-submitted + 100-unsubmitted batch must fit within 64 KiB IPC frame");
        let mut decoded: Reply = read_frame_sync(&mut frame.as_slice()).unwrap().unwrap();
        let batch = close_batch_mut(&mut decoded).unwrap();
        let summary = batch.summary.unwrap();
        assert_eq!(summary.total, 350);
        assert_eq!(summary.submitted, 250);
        assert_eq!(summary.filled, 250);
        assert_eq!(summary.unsubmitted, 100);
        assert!(batch.omitted >= 99);

        // Exactly 1 reserved real `Unsubmitted` row AND 1 `Failed(close_response_truncated)`
        // recovery indicator MUST remain alongside the kept `Submitted` rows so BOTH new CLI and
        // legacy v7.0 clients exit non-zero AND operators receive the exact recovery journal path!
        let kept_submitted = batch
            .items
            .iter()
            .filter(|item| matches!(item.outcome, CloseBatchOutcome::Submitted(_)))
            .count();
        let kept_unsubmitted = batch
            .items
            .iter()
            .filter(|item| item.outcome.is_unsubmitted())
            .count();
        let truncation_indicators: Vec<&CommandError> = batch
            .items
            .iter()
            .filter_map(|item| match &item.outcome {
                CloseBatchOutcome::Failed(err) if err.code == CLOSE_RESPONSE_TRUNCATED_CODE => {
                    Some(err)
                }
                _ => None,
            })
            .collect();
        assert!(kept_submitted > 50, "expected many kept Submitted receipts");
        assert_eq!(
            kept_unsubmitted, 1,
            "must reserve exactly 1 real Unsubmitted sentinel when Tier 0 overflows"
        );
        assert_eq!(
            truncation_indicators.len(),
            1,
            "mixed overflow must ALWAYS include the truncation recovery indicator row"
        );
        assert!(
            truncation_indicators[0]
                .message
                .contains("durably persisted at")
                && truncation_indicators[0]
                    .message
                    .contains("velod-testnet.close-batches.jsonl"),
            "mixed overflow indicator must surface confirmed journal recovery path: {:?}",
            truncation_indicators[0].message
        );
        assert_eq!(kept_submitted + kept_unsubmitted + batch.omitted, 350);
        assert_eq!(kept_submitted + kept_unsubmitted + 1, batch.items.len());

        // Exact `8e9a681f` v7.0 CLI check MUST evaluate incomplete -> non-zero exit!
        let Legacy8e9a681fReply::CommandResult { result: legacy_res } =
            serde_json::from_slice(&wire).unwrap();
        let Some(Legacy8e9a681fExchangeResult::CloseBatch(legacy_batch)) = legacy_res.exchange
        else {
            panic!("expected legacy CloseBatch");
        };
        assert_eq!(legacy_batch.omitted, batch.omitted);
        assert!(
            legacy_batch
                .items
                .iter()
                .any(|item| legacy_is_incomplete(&item.outcome)),
            "8e9a681f CLI MUST detect incomplete batch and exit non-zero"
        );
        assert!(legacy_batch.items.iter().any(|item| matches!(
            &item.outcome,
            Legacy8e9a681fCloseBatchOutcome::Failed(err)
                if err.code == CLOSE_UNSUBMITTED_DEADLINE_CODE
        )));
        assert!(legacy_batch.items.iter().any(|item| matches!(
            &item.outcome,
            Legacy8e9a681fCloseBatchOutcome::Failed(err)
                if err.code == CLOSE_RESPONSE_TRUNCATED_CODE
                    && err.message.contains("durably persisted at")
        )));

        // Reading back the durable JSONL journal from disk MUST recover ALL 350 items and ALL 250
        // Submitted order IDs + filled quantities despite Reports channel saturation!
        let raw_journal = std::fs::read_to_string(persisted).unwrap();
        let lines: Vec<&str> = raw_journal.lines().collect();
        assert_eq!(lines.len(), 1);
        let record: DurableCloseBatchRecord = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(record.event, "close_batch_receipt");
        assert_eq!(record.environment, Environment::Testnet);
        assert!(record.recorded_at_ms > 0);
        let Reply::CommandResult { result, .. } = record.reply else {
            panic!("expected persisted CommandResult");
        };
        let Some(ExchangeResult::CloseBatch(persisted_batch)) = result.exchange else {
            panic!("expected persisted CloseBatch");
        };
        assert_eq!(persisted_batch.omitted, 0);
        assert_eq!(
            persisted_batch.items.len(),
            350,
            "durable journal must preserve all 350 items"
        );
        for (index, item) in persisted_batch.items.iter().enumerate().take(250) {
            let CloseBatchOutcome::Submitted(report) = &item.outcome else {
                panic!("expected persisted Submitted at {index}");
            };
            assert_eq!(
                report.venue_order_id.as_str(),
                format!("{}", 99_000 + index)
            );
            assert_eq!(
                report.client_order_id.as_ref().map(|c| c.as_str()),
                Some(format!("VELO-CLS-SUB-{index:03}").as_str())
            );
            assert_eq!(report.filled_qty, Quantity::from("0.0100"));
        }

        // Mixed overflow (250 Filled + 100 Unsubmitted) when durable persistence FAILS / TIMES OUT:
        // must honestly report persistence failure (NEVER claim recovery) AND keep both new CLI
        // and legacy 8e9a681f CLI exiting non-zero!
        let mut timeout_reply = Reply::CommandResult {
            simulated: false,
            result: CommandResult {
                command: velo_command::dsl::compile("close all").unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(ExchangeResult::CloseBatch(persisted_batch)),
            },
        };
        let timeout_outcome = rt.block_on(record_untruncated_close_report(
            &mut timeout_reply,
            Environment::Testnet,
            &reports,
            Duration::ZERO,
        ));
        assert!(
            matches!(
                &timeout_outcome,
                CloseBatchPersistOutcome::Failed(err) if err.kind() == io::ErrorKind::TimedOut
            ),
            "zero persistence budget must fail with TimedOut, got: {timeout_outcome:?}"
        );
        limit_close_batch_reply_with_journal(
            &mut timeout_reply,
            timeout_outcome.as_journal_status(),
        );
        let timeout_wire = serde_json::to_vec(&timeout_reply).unwrap();
        assert!(timeout_wire.len() <= MAX_FRAME_BYTES);
        let timeout_batch = close_batch_mut(&mut timeout_reply).unwrap();
        assert!(timeout_batch.is_incomplete());
        let timeout_indicator = timeout_batch
            .items
            .iter()
            .find_map(|item| match &item.outcome {
                CloseBatchOutcome::Failed(err) if err.code == CLOSE_RESPONSE_TRUNCATED_CODE => {
                    Some(err)
                }
                _ => None,
            })
            .expect("mixed overflow on persistence timeout must emit truncation failure indicator");
        assert!(
            timeout_indicator
                .message
                .contains("durable receipt persistence failed")
                && timeout_indicator.message.contains("timed out")
                && !timeout_indicator.message.contains("durably persisted at"),
            "mixed overflow on timeout must report failure, never claim recovery: {:?}",
            timeout_indicator.message
        );
        let Legacy8e9a681fReply::CommandResult {
            result: legacy_timeout_res,
        } = serde_json::from_slice(&timeout_wire).unwrap();
        let Some(Legacy8e9a681fExchangeResult::CloseBatch(legacy_timeout_batch)) =
            legacy_timeout_res.exchange
        else {
            panic!("expected legacy CloseBatch");
        };
        assert!(
            legacy_timeout_batch
                .items
                .iter()
                .any(|item| legacy_is_incomplete(&item.outcome)),
            "8e9a681f CLI MUST exit non-zero on mixed overflow with persistence timeout"
        );
    }

    #[test]
    fn close_batch_pure_filled_overflow_appends_v70_truncation_sentinel_and_preserves_full_report()
    {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };

        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "event", rename_all = "snake_case")]
        enum Legacy8e9a681fReply {
            CommandResult { result: Legacy8e9a681fCommandResult },
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCommandResult {
            exchange: Option<Legacy8e9a681fExchangeResult>,
        }
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "kind", content = "data", rename_all = "snake_case")]
        enum Legacy8e9a681fExchangeResult {
            CloseBatch(Legacy8e9a681fCloseBatchResult),
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCloseBatchResult {
            items: Vec<Legacy8e9a681fCloseBatchItem>,
            #[serde(default)]
            omitted: usize,
        }
        #[derive(Debug, serde::Deserialize)]
        struct Legacy8e9a681fCloseBatchItem {
            #[expect(dead_code)]
            instrument: InstrumentId,
            outcome: Legacy8e9a681fCloseBatchOutcome,
        }
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "status", content = "data", rename_all = "snake_case")]
        #[expect(
            clippy::large_enum_variant,
            reason = "Exact mirror of 8e9a681f v7.0 CloseBatchOutcome"
        )]
        enum Legacy8e9a681fCloseBatchOutcome {
            Flat,
            Submitted(OrderStatusReport),
            Failed(CommandError),
            Unknown(#[expect(dead_code)] CommandError),
        }

        let mut items = Vec::with_capacity(250);
        for index in 0..250 {
            let sym = format!("FIL{index:03}-USD-PERP.HYPERLIQUID");
            let report = OrderStatusReport::new(
                AccountId::new("HYPERLIQUID-001"),
                InstrumentId::from(sym.as_str()),
                Some(ClientOrderId::from(
                    format!("VELO-CLS-FIL-{index:03}").as_str(),
                )),
                VenueOrderId::new(format!("{}", 88_000 + index)),
                Some(OrderSide::Sell),
                OrderType::Market,
                TimeInForce::Ioc,
                OrderStatus::Filled,
                Quantity::from("0.0100"),
                Quantity::from("0.0100"),
                1.into(),
                2.into(),
                3.into(),
                None,
            );
            items.push(CloseBatchItem {
                instrument: InstrumentId::from(sym.as_str()),
                outcome: CloseBatchOutcome::Submitted(report),
            });
        }

        let mut reply = Reply::CommandResult {
            simulated: false,
            result: CommandResult {
                command: velo_command::dsl::compile("close all").unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                    items,
                ))),
            },
        };

        // Drop the `Reports` receiver BEFORE recording to simulate an exited/closed writer thread!
        // Durable persistence MUST still succeed and preserve all 250 Filled order IDs on disk.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let journal_path = dir
            .path()
            .join("logs")
            .join("velod-testnet.close-batches.jsonl");
        let (reports, report_rx) = Reports::capture_for_test_with_journal(journal_path.clone());
        drop(report_rx);
        let persist_outcome = rt.block_on(record_untruncated_close_report(
            &mut reply,
            Environment::Testnet,
            &reports,
            Duration::from_secs(3),
        ));
        let CloseBatchPersistOutcome::Persisted(ref persisted) = persist_outcome else {
            panic!(
                "durable close-batch persistence must succeed even when Reports receiver is closed, got: {persist_outcome:?}"
            );
        };
        assert_eq!(persisted, &journal_path);

        limit_close_batch_reply_with_journal(&mut reply, persist_outcome.as_journal_status());
        let wire = serde_json::to_vec(&reply).unwrap();
        assert!(wire.len() <= MAX_FRAME_BYTES);
        let mut frame = Vec::new();
        write_frame_sync(&mut frame, &reply).expect("pure-filled overflow must fit 64 KiB frame");
        let mut decoded: Reply = read_frame_sync(&mut frame.as_slice()).unwrap().unwrap();
        let batch = close_batch_mut(&mut decoded).unwrap();
        let summary = batch.summary.unwrap();
        assert_eq!(summary.total, 250);
        assert_eq!(summary.submitted, 250);
        assert_eq!(summary.filled, 250);
        assert_eq!(summary.failed, 0);
        assert_eq!(summary.unsubmitted, 0);
        assert!(batch.omitted > 0);
        assert!(batch.is_incomplete());

        let kept_real_filled = batch
            .items
            .iter()
            .filter(|item| matches!(item.outcome, CloseBatchOutcome::Submitted(_)))
            .count();
        let truncation_indicators: Vec<&CommandError> = batch
            .items
            .iter()
            .filter_map(|item| match &item.outcome {
                CloseBatchOutcome::Failed(err) if err.code == CLOSE_RESPONSE_TRUNCATED_CODE => {
                    Some(err)
                }
                _ => None,
            })
            .collect();
        assert_eq!(truncation_indicators.len(), 1);
        assert!(
            truncation_indicators[0]
                .message
                .contains("durably persisted at"),
            "truncation indicator must reference confirmed durable journal: {:?}",
            truncation_indicators[0].message
        );
        assert_eq!(kept_real_filled + batch.omitted, 250);

        // Legacy 8e9a681f CLI MUST see the Failed(close_response_truncated) indicator and exit non-zero!
        let Legacy8e9a681fReply::CommandResult { result: legacy_res } =
            serde_json::from_slice(&wire).unwrap();
        let Some(Legacy8e9a681fExchangeResult::CloseBatch(legacy_batch)) = legacy_res.exchange
        else {
            panic!("expected legacy CloseBatch");
        };
        assert_eq!(legacy_batch.omitted, batch.omitted);
        assert!(legacy_batch.items.iter().any(|item| matches!(
            &item.outcome,
            Legacy8e9a681fCloseBatchOutcome::Submitted(order)
                if order.order_status == OrderStatus::Filled
                    && order.filled_qty == Quantity::from("0.0100")
        )));
        assert!(legacy_batch.items.iter().any(|item| matches!(
            &item.outcome,
            Legacy8e9a681fCloseBatchOutcome::Failed(err)
                if err.code == CLOSE_RESPONSE_TRUNCATED_CODE
        )));

        // Durable journal on disk preserves ALL 250 Filled order IDs even with closed Reports!
        let raw_journal = std::fs::read_to_string(persisted).unwrap();
        let lines: Vec<&str> = raw_journal.lines().collect();
        assert_eq!(lines.len(), 1);
        let record: DurableCloseBatchRecord = serde_json::from_str(lines[0]).unwrap();
        let Reply::CommandResult { result, .. } = record.reply else {
            panic!("expected persisted CommandResult");
        };
        let Some(ExchangeResult::CloseBatch(persisted_batch)) = result.exchange else {
            panic!("expected persisted CloseBatch");
        };
        assert_eq!(persisted_batch.items.len(), 250);
        let CloseBatchOutcome::Submitted(last_report) = &persisted_batch.items[249].outcome else {
            panic!("expected persisted Submitted at index 249");
        };
        assert_eq!(last_report.venue_order_id.as_str(), "88249");
        assert_eq!(
            last_report.client_order_id.as_ref().map(|c| c.as_str()),
            Some("VELO-CLS-FIL-249")
        );
    }

    #[test]
    fn close_batch_durable_persistence_reports_error_when_journal_path_unwritable() {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };

        let make_reply = || {
            let items = (0..250)
                .map(|index| {
                    let sym = format!("ERR{index:03}-USD-PERP.HYPERLIQUID");
                    let report = OrderStatusReport::new(
                        AccountId::new("HYPERLIQUID-001"),
                        InstrumentId::from(sym.as_str()),
                        Some(ClientOrderId::from(
                            format!("VELO-CLS-ERR-{index:03}").as_str(),
                        )),
                        VenueOrderId::new(format!("{}", 77_000 + index)),
                        Some(OrderSide::Sell),
                        OrderType::Market,
                        TimeInForce::Ioc,
                        OrderStatus::Filled,
                        Quantity::from("0.0100"),
                        Quantity::from("0.0100"),
                        1.into(),
                        2.into(),
                        3.into(),
                        None,
                    );
                    CloseBatchItem {
                        instrument: InstrumentId::from(sym.as_str()),
                        outcome: CloseBatchOutcome::Submitted(report),
                    }
                })
                .collect();
            Reply::CommandResult {
                simulated: false,
                result: CommandResult {
                    command: velo_command::dsl::compile("close all").unwrap(),
                    limit: None,
                    quote: None,
                    market_estimate: None,
                    exchange: Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                        items,
                    ))),
                },
            }
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        // Case 1: Target path is an existing directory (cannot be opened as a regular file).
        let dir = tempfile::tempdir().unwrap();
        let (dir_reports, _rx1) = Reports::capture_for_test_with_journal(dir.path().to_path_buf());
        let mut reply_dir = make_reply();
        let CloseBatchPersistOutcome::Failed(err) = rt.block_on(record_untruncated_close_report(
            &mut reply_dir,
            Environment::Testnet,
            &dir_reports,
            Duration::from_secs(3),
        )) else {
            panic!("pointing durable journal at a directory must return Failed");
        };
        assert!(
            matches!(
                err.kind(),
                io::ErrorKind::InvalidInput
                    | io::ErrorKind::PermissionDenied
                    | io::ErrorKind::IsADirectory
            ),
            "unexpected error kind for directory target: {err:?}"
        );

        // Case 2: Parent path is a regular file (cannot create directory beneath a file).
        let blocker_file = dir.path().join("not-a-dir");
        std::fs::write(&blocker_file, b"file").unwrap();
        let impossible_journal = blocker_file.join("close-batches.jsonl");
        let (file_parent_reports, _rx2) =
            Reports::capture_for_test_with_journal(impossible_journal);
        let mut reply_parent = make_reply();
        let parent_outcome = rt.block_on(record_untruncated_close_report(
            &mut reply_parent,
            Environment::Testnet,
            &file_parent_reports,
            Duration::from_secs(3),
        ));
        assert!(
            matches!(parent_outcome, CloseBatchPersistOutcome::Failed(_)),
            "unwritable parent path must return Failed rather than falsely claiming persistence"
        );

        // When durable persistence failed, truncation indicator must honestly state persistence
        // failed instead of claiming receipts were persisted.
        limit_close_batch_reply_with_journal(&mut reply_parent, parent_outcome.as_journal_status());
        let batch = close_batch_mut(&mut reply_parent).unwrap();
        let indicator = batch
            .items
            .iter()
            .find_map(|item| match &item.outcome {
                CloseBatchOutcome::Failed(err) if err.code == CLOSE_RESPONSE_TRUNCATED_CODE => {
                    Some(err)
                }
                _ => None,
            })
            .expect("pure-filled overflow must still append v7.0 truncation indicator");
        assert!(
            indicator
                .message
                .contains("durable receipt persistence failed"),
            "indicator must honestly report durable persistence failure: {:?}",
            indicator.message
        );
    }

    #[test]
    fn close_batch_durable_journal_isolates_torn_unterminated_jsonl_tail() {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let journal_path = dir
            .path()
            .join("logs")
            .join("velod-testnet.close-batches.jsonl");
        std::fs::create_dir_all(journal_path.parent().unwrap()).unwrap();

        // Pre-seed journal with a torn, unterminated partial line (simulating a prior crash).
        std::fs::write(&journal_path, br#"{"torn":true,"partial":"#).unwrap();

        let btc_report = OrderStatusReport::new(
            AccountId::new("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Some(ClientOrderId::from("VELO-CLS-TORN-BTC")),
            VenueOrderId::new("99111"),
            Some(OrderSide::Sell),
            OrderType::Market,
            TimeInForce::Ioc,
            OrderStatus::Filled,
            Quantity::from("0.2500"),
            Quantity::from("0.2500"),
            1.into(),
            2.into(),
            3.into(),
            None,
        );
        let mut reply = Reply::CommandResult {
            simulated: false,
            result: CommandResult {
                command: velo_command::dsl::compile("close all").unwrap(),
                limit: None,
                quote: None,
                market_estimate: None,
                exchange: Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                    vec![
                        CloseBatchItem {
                            instrument: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                            outcome: CloseBatchOutcome::Submitted(btc_report),
                        },
                        CloseBatchItem {
                            instrument: InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
                            outcome: CloseBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Close order VELO-CLS-TORN-ETH timed out",
                            )),
                        },
                    ],
                ))),
            },
        };

        let (reports, _rx) = Reports::capture_for_test_with_journal(journal_path.clone());
        let outcome = rt.block_on(record_untruncated_close_report(
            &mut reply,
            Environment::Testnet,
            &reports,
            Duration::from_secs(3),
        ));
        assert!(
            matches!(outcome, CloseBatchPersistOutcome::Persisted(ref p) if p == &journal_path),
            "expected durable persistence to isolate torn tail and succeed, got: {outcome:?}"
        );

        let raw = std::fs::read_to_string(&journal_path).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "torn prior line must be isolated on line 0 and new batch cleanly on line 1"
        );
        assert_eq!(lines[0], r#"{"torn":true,"partial":"#);
        let record: DurableCloseBatchRecord = serde_json::from_str(lines[1])
            .expect("newly persisted batch after torn tail must parse cleanly as JSONL");
        let Reply::CommandResult { result, .. } = record.reply else {
            panic!("expected CommandResult");
        };
        let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
            panic!("expected CloseBatch");
        };
        assert_eq!(batch.items.len(), 2);
        let CloseBatchOutcome::Submitted(btc) = &batch.items[0].outcome else {
            panic!("expected BTC Submitted");
        };
        assert_eq!(btc.venue_order_id.as_str(), "99111");
        assert_eq!(
            btc.client_order_id.as_ref().map(|c| c.as_str()),
            Some("VELO-CLS-TORN-BTC")
        );
        assert_eq!(btc.filled_qty, Quantity::from("0.2500"));
        assert!(matches!(
            &batch.items[1].outcome,
            CloseBatchOutcome::Unknown(err) if err.message.contains("VELO-CLS-TORN-ETH")
        ));
    }

    #[test]
    fn close_batch_journal_writer_rejects_expired_unstarted_write_before_touching_disk() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            mpsc as std_mpsc,
        };

        let dir = tempfile::tempdir().unwrap();
        let journal_path = dir
            .path()
            .join("logs")
            .join("velod-testnet.close-batches.jsonl");
        let writer = crate::reporting::CloseBatchJournalWriter::new();

        let (entered_tx, entered_rx) = std_mpsc::channel();
        let (release_tx, release_rx) = std_mpsc::channel();
        let release_rx = std::sync::Mutex::new(release_rx);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = Arc::clone(&calls);

        // Pause only the FIRST write inside its write/sync step so a second write sits unstarted
        // in the queue until its deadline expires.
        writer.set_write_hook(Arc::new(move |_| {
            if calls_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = entered_tx.send(());
                let _ = release_rx.lock().unwrap().recv();
            }
        }));

        let first_line = b"{\"job\":1,\"venue_order_id\":\"99001\"}\n".to_vec();
        let second_line = b"{\"job\":2,\"venue_order_id\":\"99002\"}\n".to_vec();

        let first_rx = writer
            .enqueue(
                journal_path.clone(),
                first_line,
                std::time::Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("first job should enter write/sync hook");

        // Enqueue second job whose deadline expires while the first job is still in flight.
        let second_rx = writer
            .enqueue(
                journal_path.clone(),
                second_line,
                std::time::Instant::now() + Duration::from_millis(60),
            )
            .unwrap();

        std::thread::sleep(Duration::from_millis(120));
        // Now release job 1; job 2 is already expired when dequeued and must NOT touch disk.
        let _ = release_tx.send(());

        let first_result = first_rx.blocking_recv().expect("job 1 reply channel");
        assert!(first_result.is_ok(), "job 1 must succeed: {first_result:?}");

        let second_result = second_rx.blocking_recv().expect("job 2 reply channel");
        let err = second_result
            .expect_err("expired unstarted job 2 must be rejected with TimedOut before writing");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "write hook must NEVER be invoked for expired unstarted job 2"
        );

        let contents = std::fs::read_to_string(&journal_path).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 1, "only job 1 may be written to disk");
        assert!(lines[0].contains("99001"));
        assert!(
            !contents.contains("99002"),
            "expired unstarted job 2 payload must NEVER be written to disk"
        );

        assert!(
            writer.shutdown_bounded(Duration::from_secs(1)),
            "writer should shut down cleanly once idle"
        );
    }
}
