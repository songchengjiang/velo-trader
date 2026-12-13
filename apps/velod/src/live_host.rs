//! Nautilus `LiveNode` host running on a single-threaded `tokio::task::LocalSet`.
//!
//! Architecture Doc Section 3.1:
//! - **Task A**: `LiveNode::run_with_mode(NodeRunMode::Hosted)` (built-in `DISPATCHES_PER_YIELD = 64`
//!   so high-frequency market data never starves同线程 IPC).
//! - **Task B**: `LocalListener` IPC + `VeloStrategySupervisor` (using cloned same-thread handles
//!   with strict `RefCell` never-held-across-`.await` discipline) + `Controller` hot strategy lifecycle.
//! - **Task C**: Graceful shutdown coordinator (stop TS strategies → close IPC → `LiveNodeHandle::stop()`
//!   → `LiveNode` drains in-flight events and disposes cleanly).
//!
//! Zero direct dependency on Hyperliquid: interacts with all venues strictly via `VenueRegistry`
//! and `VenueExtension`.

use std::{
    cell::RefCell,
    collections::HashMap,
    path::Path,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures_util::future::join_all;
use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    cache::Cache,
    enums::Environment as NautilusEnvironment,
    messages::execution::{BatchCancelOrders, CancelOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedHandler},
};
use nautilus_core::{Params, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_data::engine::DataEngine;
use nautilus_execution::engine::ExecutionEngine;
use nautilus_live::node::{
    LiveNode, LiveNodeBuilder, LiveNodeHandle, NodeRunMode, NodeState,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    enums::{OrderSide, OrderStatus, PositionSide},
    events::{AccountState, OrderEventAny},
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::Quantity,
};
use nautilus_portfolio::portfolio::Portfolio;
use nautilus_risk::engine::RiskEngine;
use nautilus_system::{controller::Controller, trader::Trader};
use rust_decimal::Decimal;
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, timeout, timeout_at},
};
use ustr::Ustr;
use velo_command::{
    dsl::{Action, CompiledCommand, MarginMode},
    protocol::{
        CANCEL_BATCH_CONFIRM_TIMEOUT, CancelBatchItem, CancelBatchResult, CancelBatchStatus,
        CancelResult, CloseBatchResult, CommandError, CommandResult, DbHealthSummary,
        ExchangeResult, FundingPayment, InstrumentInfo, InstrumentPage, LimitResult,
        MarginAdjustment, MarginSettings, MarginSettingsChange, MarketEstimate, OrderBatchItem,
        OrderBatchOutcome, OrderBatchResult, PendingOrder, PendingOrders, PositionDetails,
        RecoveryState, RecoveryStatus, TwapCancelResult, TwapHistoryRow, TwapPlacedResult,
    },
    strategy::{StrategyBatchOrder, StrategyTrade},
};
use velo_venues::{
    AccountProfile, CredentialsStore, OrderGate, VenueCredentials, VenueEnvironment,
    VenueExtension, VenueLiveOptions, VenueRegistry, VenueTwapParams,
};

use crate::{
    intent_db::{VeloIntentDatabase, VeloIntentDatabaseFactory},
    manual_desk::{
        MANUAL_DESK_STRATEGY_ID, ManualActionAck, ManualDeskWaiters, ManualOrderAck, VeloManualDesk,
    },
    order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission},
    risk_gate::RiskAdmissionGate,
};

const ORDER_ACK_TIMEOUT: Duration = Duration::from_secs(15);
const VENUE_QUERY_TIMEOUT: Duration = Duration::from_secs(10);
/// Minimum floor for account-wide multi-clearinghouse position snapshot reconciliation (covers
/// 1–16 DEXes and normal `allDexsClearinghouseState` WS snapshots). Larger DEX counts scale by
/// wave count (`4s WS + ceil(dexes / 16) * 6s + 5s`) so high-fan-out HTTP fallbacks complete
/// cleanly instead of looping on a fixed 20s timeout.
const ACCOUNT_RECONCILE_POSITION_TIMEOUT: Duration = Duration::from_secs(20);
/// Bounded inline grace window that startup waits on initial account reconciliation before
/// publishing degraded `WaitingForReconciliation` readiness (strictly below `local.rs`'s 20s
/// `startup_timeout()` even when baseline multi-DEX instrument loading + connect takes ~12–15s,
/// so slow venue snapshots never dispose/roll back a healthy `connect`).
const INITIAL_RECONCILE_GRACE: Duration = Duration::from_secs(4);
/// Headroom reserved before `startup_deadline` so `initial_ready_tx` always fires strictly prior
/// to `connect`'s timeout when baseline startup consumes most of the budget.
const READY_SIGNAL_HEADROOM: Duration = Duration::from_secs(1);
/// Wave concurrency matching `velo-venues`'s multi-DEX HTTP fallback concurrency.
const POSITION_SNAPSHOT_WAVE_CONCURRENCY: usize = 16;
/// Per-wave worst-case HTTP budget matching `velo-venues`'s per-DEX timeout (6s).
const POSITION_SNAPSHOT_PER_WAVE_SECS: u64 = 6;
/// WS primary attempt timeout (4s) + safety cushion (5s) added to wave-scaled HTTP fallback budget.
const POSITION_SNAPSHOT_WS_AND_CUSHION_SECS: u64 = 4 + 5;
const ORDER_EVENT_PATTERN: &str = "events.order.*";

pub(crate) fn compute_effective_reconcile_grace(
    configured_grace: Duration,
    startup_deadline: Option<Instant>,
    now: Instant,
) -> Duration {
    let Some(deadline) = startup_deadline else {
        return configured_grace;
    };
    let remaining = deadline.saturating_duration_since(now);
    if remaining <= READY_SIGNAL_HEADROOM {
        return Duration::ZERO;
    }
    let headroom = READY_SIGNAL_HEADROOM.min(remaining / 4);
    configured_grace.min(remaining.saturating_sub(headroom))
}

pub(crate) fn count_clearinghouse_dexes(instruments: &[InstrumentAny]) -> usize {
    let mut dexes: std::collections::HashSet<Option<String>> = std::collections::HashSet::new();
    for inst in instruments {
        if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
            let raw = inst.raw_symbol();
            let raw_str = raw.as_str();
            let dex = if raw_str.starts_with("vntls:") {
                None
            } else {
                raw_str
                    .split_once(':')
                    .and_then(|(d, _)| (!d.is_empty()).then(|| d.to_string()))
            };
            dexes.insert(dex);
        }
    }
    dexes.len().max(1)
}

pub(crate) fn position_snapshot_timeout_for_dexes(dex_count: usize) -> Duration {
    let waves = dex_count
        .max(1)
        .div_ceil(POSITION_SNAPSHOT_WAVE_CONCURRENCY);
    ACCOUNT_RECONCILE_POSITION_TIMEOUT.max(Duration::from_secs(
        POSITION_SNAPSHOT_WS_AND_CUSHION_SECS + (waves as u64) * POSITION_SNAPSHOT_PER_WAVE_SECS,
    ))
}

pub(crate) fn position_snapshot_timeout_for_instruments(instruments: &[InstrumentAny]) -> Duration {
    position_snapshot_timeout_for_dexes(count_clearinghouse_dexes(instruments))
}
const MAX_NATIVE_CANCEL_ORDERS: usize = 100;

struct CancelBatchSubscription(TypedHandler<OrderEventAny>);

impl Drop for CancelBatchSubscription {
    fn drop(&mut self) {
        msgbus::unsubscribe_order_events(ORDER_EVENT_PATTERN.into(), &self.0);
    }
}

pub use velo_command::protocol::{DEFAULT_ORDER_RATE_LIMIT, validate_order_rate_limit};

/// Configuration for building a [`LiveNodeHost`].
#[derive(Clone, Debug)]
pub struct LiveNodeHostConfig {
    pub trader_id: TraderId,
    pub venue: Venue,
    pub venue_env: VenueEnvironment,
    pub account_id: AccountId,
    pub live_options: VenueLiveOptions,
    pub credentials: Option<VenueCredentials>,
    pub intent_db_path: Option<std::path::PathBuf>,
    /// Optional pre-opened & locked [`VeloIntentDatabase`] handle retained from preflight so
    /// DB validation and `DbFileLock` acquisition complete before stopping a read-only host.
    pub preopened_intent_db: Option<VeloIntentDatabase>,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub clear_risk_limits: bool,
    /// When `true`, stage risk-limit overrides in memory without writing SQLite during `build()`
    /// until `RiskAdmissionGate::commit_staged_risk_limits()` is called after readiness succeeds.
    pub defer_risk_limit_commit: bool,
    pub max_order_submit_rate: Option<String>,
    pub max_order_modify_rate: Option<String>,
}

/// Same-thread handle bundle cloned from [`LiveNode`] BEFORE `run_with_mode(NodeRunMode::Hosted)`.
///
/// All `RefCell` borrows MUST be dropped before any `.await` point.
#[derive(Clone)]
pub struct LiveNodeContext {
    pub trader_id: TraderId,
    pub primary_venue: Venue,
    pub account_id: AccountId,
    pub node_handle: LiveNodeHandle,
    pub controller: Rc<RefCell<Controller>>,
    pub trader: Rc<RefCell<Trader>>,
    pub cache: Rc<RefCell<Cache>>,
    pub portfolio: Rc<RefCell<Portfolio>>,
    pub risk_engine: Rc<RefCell<RiskEngine>>,
    pub exec_engine: Rc<RefCell<ExecutionEngine>>,
    pub data_engine: Rc<RefCell<DataEngine>>,
    pub manual_waiters: ManualDeskWaiters,
    pub risk_gate: RiskAdmissionGate,
    pub intent_db: Option<VeloIntentDatabase>,
    pub extensions: HashMap<Venue, Arc<dyn VenueExtension>>,
    pub connection_gate: Option<OrderGate>,
    pub recovery_gate: Option<OrderGate>,
    pub opening_gate: Option<OrderGate>,
    pub market_gate: Option<OrderGate>,
    /// True only when connected to real/mock exchange execution (mainnet/testnet `--execute`),
    /// never for paper simulated execution or public market-data-only mode.
    pub live_execution_enabled: bool,
    paper_manual_quotes: bool,
    /// True when `build_paper` installed a public-data-only `VenueExtension` (no execution key).
    paper_read_only_extension: bool,
    /// Active accepted native TWAPs submitted by strategies (`(strategy_id, twap_id) -> instrument_id`).
    strategy_native_twaps: Rc<RefCell<HashMap<(StrategyId, u64), InstrumentId>>>,
    /// Pending strategy-submitted native TWAP attempts (`attempt_seq -> (strategy_id, instrument_id)`),
    /// preserving ownership across `OutcomeUnknown` until `resolve twap` binds or dismisses them.
    strategy_pending_native_twaps: Rc<RefCell<HashMap<i64, (StrategyId, InstrumentId)>>>,
    reconcile_lock: Rc<tokio::sync::Mutex<()>>,
    last_reconcile_error: Rc<RefCell<Option<String>>>,
    pub(crate) nuke_state: Rc<crate::nuke_manager::NukeManagerState>,
    pub(crate) defer_smart_order_recovery: bool,
    initial_reconcile_grace: Duration,
    startup_deadline: Option<Instant>,
    nuke_inline_wait: Duration,
    smart_order_manager:
        Rc<RefCell<Option<std::rc::Weak<crate::smart_order_manager::SmartOrderManager>>>>,
    active_strategy_instances: Rc<RefCell<HashMap<StrategyId, ActiveStrategyInstance>>>,
    order_instance_stamps: crate::bridge::SharedOrderInstanceStamps,
}

/// Registered active TS strategy instance tracked on [`LiveNodeContext`] for strict
/// `(owner_strategy_id, owner_epoch, run_epoch)` fencing and execution-event routing.
#[derive(Clone)]
pub struct ActiveStrategyInstance {
    pub identity: crate::bridge::StrategyInstanceIdentity,
    pub frozen: Arc<AtomicBool>,
    pub smart_orders_negotiated: bool,
    pub exec_tx:
        Option<tokio::sync::mpsc::UnboundedSender<velo_command::strategy::StrategyExecutionEvent>>,
}

/// Typed execution outcome returned by [`LiveNodeContext::execute_strategy_trade`].
#[derive(Debug, Default)]
pub struct StrategyTradeExecution {
    pub exchange: Option<ExchangeResult>,
    pub limit: Option<LimitResult>,
    pub market_estimate: Option<MarketEstimate>,
}

/// Constructed [`LiveNode`] paired with its same-thread [`LiveNodeContext`].
pub struct LiveNodeHost {
    pub node: LiveNode,
    pub ctx: LiveNodeContext,
}

/// Disposes the thread-local Nautilus `MessageBus` only when `LiveNodeBuilder::build()`
/// installed a new bus before failing. Never disposes a bus that already existed on this
/// thread (for example, when Nautilus rejects a second `LiveNode` before installing a bus).
fn dispose_newly_installed_message_bus(prior_bus: Option<&Rc<RefCell<msgbus::MessageBus>>>) {
    if let Some(current_bus) = msgbus::try_get_message_bus()
        && prior_bus.is_none_or(|prev| !Rc::ptr_eq(prev, &current_bus))
    {
        current_bus.borrow_mut().dispose();
    }
}

struct WatcherGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl WatcherGuard {
    fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    async fn finish(&mut self, cancel: &watch::Sender<bool>) {
        let _ = cancel.send(true);
        // Keep `self.handle` in place while awaiting so dropping the guard on cancellation
        // still aborts an in-flight watcher task.
        if let Some(handle) = self.handle.as_mut() {
            let _ = handle.await;
            self.handle = None;
        }
    }
}

impl Drop for WatcherGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn wait_watcher_cancel(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn spawn_ready_watcher(
    ready_ctx: LiveNodeContext,
    mut cancel_rx: watch::Receiver<bool>,
    initial_ready_tx: Option<watch::Sender<bool>>,
) -> WatcherGuard {
    WatcherGuard::new(tokio::task::spawn_local(async move {
        let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
        let mut claimed: std::collections::HashSet<InstrumentId> = std::collections::HashSet::new();
        loop {
            tokio::select! {
                () = wait_watcher_cancel(&mut cancel_rx) => break,
                () = tokio::time::sleep(Duration::from_millis(1)) => {
                    let new_ids: Vec<InstrumentId> = {
                        let cache = ready_ctx.cache.borrow();
                        cache
                            .instruments(&ready_ctx.primary_venue, None)
                            .into_iter()
                            .map(Instrument::id)
                            .filter(|id| !claimed.contains(id))
                            .collect()
                    };
                    if !new_ids.is_empty() {
                        let mut cache = ready_ctx.cache.borrow_mut();
                        for id in new_ids {
                            if cache.external_order_claim(&id).is_none() {
                                let _ = cache.register_external_order_claims(manual_sid, &[id]);
                            }
                            claimed.insert(id);
                        }
                    }

                    let state = ready_ctx.node_handle.state();
                    if state == NodeState::Running {
                        let instrument_ids: Vec<InstrumentId> = {
                            let cache = ready_ctx.cache.borrow();
                            cache
                                .instruments(&ready_ctx.primary_venue, None)
                                .into_iter()
                                .map(Instrument::id)
                                .collect()
                        };
                        // Arm the fail-closed account reconciliation latch synchronously BEFORE
                        // any reconciliation `.await` or readiness signal so opening orders are
                        // strictly blocked (via `RiskAdmissionGate`, `opening_gate`, and
                        // `RiskEngine::TradingState::Reducing`) while `reduce_only` and `cancel`
                        // remain available as soon as `recovery_gate` opens.
                        if ready_ctx.live_execution_enabled {
                            let needs_blocking_reconcile = ready_ctx
                                .risk_gate
                                .settings()
                                .max_market_exposure
                                .is_some()
                                || ready_ctx.risk_gate.restored_reconcile_required();
                            if needs_blocking_reconcile {
                                ready_ctx.risk_gate.set_twap_reconcile_required(true);
                                *ready_ctx.last_reconcile_error.borrow_mut() =
                                    Some("Initial account reconciliation in progress".to_owned());
                            }
                        }
                        ready_ctx
                            .risk_gate
                            .sync_to_risk_engine(&ready_ctx.risk_engine, &instrument_ids);

                        // Drive initial account reconciliation with a bounded inline grace window
                        // strictly bounded inside `connect`'s remaining `startup_deadline`. Fast
                        // snapshots return `Ready` immediately; slow snapshots (or near-deadline
                        // baseline startups where `effective_grace == 0`) immediately park the
                        // reconciliation future in the background and publish degraded
                        // `WaitingForReconciliation` readiness so `connect` never rolls back.
                        let mut pending_reconcile = if ready_ctx.live_execution_enabled {
                            let grace = compute_effective_reconcile_grace(
                                ready_ctx.initial_reconcile_grace,
                                ready_ctx.startup_deadline,
                                Instant::now(),
                            );
                            let mut reconcile_fut = Box::pin(ready_ctx.reconcile_account_recovery());
                            if grace.is_zero() {
                                Some(reconcile_fut)
                            } else {
                                enum GraceOutcome {
                                    Cancelled,
                                    Completed,
                                    TimedOut,
                                }
                                let outcome = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => GraceOutcome::Cancelled,
                                    _ = &mut reconcile_fut => GraceOutcome::Completed,
                                    () = tokio::time::sleep(grace) => GraceOutcome::TimedOut,
                                };
                                match outcome {
                                    GraceOutcome::Cancelled => break,
                                    GraceOutcome::Completed => None,
                                    GraceOutcome::TimedOut => Some(reconcile_fut),
                                }
                            }
                        } else {
                            None
                        };
                        // Baseline connection and ordinary Nautilus startup reconciliation are
                        // complete (and startup watcher was not cancelled): open the shared
                        // venue `recovery_gate` so `reduce_only` standard orders and
                        // `reduce_only` native TWAPs can reach venue dispatch even while a
                        // startup/restore reconcile latch keeps opening exposure blocked via
                        // `RiskAdmissionGate` + `opening_gate` +
                        // `RiskEngine::TradingState::Reducing`.
                        if let Some(gate) = &ready_ctx.recovery_gate {
                            gate.open(gate.state().generation);
                        }
                        if let Some(tx) = &initial_ready_tx {
                            let _ = tx.send(true);
                        }
                        // Resume any crash-interrupted emergency nuke task (or preserve a
                        // HaltedForManualReview latch) once startup reconciliation has
                        // populated Cache and `recovery_gate` allows reduce-only actions.
                        // Signaling `initial_ready_tx` immediately beforehand ensures `connect`
                        // does not spuriously time out on a slow venue recovery sweep while
                        // `recover_nuke_task_on_startup()` still synchronously loads SQLite and
                        // enters `InProgressGuard` on this same tick before any venue `.await`.
                        if ready_ctx.live_execution_enabled {
                            let nuke_cancelled = tokio::select! {
                                biased;
                                () = wait_watcher_cancel(&mut cancel_rx) => true,
                                _ = ready_ctx.recover_nuke_task_on_startup() => false,
                            };
                            if nuke_cancelled {
                                break;
                            }
                            if !ready_ctx.defer_smart_order_recovery {
                                let algo_cancelled = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => true,
                                    _ = ready_ctx.recover_smart_orders_on_startup() => false,
                                };
                                if algo_cancelled {
                                    break;
                                }
                            }
                        }
                        if let Some(reconcile_fut) = pending_reconcile.take() {
                            let pending_cancelled = tokio::select! {
                                biased;
                                () = wait_watcher_cancel(&mut cancel_rx) => true,
                                _ = reconcile_fut => false,
                            };
                            if pending_cancelled {
                                break;
                            }
                        }
                        if ready_ctx.live_execution_enabled {
                            // If startup or restore reconciliation failed initially (e.g.,
                            // transient `twapHistory` or clearinghouse outage), stay alive with
                            // bounded backoff so the account self-recovers once the venue
                            // responds — clearing the fail-closed block and transitioning
                            // `RecoveryStatus` to `Ready` without requiring a daemon restart.
                            let mut retry_backoff = Duration::from_millis(200);
                            while ready_ctx.risk_gate.account_reconcile_blocking() {
                                if matches!(
                                    ready_ctx.node_handle.state(),
                                    NodeState::ShuttingDown | NodeState::Stopped
                                ) {
                                    break;
                                }
                                let sleep_cancelled = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => true,
                                    () = tokio::time::sleep(retry_backoff) => false,
                                };
                                if sleep_cancelled
                                    || matches!(
                                        ready_ctx.node_handle.state(),
                                        NodeState::ShuttingDown | NodeState::Stopped
                                    )
                                {
                                    break;
                                }
                                let attempt = tokio::select! {
                                    biased;
                                    () = wait_watcher_cancel(&mut cancel_rx) => None,
                                    res = ready_ctx.reconcile_account_recovery_if_needed() => Some(res),
                                };
                                match attempt {
                                    None | Some(Ok(())) => break,
                                    Some(Err(_)) => {
                                        retry_backoff =
                                            (retry_backoff * 2).min(Duration::from_secs(2));
                                    }
                                }
                            }
                        }
                        break;
                    }
                    if matches!(state, NodeState::ShuttingDown | NodeState::Stopped) {
                        break;
                    }
                }
            }
        }
    }))
}

/// A running [`LiveNodeHost`] spawned onto the current `LocalSet` that can be cleanly stopped
/// and disposed in place so thread-local `MessageBus`, actor registries, and `VeloIntentDatabase`
/// + `DbFileLock` are 100% released before building a replacement [`LiveNodeHost`].
pub struct HostedLiveNode {
    stop_handle: LiveNodeHandle,
    cancel_watcher: watch::Sender<bool>,
    abort_startup: watch::Sender<bool>,
    initial_ready_rx: watch::Receiver<bool>,
    stopping: Arc<AtomicBool>,
    unexpected_exit_armed: Arc<AtomicBool>,
    nuke_state: Rc<crate::nuke_manager::NukeManagerState>,
    node_task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}

impl HostedLiveNode {
    /// Arms unexpected-exit notifications for this hosted `LiveNode`.
    ///
    /// Call ONLY after [`Self::wait_until_ready`] succeeds and the host is installed as active so
    /// early startup exits during `connect` / `disconnect` / rollback are handled by the caller
    /// rather than terminating the `velod` IPC loop.
    pub fn arm_unexpected_exit(&self) {
        self.unexpected_exit_armed.store(true, Ordering::Release);
    }

    /// Waits until `LiveNode` reaches `NodeState::Running` and the startup watcher completes
    /// risk-engine sync, initial account reconciliation, and `recovery_gate` opening.
    ///
    /// # Errors
    ///
    /// Returns an error if `LiveNode` exits early or does not become ready within `max_wait`.
    pub async fn wait_until_ready(
        &mut self,
        ctx: &LiveNodeContext,
        max_wait: Duration,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + max_wait;
        loop {
            if let Some(task) = self.node_task.as_ref()
                && task.is_finished()
            {
                let task = self.node_task.take().expect("node task present");
                return match task.await {
                    Ok(Ok(())) => anyhow::bail!("LiveNode stopped before reaching Running state"),
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            match ctx.node_handle.state() {
                NodeState::Running => break,
                NodeState::ShuttingDown | NodeState::Stopped => {
                    if let Some(task) = self.node_task.take() {
                        return match task.await {
                            Ok(Ok(())) => {
                                anyhow::bail!("LiveNode stopped before reaching Running state")
                            }
                            Ok(Err(err)) => Err(err),
                            Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                        };
                    }
                    anyhow::bail!("LiveNode stopped before reaching Running state");
                }
                _ => {
                    if Instant::now() >= deadline {
                        anyhow::bail!("Timed out waiting for LiveNode startup");
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }

        while !*self.initial_ready_rx.borrow() {
            if let Some(task) = self.node_task.as_ref()
                && task.is_finished()
            {
                let task = self.node_task.take().expect("node task present");
                return match task.await {
                    Ok(Ok(())) => {
                        anyhow::bail!("LiveNode stopped during startup reconciliation")
                    }
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                anyhow::bail!("Timed out waiting for LiveNode startup reconciliation");
            }
            match timeout(remaining, self.initial_ready_rx.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => break,
                Err(_) => anyhow::bail!("Timed out waiting for LiveNode startup reconciliation"),
            }
        }
        if let Some(task) = self.node_task.as_ref()
            && task.is_finished()
        {
            let task = self.node_task.take().expect("node task present");
            return match task.await {
                Ok(Ok(())) => anyhow::bail!("LiveNode stopped during startup reconciliation"),
                Ok(Err(err)) => Err(err),
                Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
            };
        }
        if !*self.initial_ready_rx.borrow() {
            if let Some(task) = self.node_task.take() {
                return match task.await {
                    Ok(Ok(())) => {
                        anyhow::bail!("LiveNode stopped before completing startup reconciliation")
                    }
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            anyhow::bail!("LiveNode stopped before completing startup reconciliation");
        }
        if matches!(
            ctx.node_handle.state(),
            NodeState::ShuttingDown | NodeState::Stopped
        ) {
            if let Some(task) = self.node_task.take() {
                return match task.await {
                    Ok(Ok(())) => anyhow::bail!("LiveNode stopped before startup completed"),
                    Ok(Err(err)) => Err(err),
                    Err(join_err) => anyhow::bail!("LiveNode task failed: {join_err}"),
                };
            }
            anyhow::bail!("LiveNode stopped before startup completed");
        }
        Ok(())
    }

    /// Signals `LiveNode` to stop, awaits its task to finish, and ensures `LiveNodeHost::drop`
    /// (`LiveNode::dispose()`) has completed before returning.
    ///
    /// If `LiveNode` has not yet reached `NodeState::Running` (e.g. startup timeout or daemon
    /// shutdown while `connect_clients()` is still connecting), cancels the startup future
    /// immediately so `LiveNodeHost::drop` (`LiveNode::dispose()`) runs without waiting for
    /// `timeout_connection`.
    ///
    /// # Errors
    ///
    /// Propagates any error returned by `LiveNode::run_with_mode`.
    pub async fn stop_and_dispose(mut self) -> anyhow::Result<()> {
        self.stopping.store(true, Ordering::Release);
        self.nuke_state.abort_background_task();
        let _ = self.cancel_watcher.send(true);
        let state = self.stop_handle.state();
        self.stop_handle.stop();
        if matches!(state, NodeState::Idle | NodeState::Starting) {
            let _ = self.abort_startup.send(true);
        }
        if let Some(task) = self.node_task.take() {
            match task.await {
                Ok(res) => res,
                Err(join_err) => Err(anyhow::anyhow!("LiveNode task failed: {join_err}")),
            }
        } else {
            Ok(())
        }
    }
}

impl Drop for HostedLiveNode {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.nuke_state.abort_background_task();
        let _ = self.cancel_watcher.send(true);
        let _ = self.abort_startup.send(true);
        self.stop_handle.stop();
        if let Some(task) = self.node_task.take() {
            task.abort();
        }
    }
}

impl Drop for LiveNodeHost {
    fn drop(&mut self) {
        self.ctx.nuke_state.abort_background_task();
        // Nautilus `LiveNode` does not dispose itself on `Drop`. Without explicit disposal,
        // thread-local `MessageBus` handlers and actor/component registries retain
        // `Rc<RefCell<Cache>>` (and any attached `VeloIntentDatabase` with its background
        // writer/checkpointer threads) until process exit. On Windows, `ExitProcess` terminates
        // background threads before running main-thread TLS destructors, which causes
        // `IntentDbInner::drop` -> `JoinHandle::join()` to panic in `std/src/thread/lifecycle.rs`
        // ("threads should not terminate unexpectedly") and abort with `0xC0000409`.
        self.node.dispose();
    }
}

impl LiveNodeHost {
    /// Builds a [`LiveNode`] configured with Velo's minimal persistence invariants:
    /// `load_state = false, save_state = false, exec_engine.load_cache = true, exec_engine.reconciliation = true`.
    ///
    /// # Errors
    ///
    /// Returns an error if venue registration, intent DB opening, or `LiveNodeBuilder::build()` fails.
    pub fn build(registry: &VenueRegistry, cfg: LiveNodeHostConfig) -> anyhow::Result<Self> {
        let intent_db = match (cfg.preopened_intent_db, &cfg.intent_db_path) {
            (Some(db), _) => Some(db),
            (None, Some(path)) => Some(VeloIntentDatabase::open(path, cfg.account_id)?),
            (None, None) => None,
        };

        let risk_gate = match &intent_db {
            Some(db) if cfg.defer_risk_limit_commit => {
                RiskAdmissionGate::with_database_staged_limits(
                    db.clone(),
                    cfg.clear_risk_limits,
                    cfg.max_order_notional,
                    cfg.max_market_exposure,
                )?
            }
            Some(db) => {
                if cfg.clear_risk_limits {
                    db.clear_risk_limits()?;
                } else if cfg.max_order_notional.is_some() || cfg.max_market_exposure.is_some() {
                    db.configure_risk_limits(cfg.max_order_notional, cfg.max_market_exposure)?;
                }
                RiskAdmissionGate::with_database(db.clone())?
            }
            None => RiskAdmissionGate::in_memory(cfg.max_order_notional, cfg.max_market_exposure),
        };
        if cfg.live_options.connect_execution && risk_gate.settings().max_market_exposure.is_some()
        {
            // Fail-closed from birth until startup account-wide `twapHistory` + post-`twapHistory`
            // authoritative position reconciliation succeeds.
            risk_gate.set_twap_reconcile_required(true);
        }

        let mut node_config = LiveNodeConfig {
            environment: NautilusEnvironment::Live,
            trader_id: cfg.trader_id,
            load_state: false,
            save_state: false,
            exec_engine: LiveExecutionEngineConfig {
                load_cache: intent_db.is_some(),
                reconciliation: cfg.live_options.connect_execution,
                ..LiveExecutionEngineConfig::default()
            },
            ..LiveNodeConfig::default()
        };
        let effective_submit_rate = match cfg.max_order_submit_rate.as_deref() {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        node_config.risk_engine.max_order_submit_rate = effective_submit_rate.clone();
        risk_gate
            .set_order_submit_rate(&effective_submit_rate)
            .map_err(|e| anyhow::anyhow!(e))?;
        if let Some(rate) = cfg.max_order_modify_rate.as_deref() {
            node_config.risk_engine.max_order_modify_rate =
                validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
        }
        node_config.timeout_connection = Duration::from_secs(20);
        node_config.timeout_reconciliation = Duration::from_secs(15);
        node_config.timeout_disconnection = Duration::from_secs(5);
        node_config.delay_post_stop = Duration::from_millis(250);

        let mut builder = LiveNodeBuilder::from_config(node_config)?.with_name("VeloLiveNode");

        let mut live_options = cfg.live_options;
        if let Some(db) = &intent_db {
            live_options.intent_persistence_fence = Some(db.persistence_fence());
            builder = builder
                .with_cache_database_factory(Box::new(VeloIntentDatabaseFactory::new(db.clone())));
        }

        let plugin = registry.get(&cfg.venue)?;
        let registration =
            plugin.register_live_clients(builder, cfg.credentials.as_ref(), &live_options)?;

        let prior_bus = msgbus::try_get_message_bus();
        let mut node = match registration.builder.build() {
            Ok(node) => {
                drop(prior_bus);
                node
            }
            Err(err) => {
                dispose_newly_installed_message_bus(prior_bus.as_ref());
                drop(prior_bus);
                return Err(err);
            }
        };

        let manual_waiters = ManualDeskWaiters::new();
        let manual_desk =
            VeloManualDesk::new(manual_waiters.clone(), risk_gate.clone(), intent_db.clone());
        if let Err(err) = node.add_strategy(manual_desk) {
            node.dispose();
            return Err(err);
        }

        if let Some(gate) = &registration.opening_gate {
            risk_gate.register_opening_gate(gate.clone());
        }

        let node_handle = node.handle();
        let kernel = node.kernel();
        let trader = kernel.trader.clone();
        let controller = Rc::new(RefCell::new(Controller::new(trader.clone(), None)));
        let cache = kernel.cache();
        let portfolio = kernel.portfolio.clone();
        let risk_engine = kernel.risk_engine.clone();
        let exec_engine = kernel.exec_engine.clone();
        let data_engine = kernel.data_engine.clone();

        let mut extensions = HashMap::new();
        extensions.insert(cfg.venue, registration.extension);

        let nuke_state = Rc::new(crate::nuke_manager::NukeManagerState::new());
        if let Some(db) = &intent_db {
            nuke_state.seed_from_db(db, risk_gate.owner_epoch());
        }

        let ctx = LiveNodeContext {
            trader_id: cfg.trader_id,
            primary_venue: cfg.venue,
            account_id: registration.account_id,
            node_handle,
            controller,
            trader,
            cache,
            portfolio,
            risk_engine,
            exec_engine,
            data_engine,
            manual_waiters,
            risk_gate,
            intent_db,
            extensions,
            connection_gate: registration.connection_gate,
            recovery_gate: registration.recovery_gate,
            opening_gate: registration.opening_gate,
            market_gate: registration.market_gate,
            live_execution_enabled: live_options.connect_execution,
            paper_manual_quotes: false,
            paper_read_only_extension: false,
            strategy_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            strategy_pending_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            reconcile_lock: Rc::new(tokio::sync::Mutex::new(())),
            last_reconcile_error: Rc::new(RefCell::new(None)),
            nuke_state,
            defer_smart_order_recovery: cfg.defer_risk_limit_commit,
            initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
            startup_deadline: None,
            nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
            smart_order_manager: Rc::new(RefCell::new(None)),
            active_strategy_instances: Rc::new(RefCell::new(HashMap::new())),
            order_instance_stamps: Rc::new(RefCell::new(HashMap::new())),
        };

        Ok(Self { node, ctx })
    }

    /// Overrides the bounded inline grace window that startup waits on initial account
    /// reconciliation before publishing degraded `WaitingForReconciliation` readiness.
    pub fn set_initial_reconcile_grace(&mut self, grace: Duration) {
        self.ctx.initial_reconcile_grace = grace;
    }

    /// Coordinates the inline startup reconciliation grace with `LiveHotSwapController::connect`'s
    /// remaining startup timeout deadline.
    pub fn set_startup_deadline(&mut self, deadline: Option<Instant>) {
        self.ctx.startup_deadline = deadline;
    }

    /// Overrides how long `Action::Nuke` waits inline for a terminal `NukeReport` before
    /// returning the current durable in-progress report while continuing in the background.
    pub fn set_nuke_inline_wait(&mut self, wait: Duration) {
        self.ctx.nuke_inline_wait = wait;
    }

    /// Builds a `--environment paper` [`LiveNode`] powered by real venue market data (or offline
    /// deterministic fixture data when `offline == true`) paired with Nautilus's native
    /// `LiveNodeBuilder::add_simulated_exec_client` (Architecture Decision D5).
    ///
    /// # Errors
    ///
    /// Returns an error if venue lookup, client registration, or `LiveNodeBuilder::build()` fails.
    #[expect(clippy::too_many_arguments)]
    pub fn build_paper(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        initial_balance: nautilus_model::types::Money,
        offline: bool,
        live_data_options: Option<VenueLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<Self> {
        Self::build_paper_with_rates(
            registry,
            trader_id,
            venue,
            initial_balance,
            offline,
            live_data_options,
            max_order_notional,
            max_market_exposure,
            None,
            None,
        )
    }

    /// Builds a `--environment paper` [`LiveNode`] with optional custom `RiskEngine` order
    /// submit/modify rate limits.
    ///
    /// # Errors
    ///
    /// Returns an error if venue lookup, rate validation, client registration, or `LiveNodeBuilder::build()` fails.
    #[expect(clippy::too_many_arguments)]
    pub fn build_paper_with_rates(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        initial_balance: nautilus_model::types::Money,
        offline: bool,
        live_data_options: Option<VenueLiveOptions>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
    ) -> anyhow::Result<Self> {
        let account_id = AccountId::from(format!("{venue}-PAPER-001").as_str());
        let risk_gate = RiskAdmissionGate::in_memory(max_order_notional, max_market_exposure);

        let mut node_config = LiveNodeConfig {
            environment: NautilusEnvironment::Live,
            trader_id,
            load_state: false,
            save_state: false,
            exec_engine: LiveExecutionEngineConfig {
                load_cache: false,
                reconciliation: false,
                ..LiveExecutionEngineConfig::default()
            },
            ..LiveNodeConfig::default()
        };
        let effective_submit_rate = match max_order_submit_rate {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        node_config.risk_engine.max_order_submit_rate = effective_submit_rate.clone();
        risk_gate
            .set_order_submit_rate(&effective_submit_rate)
            .map_err(|e| anyhow::anyhow!(e))?;
        if let Some(rate) = max_order_modify_rate {
            node_config.risk_engine.max_order_modify_rate =
                validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
        }
        node_config.timeout_connection = Duration::from_secs(15);
        node_config.timeout_reconciliation = Duration::from_secs(5);
        node_config.timeout_disconnection = Duration::from_secs(5);
        node_config.delay_post_stop = Duration::from_millis(100);

        let mut builder = LiveNodeBuilder::from_config(node_config)?.with_name("VeloPaperNode");
        let plugin = registry.get(&venue)?;
        let sim_venue = plugin.build_simulated_venue(&velo_venues::SimulatedVenueOptions {
            starting_balances: vec![initial_balance],
            default_leverage: Decimal::ONE,
            book_type: nautilus_model::enums::BookType::L1_MBP,
        })?;

        let mut extensions = HashMap::new();
        let mut market_gate = None;

        if offline {
            builder = builder.add_data_client(
                Some(venue.as_str().to_owned()),
                Box::new(crate::paper_sim::FixtureDataClientFactory),
                Box::new(crate::paper_sim::FixtureDataClientConfig {
                    venue,
                    tick_interval: if std::env::var_os("VELO_PAPER_SIM_STATIC_QUOTES")
                        .is_some_and(|value| value == "1")
                    {
                        Duration::ZERO
                    } else {
                        Duration::from_millis(100)
                    },
                    fail_connect_error: None,
                }),
            )?;
        } else {
            let mut opts = live_data_options.unwrap_or_default();
            opts.environment = VenueEnvironment::Paper;
            opts.connect_execution = false;
            opts.account_id = Some(account_id);
            let reg = plugin.register_live_clients(builder, None, &opts)?;
            builder = reg.builder;
            extensions.insert(venue, reg.extension);
            market_gate = reg.market_gate;
        }

        // Architecture Decision D5: Nautilus native simulated execution client on LiveNode!
        builder = builder.add_simulated_exec_client(
            Some(venue.as_str().to_owned()),
            Box::new(crate::paper_sim::VeloPaperExecClientFactory),
            Box::new(crate::paper_sim::VeloPaperExecConfig {
                account_id,
                sim_venue,
            }),
        )?;

        let prior_bus = msgbus::try_get_message_bus();
        let mut node = match builder.build() {
            Ok(node) => {
                drop(prior_bus);
                node
            }
            Err(err) => {
                dispose_newly_installed_message_bus(prior_bus.as_ref());
                drop(prior_bus);
                return Err(err);
            }
        };

        let manual_waiters = ManualDeskWaiters::new();
        let manual_desk = VeloManualDesk::new(manual_waiters.clone(), risk_gate.clone(), None);
        if let Err(err) = node.add_strategy(manual_desk) {
            node.dispose();
            return Err(err);
        }

        let node_handle = node.handle();
        let kernel = node.kernel();
        let trader = kernel.trader.clone();
        let controller = Rc::new(RefCell::new(Controller::new(trader.clone(), None)));
        let cache = kernel.cache();
        let portfolio = kernel.portfolio.clone();
        let risk_engine = kernel.risk_engine.clone();
        let exec_engine = kernel.exec_engine.clone();
        let data_engine = kernel.data_engine.clone();

        let ctx = LiveNodeContext {
            trader_id,
            primary_venue: venue,
            account_id,
            node_handle,
            controller,
            trader,
            cache,
            portfolio,
            risk_engine,
            exec_engine,
            data_engine,
            manual_waiters,
            risk_gate,
            intent_db: None,
            extensions,
            connection_gate: None,
            recovery_gate: None,
            opening_gate: None,
            market_gate,
            live_execution_enabled: false,
            paper_manual_quotes: true,
            paper_read_only_extension: !offline,
            strategy_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            strategy_pending_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            reconcile_lock: Rc::new(tokio::sync::Mutex::new(())),
            last_reconcile_error: Rc::new(RefCell::new(None)),
            nuke_state: Rc::new(crate::nuke_manager::NukeManagerState::new()),
            defer_smart_order_recovery: false,
            initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
            startup_deadline: None,
            nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
            smart_order_manager: Rc::new(RefCell::new(None)),
            active_strategy_instances: Rc::new(RefCell::new(HashMap::new())),
            order_instance_stamps: Rc::new(RefCell::new(HashMap::new())),
        };

        Ok(Self { node, ctx })
    }

    /// Hermetic offline `LiveNodeHost` builder for hot-swap tests: uses offline
    /// [`FixtureDataClientFactory`] + simulated execution with a real SQLite
    /// [`VeloIntentDatabase`] (and real [`DbFileLock`]) when `preopened_intent_db` or
    /// `intent_db_path` is `Some`.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn build_offline_live_for_test(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        account_id: AccountId,
        connect_execution: bool,
        intent_db_path: Option<&Path>,
        preopened_intent_db: Option<VeloIntentDatabase>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        clear_risk_limits: bool,
        defer_risk_limit_commit: bool,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
    ) -> anyhow::Result<Self> {
        Self::build_offline_live_for_test_inner(
            registry,
            trader_id,
            venue,
            account_id,
            connect_execution,
            intent_db_path,
            preopened_intent_db,
            max_order_notional,
            max_market_exposure,
            clear_risk_limits,
            defer_risk_limit_commit,
            max_order_submit_rate,
            max_order_modify_rate,
            None,
        )
    }

    /// Hermetic offline `LiveNodeHost` builder whose `DataClient::connect()` fails with
    /// `fail_connect_error` *after* `spawn_hosted`, exercising early `LiveNode::run_with_mode`
    /// error exit during hot-swap startup.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn build_early_exit_live_for_test(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        account_id: AccountId,
        connect_execution: bool,
        intent_db_path: Option<&Path>,
        preopened_intent_db: Option<VeloIntentDatabase>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        clear_risk_limits: bool,
        defer_risk_limit_commit: bool,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
        fail_connect_error: String,
    ) -> anyhow::Result<Self> {
        Self::build_offline_live_for_test_inner(
            registry,
            trader_id,
            venue,
            account_id,
            connect_execution,
            intent_db_path,
            preopened_intent_db,
            max_order_notional,
            max_market_exposure,
            clear_risk_limits,
            defer_risk_limit_commit,
            max_order_submit_rate,
            max_order_modify_rate,
            Some(fail_connect_error),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_offline_live_for_test_inner(
        registry: &VenueRegistry,
        trader_id: TraderId,
        venue: Venue,
        account_id: AccountId,
        connect_execution: bool,
        intent_db_path: Option<&Path>,
        preopened_intent_db: Option<VeloIntentDatabase>,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
        clear_risk_limits: bool,
        defer_risk_limit_commit: bool,
        max_order_submit_rate: Option<&str>,
        max_order_modify_rate: Option<&str>,
        fail_connect_error: Option<String>,
    ) -> anyhow::Result<Self> {
        let intent_db = match (preopened_intent_db, intent_db_path) {
            (Some(db), _) => Some(db),
            (None, Some(path)) => Some(VeloIntentDatabase::open(path, account_id)?),
            (None, None) => None,
        };

        let risk_gate = match &intent_db {
            Some(db) if defer_risk_limit_commit => RiskAdmissionGate::with_database_staged_limits(
                db.clone(),
                clear_risk_limits,
                max_order_notional,
                max_market_exposure,
            )?,
            Some(db) => {
                if clear_risk_limits {
                    db.clear_risk_limits()?;
                } else if max_order_notional.is_some() || max_market_exposure.is_some() {
                    db.configure_risk_limits(max_order_notional, max_market_exposure)?;
                }
                RiskAdmissionGate::with_database(db.clone())?
            }
            None => RiskAdmissionGate::in_memory(max_order_notional, max_market_exposure),
        };

        let mut node_config = LiveNodeConfig {
            environment: NautilusEnvironment::Live,
            trader_id,
            load_state: false,
            save_state: false,
            exec_engine: LiveExecutionEngineConfig {
                load_cache: intent_db.is_some(),
                reconciliation: false,
                ..LiveExecutionEngineConfig::default()
            },
            ..LiveNodeConfig::default()
        };
        let effective_submit_rate = match max_order_submit_rate {
            Some(rate) => validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?,
            None => DEFAULT_ORDER_RATE_LIMIT.to_owned(),
        };
        node_config.risk_engine.max_order_submit_rate = effective_submit_rate.clone();
        risk_gate
            .set_order_submit_rate(&effective_submit_rate)
            .map_err(|e| anyhow::anyhow!(e))?;
        if let Some(rate) = max_order_modify_rate {
            node_config.risk_engine.max_order_modify_rate =
                validate_order_rate_limit(rate).map_err(|e| anyhow::anyhow!(e))?;
        }
        node_config.timeout_connection = Duration::from_secs(5);
        node_config.timeout_reconciliation = Duration::from_secs(2);
        node_config.timeout_disconnection = Duration::from_secs(2);
        node_config.delay_post_stop = Duration::from_millis(25);

        let mut builder = LiveNodeBuilder::from_config(node_config)?.with_name("VeloTestLiveNode");
        if let Some(db) = &intent_db {
            builder = builder
                .with_cache_database_factory(Box::new(VeloIntentDatabaseFactory::new(db.clone())));
        }

        builder = builder.add_data_client(
            Some(venue.as_str().to_owned()),
            Box::new(crate::paper_sim::FixtureDataClientFactory),
            Box::new(crate::paper_sim::FixtureDataClientConfig {
                venue,
                tick_interval: Duration::from_millis(50),
                fail_connect_error,
            }),
        )?;

        if connect_execution {
            let plugin = registry.get(&venue)?;
            let sim_venue = plugin.build_simulated_venue(&velo_venues::SimulatedVenueOptions {
                starting_balances: vec![nautilus_model::types::Money::from("100000 USDC")],
                default_leverage: Decimal::ONE,
                book_type: nautilus_model::enums::BookType::L1_MBP,
            })?;
            builder = builder.add_simulated_exec_client(
                Some(venue.as_str().to_owned()),
                Box::new(crate::paper_sim::VeloPaperExecClientFactory),
                Box::new(crate::paper_sim::VeloPaperExecConfig {
                    account_id,
                    sim_venue,
                }),
            )?;
        }

        let prior_bus = msgbus::try_get_message_bus();
        let mut node = match builder.build() {
            Ok(node) => {
                drop(prior_bus);
                node
            }
            Err(err) => {
                dispose_newly_installed_message_bus(prior_bus.as_ref());
                drop(prior_bus);
                return Err(err);
            }
        };

        let manual_waiters = ManualDeskWaiters::new();
        let manual_desk =
            VeloManualDesk::new(manual_waiters.clone(), risk_gate.clone(), intent_db.clone());
        if let Err(err) = node.add_strategy(manual_desk) {
            node.dispose();
            return Err(err);
        }

        let node_handle = node.handle();
        let kernel = node.kernel();
        let trader = kernel.trader.clone();
        let controller = Rc::new(RefCell::new(Controller::new(trader.clone(), None)));
        let cache = kernel.cache();
        let portfolio = kernel.portfolio.clone();
        let risk_engine = kernel.risk_engine.clone();
        let exec_engine = kernel.exec_engine.clone();
        let data_engine = kernel.data_engine.clone();

        let nuke_state = Rc::new(crate::nuke_manager::NukeManagerState::new());
        if let Some(db) = &intent_db {
            nuke_state.seed_from_db(db, risk_gate.owner_epoch());
        }

        let ctx = LiveNodeContext {
            trader_id,
            primary_venue: venue,
            account_id,
            node_handle,
            controller,
            trader,
            cache,
            portfolio,
            risk_engine,
            exec_engine,
            data_engine,
            manual_waiters,
            risk_gate,
            intent_db,
            extensions: HashMap::new(),
            connection_gate: None,
            recovery_gate: None,
            opening_gate: None,
            market_gate: None,
            live_execution_enabled: connect_execution,
            paper_manual_quotes: false,
            paper_read_only_extension: false,
            strategy_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            strategy_pending_native_twaps: Rc::new(RefCell::new(HashMap::new())),
            reconcile_lock: Rc::new(tokio::sync::Mutex::new(())),
            last_reconcile_error: Rc::new(RefCell::new(None)),
            nuke_state,
            defer_smart_order_recovery: defer_risk_limit_commit,
            initial_reconcile_grace: INITIAL_RECONCILE_GRACE,
            startup_deadline: None,
            nuke_inline_wait: crate::nuke_manager::NUKE_INLINE_WAIT,
            smart_order_manager: Rc::new(RefCell::new(None)),
            active_strategy_instances: Rc::new(RefCell::new(HashMap::new())),
            order_instance_stamps: Rc::new(RefCell::new(HashMap::new())),
        };

        Ok(Self { node, ctx })
    }

    /// Spawns this [`LiveNodeHost`] onto the current `LocalSet`, returning a [`LiveNodeContext`]
    /// and a [`HostedLiveNode`] handle that owns `self` until [`HostedLiveNode::stop_and_dispose`]
    /// is awaited.
    ///
    /// If `unexpected_exit` is provided and `LiveNode` terminates on its own before
    /// `stop_and_dispose` is called, the termination result is sent to `unexpected_exit`.
    #[must_use]
    pub fn spawn_hosted(
        mut self,
        unexpected_exit: Option<tokio::sync::mpsc::UnboundedSender<anyhow::Result<()>>>,
    ) -> (LiveNodeContext, HostedLiveNode) {
        let ctx = self.ctx.clone();
        let ready_ctx = self.ctx.clone();
        let nuke_state = Rc::clone(&self.ctx.nuke_state);
        let stop_handle = self.ctx.node_handle.clone();
        let (cancel_watcher, cancel_rx) = watch::channel(false);
        let cancel_watcher_inner = cancel_watcher.clone();
        let (abort_startup, mut abort_startup_rx) = watch::channel(false);
        let (initial_ready_tx, initial_ready_rx) = watch::channel(false);
        let stopping = Arc::new(AtomicBool::new(false));
        let stopping_inner = Arc::clone(&stopping);
        let unexpected_exit_armed = Arc::new(AtomicBool::new(false));
        let unexpected_exit_armed_inner = Arc::clone(&unexpected_exit_armed);

        let node_task = tokio::task::spawn_local(async move {
            let mut watcher = spawn_ready_watcher(ready_ctx, cancel_rx, Some(initial_ready_tx));
            let node_result = {
                let mut node_fut = Box::pin(self.node.run_with_mode(NodeRunMode::Hosted));
                tokio::select! {
                    biased;
                    () = wait_watcher_cancel(&mut abort_startup_rx) => Ok(()),
                    res = &mut node_fut => res,
                }
            };
            watcher.finish(&cancel_watcher_inner).await;
            self.ctx.nuke_state.abort_background_task();
            tokio::task::yield_now().await;
            // Explicitly drop `self` here so `LiveNode::dispose()` completes before `node_task`
            // finishes and releases thread-local `MessageBus`, `Cache`, and `VeloIntentDatabase`.
            drop(self);
            if unexpected_exit_armed_inner.load(Ordering::Acquire)
                && !stopping_inner.load(Ordering::Acquire)
                && let Some(tx) = unexpected_exit
            {
                let notify_res = match &node_result {
                    Ok(()) => Ok(()),
                    Err(err) => Err(anyhow::anyhow!("{err:#}")),
                };
                let _ = tx.send(notify_res);
            }
            node_result
        });

        (
            ctx,
            HostedLiveNode {
                stop_handle,
                cancel_watcher,
                abort_startup,
                initial_ready_rx,
                stopping,
                unexpected_exit_armed,
                nuke_state,
                node_task: Some(node_task),
            },
        )
    }

    /// Runs `LiveNode` in `NodeRunMode::Hosted` on the current `LocalSet` alongside an
    /// arbitrary host task (e.g. IPC server + graceful shutdown coordinator).
    ///
    /// Automatically synchronizes persisted `paused` + `max_order_notional` into `RiskEngine`
    /// and opens the venue `recovery_gate` as soon as `LiveNode` transitions to `NodeState::Running`
    /// (after two-phase connect and `perform_startup_reconciliation()` complete).
    pub async fn run_hosted<F, Fut>(mut self, host_task: F) -> anyhow::Result<()>
    where
        F: FnOnce(LiveNodeContext) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<()>>,
    {
        let ctx = self.ctx.clone();
        let ready_ctx = self.ctx.clone();
        let stop_handle = self.ctx.node_handle.clone();

        let (cancel_watcher, cancel_rx) = watch::channel(false);
        let mut watcher = spawn_ready_watcher(ready_ctx, cancel_rx, None);

        let mut node_fut = Box::pin(self.node.run_with_mode(NodeRunMode::Hosted));
        let mut host_fut = Box::pin(host_task(ctx));

        let host_result = tokio::select! {
            node_res = &mut node_fut => {
                watcher.finish(&cancel_watcher).await;
                self.ctx.nuke_state.abort_background_task();
                tokio::task::yield_now().await;
                drop(host_fut);
                drop(node_fut);
                return node_res;
            }
            host_res = &mut host_fut => host_res,
        };

        watcher.finish(&cancel_watcher).await;
        self.ctx.nuke_state.abort_background_task();
        tokio::task::yield_now().await;
        stop_handle.stop();
        let node_result = node_fut.await;
        drop(host_fut);

        host_result?;
        node_result
    }
}

impl LiveNodeContext {
    /// Returns `true` when `LiveNode` has completed startup connect + reconciliation.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.node_handle.state() == NodeState::Running
    }

    /// Waits until `LiveNode` reaches `NodeState::Running` (or fails/times out).
    pub async fn wait_until_running(&self, max_wait: Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + max_wait;
        loop {
            match self.node_handle.state() {
                NodeState::Running => return Ok(()),
                NodeState::ShuttingDown | NodeState::Stopped => {
                    anyhow::bail!("LiveNode stopped before reaching Running state");
                }
                _ => {
                    if tokio::time::Instant::now() >= deadline {
                        anyhow::bail!("Timed out waiting for LiveNode startup");
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    }

    /// Returns a cloned handle to the shared [`RiskAdmissionGate`].
    #[must_use]
    pub fn risk_gate(&self) -> RiskAdmissionGate {
        self.risk_gate.clone()
    }

    /// Returns the optional [`VeloIntentDatabase`] handle.
    #[must_use]
    pub fn intent_db(&self) -> Option<VeloIntentDatabase> {
        self.intent_db.clone()
    }

    /// Returns the persisted monotonic `owner_epoch` recorded for this node host.
    #[must_use]
    pub fn owner_epoch(&self) -> u64 {
        self.risk_gate.owner_epoch()
    }

    /// Validates that a caller's expected `owner_epoch` matches the active DB epoch.
    pub fn validate_owner_epoch(&self, expected_epoch: u64) -> Result<(), CommandError> {
        self.risk_gate.validate_owner_epoch(expected_epoch)
    }

    /// Registers a weak handle to a local [`crate::nuke_manager::EmergencyStopParticipant`]
    /// (e.g. `VeloStrategySupervisor` or `SmartOrderManager`).
    pub fn register_emergency_participant(
        &self,
        participant: std::rc::Weak<dyn crate::nuke_manager::EmergencyStopParticipant>,
    ) {
        self.nuke_state.register_participant(participant);
    }

    /// Registers a weak handle to the active [`crate::smart_order_manager::SmartOrderManager`]
    /// (zero `Rc` cycles).
    pub fn register_smart_order_manager(
        &self,
        manager: std::rc::Weak<crate::smart_order_manager::SmartOrderManager>,
    ) {
        *self.smart_order_manager.borrow_mut() = Some(manager);
    }

    /// Upgrades and returns the attached [`crate::smart_order_manager::SmartOrderManager`], if any.
    #[must_use]
    pub fn smart_order_manager(&self) -> Option<Rc<crate::smart_order_manager::SmartOrderManager>> {
        self.smart_order_manager
            .borrow()
            .as_ref()
            .and_then(std::rc::Weak::upgrade)
    }

    /// Returns the shared per-order `(owner_strategy_id, owner_epoch, run_epoch)` stamp map.
    #[must_use]
    pub fn order_instance_stamps(&self) -> crate::bridge::SharedOrderInstanceStamps {
        Rc::clone(&self.order_instance_stamps)
    }

    /// Registers an active strategy instance for strict 3-tuple fencing and smart-order event routing.
    pub fn register_strategy_instance(&self, instance: ActiveStrategyInstance) {
        self.active_strategy_instances
            .borrow_mut()
            .insert(instance.identity.owner_strategy_id, instance);
    }

    /// Updates the frozen flag on a registered strategy instance only if its `(owner_epoch, run_epoch)` matches.
    pub fn set_strategy_instance_frozen(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
        frozen: bool,
    ) {
        if let Some(inst) = self.active_strategy_instances.borrow().get(&strategy_id)
            && inst.identity.owner_epoch == owner_epoch
            && inst.identity.run_epoch == run_epoch
        {
            inst.frozen.store(frozen, Ordering::Release);
        }
    }

    /// Unregisters a strategy instance only if the slot still holds the matching `(owner_epoch, run_epoch)`
    /// (preventing a stale instance teardown from unregistering a same-name replacement).
    ///
    /// Returns `true` if the matching instance was removed, or `false` if the slot was already
    /// empty or held by a different `(owner_epoch, run_epoch)`.
    pub fn unregister_strategy_instance(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
    ) -> bool {
        let mut map = self.active_strategy_instances.borrow_mut();
        if map.get(&strategy_id).is_some_and(|inst| {
            inst.identity.owner_epoch == owner_epoch && inst.identity.run_epoch == run_epoch
        }) {
            map.remove(&strategy_id);
            true
        } else {
            false
        }
    }

    /// Returns `true` ONLY when `(strategy_id, owner_epoch, run_epoch)` matches the currently
    /// active AND unfrozen registered strategy instance (and current host `owner_epoch`).
    #[must_use]
    pub fn is_strategy_instance_active_unfrozen(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
    ) -> bool {
        if self.owner_epoch() != owner_epoch {
            return false;
        }
        self.active_strategy_instances
            .borrow()
            .get(&strategy_id)
            .is_some_and(|inst| {
                inst.identity.owner_strategy_id == strategy_id
                    && inst.identity.owner_epoch == owner_epoch
                    && inst.identity.run_epoch == run_epoch
                    && !inst.frozen.load(Ordering::Acquire)
            })
    }

    /// Emits a `SmartOrderUpdated` execution event to the owning strategy instance ONLY when:
    /// 1. `parent.owner_strategy_id` is `Some`,
    /// 2. `(owner_strategy_id, owner_epoch, run_epoch)` matches the active AND unfrozen instance,
    /// 3. `smart_orders` capability was negotiated for that instance.
    pub fn deliver_strategy_smart_order_event(&self, parent: &smart_orders::SmartOrderParent) {
        let Some(owner_sid) = parent.owner_strategy_id.as_deref() else {
            return;
        };
        if self.owner_epoch() != parent.owner_epoch {
            return;
        }
        let sid = StrategyId::from(owner_sid);
        let tx = {
            let map = self.active_strategy_instances.borrow();
            map.get(&sid)
                .filter(|inst| {
                    inst.identity.owner_strategy_id == sid
                        && inst.identity.owner_epoch == parent.owner_epoch
                        && inst.identity.run_epoch == parent.run_epoch
                        && !inst.frozen.load(Ordering::Acquire)
                        && inst.smart_orders_negotiated
                })
                .and_then(|inst| inst.exec_tx.clone())
        };
        if let Some(tx) = tx
            && let Ok(instrument_id) = parent.instrument_id.parse::<InstrumentId>()
        {
            let event = velo_command::strategy::StrategyExecutionEvent::SmartOrderUpdated(
                Box::new(velo_command::strategy::SmartOrderEvent {
                    strategy_id: sid,
                    instrument_id,
                    parent: velo_engine::smart_order_planner::parent_to_summary(parent),
                }),
            );
            let _ = tx.send(event);
        }
    }

    /// Submits a child order belonging to a strategy-owned smart order after strictly validating
    /// that `(strategy_id, owner_epoch, run_epoch)` is still active and unfrozen.
    pub(crate) fn submit_strategy_smart_order_child(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
        order: OrderAny,
        params: Option<Params>,
    ) -> Result<(), CommandError> {
        if !self.is_strategy_instance_active_unfrozen(strategy_id, owner_epoch, run_epoch) {
            return Err(CommandError::new(
                "strategy_fenced",
                format!(
                    "Strategy {strategy_id} (owner_epoch={owner_epoch}, run_epoch={run_epoch}) is frozen or inactive"
                ),
            ));
        }
        let position_id = if order.is_reduce_only() {
            let cache = self.cache.borrow();
            cache
                .positions_open(
                    None,
                    Some(&order.instrument_id()),
                    Some(&strategy_id),
                    None,
                    None,
                )
                .into_iter()
                .find(|p| !p.quantity.is_zero() && order.would_reduce_only(p.side, p.quantity))
                .map(|p| p.id)
        } else {
            None
        };
        let cid = order.client_order_id();
        self.order_instance_stamps.borrow_mut().insert(
            cid,
            crate::bridge::StrategyInstanceIdentity {
                owner_strategy_id: strategy_id,
                owner_epoch,
                run_epoch,
            },
        );
        let mut bridge =
            try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(&strategy_id.inner())
                .ok_or_else(|| {
                    CommandError::new(
                        "strategy_not_found",
                        format!("Strategy bridge {strategy_id} is not active"),
                    )
                })?;
        bridge
            .submit_smart_order_child(order, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
    }

    /// Cancels an open smart-order child (manual or strategy-owned), working even after a strategy
    /// bridge has been detached or across a daemon restart.
    pub(crate) fn cancel_order_for_smart_order(&self, order: &OrderAny) -> anyhow::Result<()> {
        let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
        if order.strategy_id() == manual_sid {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            match try_get_actor_unchecked::<VeloManualDesk>(&key) {
                Some(mut desk) => desk.cancel_manual_order(order, None).map(|_| ()),
                None => Err(anyhow::anyhow!(
                    "VeloManualDesk actor missing while canceling child {}",
                    order.client_order_id()
                )),
            }
        } else {
            let cmd = TradingCommand::CancelOrder(CancelOrder::new(
                self.trader_id,
                None,
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.venue_order_id(),
                nautilus_core::UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
                None,
                None,
            ));
            msgbus::send_trading_command(MessagingSwitchboard::exec_engine_queue_execute(), cmd);
            Ok(())
        }
    }

    /// Recovers any persisted active smart-order parents from SQLite after startup reconciliation
    /// and emergency nuke recovery complete.
    pub async fn recover_smart_orders_on_startup(&self) {
        if let Some(mgr) = self.smart_order_manager()
            && let Err(err) = mgr.recover_from_db().await
        {
            eprintln!("velod live_host: smart-order startup recovery failed closed: {err}");
        }
    }

    /// Returns a [`crate::nuke_manager::NukeManager`] handle bound to this context.
    #[must_use]
    pub fn nuke_manager(&self) -> crate::nuke_manager::NukeManager<'_> {
        crate::nuke_manager::NukeManager::new(self)
    }

    /// Returns `true` while a crash-recoverable emergency `nuke` task is actively executing.
    #[must_use]
    pub fn is_nuke_in_progress(&self) -> bool {
        self.nuke_state.is_in_progress() || self.risk_gate.is_nuke_in_progress()
    }

    /// Returns the latest structured [`velo_command::protocol::NukeReport`] if a nuke task has
    /// run or been loaded from SQLite.
    #[must_use]
    pub fn latest_nuke_report(&self) -> Option<velo_command::protocol::NukeReport> {
        self.nuke_state.latest_report()
    }

    /// Resumes any incomplete persisted nuke task on startup (or preserves a
    /// `HaltedForManualReview` latch across restarts).
    pub async fn recover_nuke_task_on_startup(&self) -> Option<velo_command::protocol::NukeReport> {
        self.nuke_manager().recover_on_startup().await
    }

    /// Returns a pure in-memory [`DbHealthSummary`] snapshot for live DB-backed environments,
    /// or `None` for in-memory environments (`paper` / `replay`).
    #[must_use]
    pub fn db_health(&self) -> Option<DbHealthSummary> {
        self.intent_db
            .as_ref()
            .map(VeloIntentDatabase::health_snapshot)
    }

    /// Dynamically creates and starts a [`crate::bridge::VeloStrategyBridge`] on this `LiveNode`
    /// via Nautilus `Controller::create_strategy(bridge, true)`.
    pub fn attach_strategy(
        &self,
        bridge: crate::bridge::VeloStrategyBridge,
    ) -> Result<(), CommandError> {
        self.controller
            .borrow_mut()
            .create_strategy(bridge, true)
            .map(|_| ())
            .map_err(|e| CommandError::new("strategy_attach_failed", e.to_string()))
    }

    /// Dynamically stops and removes a strategy from this `LiveNode` via Nautilus `Controller`.
    pub fn remove_strategy(&self, strategy_id: &StrategyId) -> Result<(), CommandError> {
        let ctrl = self.controller.borrow_mut();
        let _ = ctrl.stop_strategy(strategy_id);
        ctrl.remove_strategy(strategy_id)
            .map_err(|e| CommandError::new("strategy_detach_failed", e.to_string()))
    }

    /// Returns the `VenueExtension` for `venue` (or the primary venue).
    #[must_use]
    pub fn extension(&self, venue: Option<Venue>) -> Option<Arc<dyn VenueExtension>> {
        let v = venue.unwrap_or(self.primary_venue);
        self.extensions.get(&v).cloned()
    }

    /// Ensures `LiveNode` is in `NodeState::Running` before admitting trading commands.
    pub fn require_running(&self) -> Result<(), CommandError> {
        if !self.is_running() {
            return Err(CommandError::new(
                "execution_initializing",
                "Live trading node is still initializing and reconciling",
            ));
        }
        Ok(())
    }

    /// Returns live [`RecoveryStatus`] reflecting `LiveNode` state, `OrderGate`s, and `VeloIntentDatabase`.
    #[must_use]
    pub fn recovery_status(&self) -> RecoveryStatus {
        let state = match self.node_handle.state() {
            NodeState::Idle | NodeState::Starting => RecoveryState::Initializing,
            NodeState::Running => {
                let rec_ready = self.recovery_gate.as_ref().is_none_or(|g| g.state().ready);
                if rec_ready && !self.risk_gate.account_reconcile_blocking() {
                    RecoveryState::Ready
                } else {
                    RecoveryState::WaitingForReconciliation
                }
            }
            _ => RecoveryState::Disabled,
        };
        let execution_connected = self
            .connection_gate
            .as_ref()
            .is_some_and(|g| g.state().ready);
        let pending_count = self
            .intent_db
            .as_ref()
            .and_then(|db| db.list_order_intents().ok())
            .map_or(0, |rows| rows.len() as u32);
        let native_unconfirmed_count = self
            .intent_db
            .as_ref()
            .and_then(|db| db.pending_native_attempts().ok())
            .map_or(0, |rows| rows.len() as u32);
        let nuke_task = self
            .nuke_state
            .status_summary(self.risk_gate.settings().paused);
        RecoveryStatus {
            state,
            pending_count,
            native_unconfirmed_count,
            account_configured: self.connection_gate.is_some(),
            execution_connected,
            last_error: self.last_reconcile_error.borrow().clone().or_else(|| {
                self.smart_order_manager()
                    .and_then(|mgr| mgr.last_deferred_recovery_error())
            }),
            db: self.db_health(),
            nuke_task,
        }
    }

    /// Returns persisted pending order intents and unconfirmed `OutcomeUnknown` native attempts
    /// from `VeloIntentDatabase` (displayed by `query pending`).
    #[must_use]
    pub fn pending_orders(&self) -> PendingOrders {
        self.try_pending_orders().unwrap_or(PendingOrders {
            total: 0,
            orders: Vec::new(),
        })
    }

    /// Fallible variant of [`Self::pending_orders`] that propagates SQLite intent-journal
    /// read errors instead of silently treating an unreadable journal as empty.
    pub fn try_pending_orders(&self) -> Result<PendingOrders, String> {
        let mut orders = Vec::new();
        if let Some(db) = &self.intent_db {
            let intent_rows = db
                .list_order_intents()
                .map_err(|e| format!("Failed to read order_intents journal: {e}"))?;
            for row in intent_rows {
                orders.push(PendingOrder {
                    request_id: row.client_order_id.to_string(),
                    cloid: Some(row.cloid),
                    instrument: Some(row.instrument_id.to_string()),
                    intent: format!("{} {} {}", row.order_type, row.side, row.qty),
                });
            }
            let native_rows = db
                .pending_native_attempts()
                .map_err(|e| format!("Failed to read native_order_attempts journal: {e}"))?;
            for row in native_rows {
                orders.push(PendingOrder {
                    request_id: format!("TWAP-UNKNOWN-{}", row.sequence),
                    cloid: None,
                    instrument: Some(row.instrument_id),
                    intent: row.intent,
                });
            }
        }
        Ok(PendingOrders {
            total: orders.len() as u32,
            orders,
        })
    }

    /// Explicitly resolves an unconfirmed `OutcomeUnknown` native TWAP attempt after operator
    /// verification against venue `twapHistory`:
    ///
    /// - `Some(venue_twap_id)`: persists `venue_order_id` to SQLite, promotes the unknown
    ///   reservation into a tracked `ActiveNativeTwap::Running` entry under `venue_twap_id`, and
    ///   runs authoritative `twapHistory` + quiescent post-terminal position-sync reconciliation.
    /// - `None`: persists `"operator_confirmed_not_accepted"` to SQLite and clears the unknown
    ///   reservation.
    pub async fn resolve_unknown_native_twap(
        &self,
        attempt_seq: i64,
        twap_id: Option<u64>,
        instrument_hint: Option<&str>,
    ) -> Result<RecoveryStatus, CommandError> {
        let Some(db) = &self.intent_db else {
            return Err(CommandError::new(
                "unsupported_command",
                "Intent database is not configured in this mode",
            ));
        };
        let pending = db
            .pending_native_attempts()
            .map_err(|e| CommandError::new("journal_error", e.to_string()))?;
        let attempt = pending
            .into_iter()
            .find(|a| a.sequence == attempt_seq)
            .ok_or_else(|| {
                CommandError::new(
                    "not_found",
                    format!(
                        "No pending OutcomeUnknown native attempt found for sequence {attempt_seq}"
                    ),
                )
            })?;
        if !attempt.intent.starts_with("twap ") {
            return Err(CommandError::new(
                "invalid_input",
                format!("Pending attempt {attempt_seq} is not a native TWAP attempt"),
            ));
        }
        let cid = ClientOrderId::from(format!("TWAP-UNKNOWN-{attempt_seq}").as_str());

        match twap_id {
            Some(tid) => {
                let known_ids = db
                    .known_native_venue_order_ids()
                    .map_err(|e| CommandError::new("journal_error", e.to_string()))?;
                if known_ids.contains(&tid.to_string()) {
                    return Err(CommandError::new(
                        "invalid_input",
                        format!("Venue TWAP id {tid} is already bound to another attempt"),
                    ));
                }
                let inst = if let Ok(inst_id) = attempt.instrument_id.parse::<InstrumentId>() {
                    self.cache
                        .borrow()
                        .instrument(&inst_id)
                        .cloned()
                        .ok_or_else(|| {
                            CommandError::new(
                                "unknown_instrument",
                                format!("Instrument {inst_id} not loaded in cache"),
                            )
                        })?
                } else {
                    self.resolve_instrument(instrument_hint.unwrap_or("BTC"))?
                };
                db.resolve_native_accepted(attempt_seq, &tid.to_string())
                    .map_err(|e| CommandError::new("journal_error", e.to_string()))?;
                if let Some((owner_sid, _)) = self
                    .strategy_pending_native_twaps
                    .borrow_mut()
                    .remove(&attempt_seq)
                {
                    self.strategy_native_twaps
                        .borrow_mut()
                        .insert((owner_sid, tid), inst.id());
                }
                self.risk_gate.bind_unknown_native_twap(&cid, tid);
                self.reconcile_active_native_twaps(&inst).await;
            }
            None => {
                db.resolve_native_rejected(attempt_seq, "operator_confirmed_not_accepted")
                    .map_err(|e| CommandError::new("journal_error", e.to_string()))?;
                self.strategy_pending_native_twaps
                    .borrow_mut()
                    .remove(&attempt_seq);
                self.risk_gate.dismiss_unknown_native_twap(&cid);
            }
        }

        Ok(self.recovery_status())
    }

    /// Resolves an instrument by exact `InstrumentId` or symbol (e.g. `"BTC"` or `"BTC-USD-PERP"`).
    pub fn resolve_instrument(&self, query: &str) -> Result<InstrumentAny, CommandError> {
        let cache = self.cache.borrow();
        let trimmed = query.trim();
        if let Ok(id) = trimmed.parse::<InstrumentId>()
            && let Some(inst) = cache.instrument(&id)
        {
            return Ok(inst.clone());
        }
        let upper = trimmed.to_ascii_uppercase();
        for inst in cache.instruments(&self.primary_venue, None) {
            if inst.raw_symbol().as_str().eq_ignore_ascii_case(&upper)
                || inst.id().symbol.as_str().eq_ignore_ascii_case(&upper)
                || inst
                    .id()
                    .symbol
                    .as_str()
                    .eq_ignore_ascii_case(&format!("{upper}-USD-PERP"))
            {
                return Ok(inst.clone());
            }
        }
        Err(CommandError::new(
            "unknown_instrument",
            format!("Instrument {query:?} not found on {}", self.primary_venue),
        ))
    }

    /// Executes a manual CLI command against `LiveNode` (`VeloManualDesk`, `Cache`, `Portfolio`,
    /// `RiskAdmissionGate`, and `VenueExtension`), never holding any `RefCell` across `.await`.
    pub async fn execute_manual_command(
        &self,
        command: &CompiledCommand,
        instrument_query: Option<&str>,
    ) -> Result<CommandResult, CommandError> {
        let mut result = CommandResult {
            command: command.clone(),
            limit: None,
            quote: None,
            market_estimate: None,
            exchange: None,
        };

        match &command.action {
            Action::Use { symbol } => {
                let inst = self.resolve_instrument(symbol)?;
                result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
                return Ok(result);
            }
            Action::Halt => {
                let status = self.risk_gate.set_paused(true, Some(&self.risk_engine))?;
                if let Some(mgr) = self.smart_order_manager() {
                    mgr.on_halt();
                }
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            Action::Resume => {
                if self.is_nuke_in_progress() {
                    return Err(CommandError::new(
                        "nuke_in_progress",
                        "Cannot resume opening orders while an emergency nuke task is in progress.",
                    ));
                }
                if self.live_execution_enabled
                    && self.is_running()
                    && self.risk_gate.account_reconcile_blocking()
                {
                    let _ = self.try_reconcile_account_recovery_if_needed().await;
                }
                if self.risk_gate.restored_reconcile_required() {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        "Post-restore reconciliation has not completed; cannot resume opening orders while reconciliation is pending.",
                    ));
                }
                self.nuke_manager().record_explicit_resume().await?;
                let status = self.risk_gate.set_paused(false, Some(&self.risk_engine))?;
                self.nuke_state.sync_latched_flag(false);
                if let Some(mgr) = self.smart_order_manager() {
                    mgr.on_resume();
                    if !self.risk_gate.account_reconcile_blocking() {
                        let _ = mgr.complete_deferred_startup_recovery(self);
                    }
                }
                result.exchange = Some(ExchangeResult::RiskStatus(status));
                return Ok(result);
            }
            Action::Nuke {
                all,
                force_close_all,
            } => {
                let scope = if *all {
                    None
                } else if let Some(q) = instrument_query {
                    Some(self.resolve_instrument(q)?.id())
                } else {
                    None
                };
                let report = self
                    .nuke_manager()
                    .execute_nuke_bounded(*all, *force_close_all, scope, self.nuke_inline_wait)
                    .await?;
                result.exchange = Some(ExchangeResult::Nuke(report));
                return Ok(result);
            }
            Action::Query {
                target,
                instrument,
                order_id,
                start_ms,
                end_ms,
                page,
            } => {
                let effective_inst = instrument.as_deref().or(instrument_query);
                match target.as_str() {
                    "instrument" => {
                        let q = effective_inst.ok_or_else(|| {
                            CommandError::new(
                                "instrument_required",
                                "Select an instrument first with `use <symbol>` or run `query instruments`.",
                            )
                        })?;
                        let inst = self.resolve_instrument(q)?;
                        result.exchange =
                            Some(ExchangeResult::Instrument(instrument_to_info(&inst)));
                    }
                    "instruments" => {
                        let all: Vec<InstrumentInfo> = {
                            let cache = self.cache.borrow();
                            let mut items: Vec<InstrumentInfo> = cache
                                .instruments(&self.primary_venue, None)
                                .into_iter()
                                .map(instrument_to_info)
                                .collect();
                            items.sort_by(|a, b| a.symbol.cmp(&b.symbol));
                            items
                        };
                        let per_page = 50_u32;
                        let total = all.len();
                        let pages = (total.div_ceil(per_page as usize)).max(1) as u32;
                        let requested = page.unwrap_or(1).clamp(1, pages);
                        let start = ((requested - 1) * per_page) as usize;
                        let slice = all
                            .into_iter()
                            .skip(start)
                            .take(per_page as usize)
                            .collect();
                        result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                            page: requested,
                            page_size: per_page,
                            total: total as u32,
                            instruments: slice,
                        }));
                    }
                    "status" | "recovery" => {
                        result.exchange =
                            Some(ExchangeResult::RecoveryStatus(self.recovery_status()));
                    }
                    "risk" => {
                        result.exchange = Some(ExchangeResult::RiskStatus(self.risk_gate.status()));
                    }
                    "pending" => {
                        result.exchange =
                            Some(ExchangeResult::PendingOrders(self.pending_orders()));
                    }
                    "fills" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let fills = self.query_fills_from_cache(
                            inst.as_ref().map(Instrument::id),
                            *start_ms,
                            *end_ms,
                        );
                        result.exchange = Some(ExchangeResult::Fills(fills));
                    }
                    "history" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let history =
                            self.query_order_history_from_cache(inst.as_ref().map(Instrument::id));
                        result.exchange = Some(ExchangeResult::OrderHistory(history));
                    }
                    "quote" => {
                        let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                        let quote = self.query_quote(&inst).await?;
                        result.quote = Some(quote);
                    }
                    "balance" | "balances" => {
                        let account = self.query_account_from_cache()?;
                        result.exchange = Some(ExchangeResult::Account(account));
                    }
                    "positions" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        if let Some(ext) = self.extension(inst.as_ref().map(|i| i.id().venue)) {
                            let all_insts: Vec<InstrumentAny> = {
                                let cache = self.cache.borrow();
                                cache
                                    .instruments(&self.primary_venue, None)
                                    .into_iter()
                                    .cloned()
                                    .collect()
                            };
                            if let Ok(Ok(details)) = timeout(
                                VENUE_QUERY_TIMEOUT,
                                ext.query_position_details(inst.as_ref(), &all_insts),
                            )
                            .await
                            {
                                result.exchange = Some(ExchangeResult::PositionDetails(
                                    details
                                        .into_iter()
                                        .map(|d| PositionDetails {
                                            position: d.position,
                                            mark_price: d.mark_price,
                                            unrealized_pnl: d.unrealized_pnl,
                                            margin_used: d.margin_used,
                                            leverage: d.leverage,
                                            mode: d.mode.map(|m| match m {
                                                velo_venues::VenueMarginMode::Cross => {
                                                    MarginMode::Cross
                                                }
                                                velo_venues::VenueMarginMode::Isolated => {
                                                    MarginMode::Isolated
                                                }
                                            }),
                                        })
                                        .collect(),
                                ));
                                return Ok(result);
                            }
                        }
                        let positions =
                            self.query_positions_from_cache(inst.as_ref().map(Instrument::id));
                        result.exchange = Some(ExchangeResult::Positions(positions));
                    }
                    "orders" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let orders =
                            self.query_open_orders_from_cache(inst.as_ref().map(Instrument::id));
                        result.exchange = Some(ExchangeResult::Orders(orders));
                    }
                    "algos" => {
                        let algos = if let Some(mgr) = self.smart_order_manager() {
                            mgr.query_parents(effective_inst)?
                        } else {
                            Vec::new()
                        };
                        result.exchange = Some(ExchangeResult::SmartOrders(algos));
                    }
                    "order" => {
                        let id_str = order_id.as_deref().ok_or_else(|| {
                            CommandError::new("invalid_argument", "Order ID required")
                        })?;
                        let report = self.query_order_from_cache(id_str);
                        result.exchange = Some(ExchangeResult::OrderStatus(report));
                    }
                    "leverage" => {
                        let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                        let ext = self.require_extension(inst.id().venue)?;
                        let data = timeout(VENUE_QUERY_TIMEOUT, ext.query_active_asset_data(&inst))
                            .await
                            .map_err(|_| {
                                CommandError::new(
                                    "exchange_query_timeout",
                                    "Leverage query timed out",
                                )
                            })?
                            .map_err(venue_err_to_cmd)?;
                        result.exchange = Some(ExchangeResult::MarginSettings(MarginSettings {
                            leverage: data.leverage,
                            mode: match data.mode {
                                velo_venues::VenueMarginMode::Cross => MarginMode::Cross,
                                velo_venues::VenueMarginMode::Isolated => MarginMode::Isolated,
                            },
                        }));
                    }
                    "funding" => {
                        let inst = effective_inst
                            .map(|q| self.resolve_instrument(q))
                            .transpose()?;
                        let ext = self.require_extension(
                            inst.as_ref().map_or(self.primary_venue, |i| i.id().venue),
                        )?;
                        let rows = timeout(
                            VENUE_QUERY_TIMEOUT,
                            ext.query_funding_history(inst.as_ref(), *start_ms, *end_ms),
                        )
                        .await
                        .map_err(|_| {
                            CommandError::new("exchange_query_timeout", "Funding query timed out")
                        })?
                        .map_err(venue_err_to_cmd)?;
                        result.exchange = Some(ExchangeResult::Funding(
                            rows.into_iter()
                                .map(|r| FundingPayment {
                                    ts_ms: r.ts_ms,
                                    amount: r.amount,
                                    position_size: r.position_size,
                                    funding_rate: r.funding_rate,
                                })
                                .collect(),
                        ));
                    }
                    "twap" => {
                        let inst = self.resolve_instrument(effective_inst.unwrap_or("BTC"))?;
                        let ext = self.require_extension(inst.id().venue)?;
                        let rows =
                            timeout(VENUE_QUERY_TIMEOUT, ext.query_twap_history(&inst, None))
                                .await
                                .map_err(|_| {
                                    CommandError::new(
                                        "exchange_query_timeout",
                                        "TWAP query timed out",
                                    )
                                })?
                                .map_err(venue_err_to_cmd)?;
                        self.risk_gate.apply_native_twap_history_statuses(&rows);
                        self.prune_terminal_strategy_native_twaps(&rows);
                        if self.risk_gate.has_position_sync_targets(inst.id()) {
                            self.sync_terminal_twap_positions(&inst).await;
                        }
                        if self.live_execution_enabled
                            && self.risk_gate.restored_reconcile_required()
                        {
                            let _ = self.try_complete_restored_reconciliation().await;
                        }
                        result.exchange = Some(ExchangeResult::TwapHistory(
                            rows.into_iter()
                                .map(|r| TwapHistoryRow {
                                    twap_id: r.twap_id,
                                    instrument: r.instrument_id,
                                    side: r.side,
                                    size: r.quantity.as_decimal(),
                                    executed_size: r.executed_qty.as_decimal(),
                                    executed_notional: r.executed_notional,
                                    minutes: r.minutes,
                                    reduce_only: r.reduce_only,
                                    randomize: r.randomize,
                                    status: format!("{:?}", r.status).to_lowercase(),
                                    status_description: String::new(),
                                    ts_ms: r.ts_event.as_millis(),
                                })
                                .collect(),
                        ));
                    }
                    other => {
                        return Err(CommandError::new(
                            "unsupported_query",
                            format!("Unsupported live query target {other:?}"),
                        ));
                    }
                }
                return Ok(result);
            }
            _ => {}
        }

        // All mutating trading commands require LiveNode::Running!
        self.require_running()?;

        match &command.action {
            Action::Cancel { order_id } => {
                let ack = self.cancel_order_by_id(order_id.as_str()).await?;
                match ack {
                    ManualActionAck::Confirmed => {
                        result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                            order_id: order_id.to_string(),
                        }));
                    }
                    ManualActionAck::Rejected(reason) => {
                        return Err(CommandError::new("cancel_rejected", reason));
                    }
                }
                return Ok(result);
            }
            Action::CancelAll => {
                let inst_id = instrument_query
                    .map(|q| self.resolve_instrument(q).map(|i| i.id()))
                    .transpose()?;
                let summary = self.cancel_all(inst_id).await;
                result.exchange = Some(ExchangeResult::CancelBatch(summary));
                return Ok(result);
            }
            Action::Amend {
                order_id,
                price,
                amount,
            } => {
                self.amend_order_by_id(order_id.as_str(), price.as_ref(), amount.as_ref())
                    .await?;
                return Ok(result);
            }
            Action::Leverage { leverage, mode } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let ext = self.require_extension(inst.id().venue)?;
                let lev = std::num::NonZeroU32::new(*leverage).ok_or_else(|| {
                    CommandError::new("invalid_leverage", "Leverage must be positive")
                })?;
                let cross = !matches!(mode, Some(MarginMode::Isolated));
                ext.set_leverage(&inst, lev, cross)
                    .await
                    .map_err(venue_err_to_cmd)?;
                result.exchange =
                    Some(ExchangeResult::MarginSettingsChange(MarginSettingsChange {
                        requested: MarginSettings {
                            leverage: *leverage,
                            mode: mode.unwrap_or(MarginMode::Cross),
                        },
                        observed: None,
                    }));
                return Ok(result);
            }
            Action::Margin { mode } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let ext = self.require_extension(inst.id().venue)?;
                let current = ext
                    .query_active_asset_data(&inst)
                    .await
                    .map_err(venue_err_to_cmd)?;
                let lev = std::num::NonZeroU32::new(current.leverage)
                    .unwrap_or(std::num::NonZeroU32::MIN);
                let cross = matches!(mode, MarginMode::Cross);
                ext.set_margin_mode(&inst, lev, cross)
                    .await
                    .map_err(venue_err_to_cmd)?;
                result.exchange =
                    Some(ExchangeResult::MarginSettingsChange(MarginSettingsChange {
                        requested: MarginSettings {
                            leverage: current.leverage,
                            mode: *mode,
                        },
                        observed: None,
                    }));
                return Ok(result);
            }
            Action::IsolatedMargin { add, amount } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let ext = self.require_extension(inst.id().venue)?;
                let lit = amount
                    .literal()
                    .ok_or_else(|| CommandError::new("invalid_input", "Margin amount required"))?;
                let mut dec = Decimal::from_str_exact(lit)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
                if !*add {
                    dec = -dec.abs();
                }
                let money = nautilus_model::types::Money::from_decimal(
                    dec,
                    nautilus_model::types::Currency::USDC(),
                )
                .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
                ext.adjust_isolated_margin(&inst, money)
                    .await
                    .map_err(venue_err_to_cmd)?;
                result.exchange = Some(ExchangeResult::MarginAdjustment(MarginAdjustment {
                    change: money,
                    margin_used: None,
                }));
                return Ok(result);
            }
            Action::NativeTwap {
                side,
                amount,
                minutes,
                randomize,
            } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let lit = amount
                    .literal()
                    .ok_or_else(|| CommandError::new("invalid_input", "TWAP amount required"))?;
                let qty_dec = Decimal::from_str_exact(lit)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
                let qty = inst
                    .try_make_qty_from_decimal(qty_dec, Some(true))
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))?;
                let placed = self
                    .execute_native_twap(
                        &inst,
                        *side,
                        qty,
                        *minutes,
                        *randomize,
                        command.reduce_only,
                        None,
                    )
                    .await?;
                result.exchange = Some(ExchangeResult::TwapPlaced(placed));
                return Ok(result);
            }
            Action::CancelAlgo { parent_id } => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not active on this node",
                    )
                })?;
                let summary = mgr.cancel_parent(parent_id).await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
                return Ok(result);
            }
            Action::Chase { .. } | Action::Swarm { .. } | Action::Twap { .. } => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not active on this node",
                    )
                })?;
                let summary = mgr.submit_command(command, instrument_query).await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
                return Ok(result);
            }
            Action::CancelTwap { twap_id } => {
                let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
                let cancel = self.execute_cancel_native_twap(&inst, *twap_id).await?;
                result.exchange = Some(ExchangeResult::TwapCancel(cancel));
                return Ok(result);
            }
            Action::ResolveTwap {
                attempt_seq,
                twap_id,
            } => {
                let status = self
                    .resolve_unknown_native_twap(*attempt_seq, *twap_id, instrument_query)
                    .await?;
                result.exchange = Some(ExchangeResult::RecoveryStatus(status));
                return Ok(result);
            }
            Action::CloseAll => {
                let instrument_id = instrument_query
                    .map(|symbol| {
                        self.resolve_instrument(symbol)
                            .map(|instrument| instrument.id())
                    })
                    .transpose()?;
                let batch = self.close_all_positions(instrument_id).await?;
                result.exchange = Some(ExchangeResult::CloseBatch(batch));
                return Ok(result);
            }
            _ => {}
        }

        // Standard order submission via OrderPlanner -> RiskAdmissionGate -> VeloManualDesk!
        let inst = self.resolve_instrument(instrument_query.unwrap_or("BTC"))?;
        if self.paper_manual_quotes {
            // The permanent desk keeps its own acquisition after the IPC command
            // returns, while Nautilus shares the underlying venue subscription.
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new("internal", "VeloManualDesk strategy is not registered")
            })?;
            desk.pin_paper_quotes(inst.id());
        }
        let cached_quote = { self.cache.borrow().quote(&inst.id()).copied() };
        let quote = match cached_quote {
            Some(q) => Some(q),
            None => self.query_quote(&inst).await.ok(),
        };

        let (avail_balance, open_pos) = {
            let cache = self.cache.borrow();
            let balance = cache
                .account(&self.account_id)
                .and_then(|acc| acc.balance_free(Some(inst.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = cache
                .positions_open(None, Some(&inst.id()), None, None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                .map(|p| {
                    let side = match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    (side, p.quantity.as_decimal().abs())
                });
            (balance, pos)
        };

        let plan_ctx = PlanContext {
            trader_id: self.trader_id,
            strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
            instrument: &inst,
            quote,
            mark_price: None,
            available_quote_balance: avail_balance,
            open_position_qty: open_pos,
            ts_init: get_atomic_clock_realtime().get_time_ns(),
        };

        let planned = OrderPlanner::plan(command, &plan_ctx)?;
        match planned {
            PlannedSubmission::Single {
                order,
                params,
                risk,
            } => {
                self.admit_with_twap_reconcile(&inst, &risk, 1).await?;
                let rx = self.submit_via_manual_desk(order, params)?;
                let ack = timeout(ORDER_ACK_TIMEOUT, rx)
                    .await
                    .map_err(|_| {
                        CommandError::new(
                            "order_outcome_unknown",
                            "Order submission timed out waiting for acknowledgment",
                        )
                    })?
                    .map_err(|_| {
                        CommandError::new(
                            "order_outcome_unknown",
                            "Order acknowledgment channel closed",
                        )
                    })?;
                result.exchange = Some(ack_to_exchange_result(ack)?);
            }
            PlannedSubmission::List {
                orders,
                params,
                risk,
            } => {
                self.admit_with_twap_reconcile(&inst, &risk, orders.len())
                    .await?;
                let receivers = self.submit_list_via_manual_desk(orders, params)?;
                let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
                let acks = join_all(
                    receivers
                        .into_iter()
                        .map(|(_, rx)| async move { timeout_at(deadline, rx).await }),
                )
                .await;
                let mut reports = Vec::with_capacity(acks.len());
                for ack_res in acks {
                    let ack = ack_res
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Order list timed out waiting for acknowledgment",
                            )
                        })?
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Order list acknowledgment channel closed",
                            )
                        })?;
                    match ack {
                        ManualOrderAck::Accepted {
                            report: Some(r), ..
                        }
                        | ManualOrderAck::Filled {
                            report: Some(r), ..
                        }
                        | ManualOrderAck::Canceled {
                            report: Some(r), ..
                        } => reports.push(r),
                        ManualOrderAck::Denied { reason, .. } => {
                            return Err(denial_reason_to_cmd(&reason));
                        }
                        ManualOrderAck::Rejected { reason, .. } => {
                            return Err(CommandError::new("order_rejected", reason));
                        }
                        _ => {}
                    }
                }
                result.exchange = Some(ExchangeResult::Orders(reports));
            }
        }

        Ok(result)
    }

    fn require_extension(&self, venue: Venue) -> Result<Arc<dyn VenueExtension>, CommandError> {
        self.extensions.get(&venue).cloned().ok_or_else(|| {
            CommandError::new(
                "unsupported_venue",
                format!("No venue extension registered for {venue}"),
            )
        })
    }

    /// Reads a cached quote when present, otherwise fetches and caches a venue snapshot
    /// so `RiskEngine` and execution adapters have a reference price.
    pub async fn query_quote(&self, instrument: &InstrumentAny) -> Result<QuoteTick, CommandError> {
        if let Some(quote) = self.cache.borrow().quote(&instrument.id()).copied() {
            return Ok(quote);
        }
        let quote = self.query_venue_quote(instrument).await?;
        let _ = self.cache.borrow_mut().add_quote(quote);
        Ok(quote)
    }

    /// Requests a one-shot quote snapshot directly from the venue.
    pub async fn query_venue_quote(
        &self,
        instrument: &InstrumentAny,
    ) -> Result<QuoteTick, CommandError> {
        let ext = self.require_extension(instrument.id().venue)?;
        timeout(VENUE_QUERY_TIMEOUT, ext.query_quote(instrument))
            .await
            .map_err(|_| CommandError::new("market_data_unavailable", "Quote query timed out"))?
            .map_err(venue_err_to_cmd)
    }

    fn query_account_from_cache(&self) -> Result<AccountState, CommandError> {
        let cache = self.cache.borrow();
        let account = cache.account(&self.account_id).ok_or_else(|| {
            CommandError::new(
                "account_not_configured",
                format!("Account {} not yet registered in cache", self.account_id),
            )
        })?;
        Ok(account.last_event().unwrap_or_else(|| {
            AccountState::new(
                self.account_id,
                account.account_type(),
                account.balances().values().copied().collect(),
                vec![],
                true,
                nautilus_core::UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                account.base_currency(),
            )
        }))
    }

    fn query_positions_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<PositionStatusReport> {
        let cache = self.cache.borrow();
        let ts_now = get_atomic_clock_realtime().get_time_ns();
        cache
            .positions_open(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .map(|p| {
                PositionStatusReport::new(
                    p.account_id,
                    p.instrument_id,
                    p.side,
                    p.quantity,
                    ts_now,
                    ts_now,
                    None,
                    Some(p.id),
                    Some(p.avg_px_open),
                )
            })
            .collect()
    }

    fn query_open_orders_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<OrderStatusReport> {
        let cache = self.cache.borrow();
        cache
            .orders_open(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .filter_map(|o| order_to_status_report(&o, self.account_id))
            .collect()
    }

    fn query_order_from_cache(&self, id: &str) -> Option<OrderStatusReport> {
        let cache = self.cache.borrow();
        let cid = ClientOrderId::from(id);
        if let Some(o) = cache.order(&cid) {
            return order_to_status_report(&o, self.account_id);
        }
        let vid = VenueOrderId::from(id);
        cache
            .orders(None, None, None, None, None)
            .into_iter()
            .find(|o| o.venue_order_id() == Some(vid))
            .and_then(|o| order_to_status_report(&o, self.account_id))
    }

    fn query_order_history_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<OrderStatusReport> {
        let cache = self.cache.borrow();
        let mut out: Vec<OrderStatusReport> = cache
            .orders(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .filter_map(|o| order_to_status_report(&o, self.account_id))
            .collect();
        out.sort_by_key(|r| r.ts_last);
        out
    }

    fn query_fills_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Vec<FillReport> {
        let cache = self.cache.borrow();
        let mut fills = Vec::new();
        for order in cache.orders(None, instrument_id.as_ref(), None, None, None) {
            for event in order.events() {
                if let nautilus_model::events::OrderEventAny::Filled(filled) = event {
                    let ts_ms = filled.ts_event.as_millis();
                    if start_ms.is_some_and(|s| ts_ms < s) || end_ms.is_some_and(|e| ts_ms > e) {
                        continue;
                    }
                    let commission = filled
                        .commission
                        .unwrap_or_else(|| nautilus_model::types::Money::new(0.0, filled.currency));
                    fills.push(FillReport::new(
                        filled.account_id,
                        filled.instrument_id,
                        filled.venue_order_id,
                        filled.trade_id,
                        filled.order_side,
                        filled.last_qty,
                        filled.last_px,
                        commission,
                        filled.liquidity_side,
                        Some(filled.client_order_id),
                        None,
                        filled.ts_event,
                        filled.ts_init,
                        None,
                    ));
                }
            }
        }
        fills.sort_by_key(|f| f.ts_event);
        fills
    }

    #[expect(clippy::too_many_arguments)]
    async fn execute_native_twap(
        &self,
        inst: &InstrumentAny,
        side: OrderSide,
        qty: Quantity,
        minutes: u32,
        randomize: bool,
        reduce_only: bool,
        strategy_owner: Option<StrategyId>,
    ) -> Result<TwapPlacedResult, CommandError> {
        let ext = self.require_extension(inst.id().venue)?;
        let quote = self.query_quote(inst).await.ok();
        let ref_px = quote
            .map(|q| match side {
                OrderSide::Buy => q.ask_price,
                _ => q.bid_price,
            })
            .unwrap_or_else(|| inst.price_increment());

        // Check risk + per-leg submit rate limit BEFORE recording a native recovery
        // attempt so denied TWAPs never leave stale unconfirmed rows in `query recovery`.
        // Uses optimistic in-memory check first and only reconciles `twapHistory` on
        // demand if blocked by an active native TWAP reservation.
        let twap_cid =
            ClientOrderId::from(format!("TWAP-{}", nautilus_core::UUID4::new()).as_str());
        let proposed = crate::risk_gate::ProposedRiskOrder {
            client_order_id: twap_cid,
            instrument_id: inst.id(),
            reduce_only,
            notional: Some((qty.as_decimal() * ref_px.as_decimal()).normalize()),
        };
        self.admit_with_twap_reconcile(inst, &[proposed], 1).await?;

        // Persist native attempt before dispatch for crash recovery!
        let attempt_intent = if reduce_only {
            format!("twap {side} {qty} {minutes}m reduce")
        } else {
            format!("twap {side} {qty} {minutes}m")
        };
        let attempt_seq = match self
            .intent_db
            .as_ref()
            .map(|db| db.record_native_attempt(inst.id(), &attempt_intent))
            .transpose()
        {
            Ok(seq) => seq,
            Err(e) => {
                self.risk_gate.release(&twap_cid);
                return Err(CommandError::new("journal_error", e.to_string()));
            }
        };
        if let (Some(owner), Some(seq)) = (strategy_owner, attempt_seq) {
            self.strategy_pending_native_twaps
                .borrow_mut()
                .insert(seq, (owner, inst.id()));
        }

        match ext
            .submit_native_twap(
                inst,
                VenueTwapParams {
                    side,
                    quantity: qty,
                    minutes,
                    reduce_only,
                    randomize,
                },
            )
            .await
        {
            Ok(twap_id) => {
                if let Some(seq) = attempt_seq {
                    self.strategy_pending_native_twaps.borrow_mut().remove(&seq);
                }
                if let Some(owner) = strategy_owner {
                    self.strategy_native_twaps
                        .borrow_mut()
                        .insert((owner, twap_id), inst.id());
                }
                if !reduce_only {
                    // Conservatively reserve full opening TWAP quantity × live ref price
                    // until authoritative `twapHistory` confirms terminal status (and
                    // post-terminal venue position sync if `executed_qty > 0`).
                    self.risk_gate.bind_native_twap(
                        &twap_cid,
                        twap_id,
                        inst.id(),
                        qty.as_decimal(),
                        ref_px.as_decimal(),
                    );
                }
                if let (Some(db), Some(seq)) = (&self.intent_db, attempt_seq) {
                    let _ = db.resolve_native_accepted(seq, &twap_id.to_string());
                }
                Ok(TwapPlacedResult {
                    twap_id,
                    instrument: inst.id(),
                    side,
                    quantity: qty,
                    minutes,
                    reduce_only,
                    randomize,
                })
            }
            Err(err) => {
                if matches!(err, velo_venues::VenueError::OutcomeUnknown { .. }) {
                    if !reduce_only {
                        // Fail-closed: preserve unknown-receipt opening TWAP exposure
                        // across live calls and restarts until an operator explicitly
                        // resolves it via `resolve twap <seq> <twap-id|none>`.
                        let unknown_cid = attempt_seq
                            .map(|seq| ClientOrderId::from(format!("TWAP-UNKNOWN-{seq}").as_str()))
                            .unwrap_or(twap_cid);
                        if unknown_cid != twap_cid {
                            self.risk_gate.release(&twap_cid);
                        }
                        self.risk_gate.mark_native_twap_unknown(
                            crate::risk_gate::UnknownNativeTwapInput {
                                cid: unknown_cid,
                                attempt_seq,
                                instrument_id: inst.id(),
                                qty: Some(qty.as_decimal()),
                                fallback_ref_px: ref_px.as_decimal(),
                            },
                        );
                    }
                } else {
                    if let Some(seq) = attempt_seq {
                        self.strategy_pending_native_twaps.borrow_mut().remove(&seq);
                    }
                    self.risk_gate.release(&twap_cid);
                    if let (Some(db), Some(seq)) = (&self.intent_db, attempt_seq) {
                        let _ = db.resolve_native_rejected(seq, &err.to_string());
                    }
                }
                Err(venue_err_to_cmd(err))
            }
        }
    }

    async fn execute_cancel_native_twap(
        &self,
        inst: &InstrumentAny,
        twap_id: u64,
    ) -> Result<TwapCancelResult, CommandError> {
        let ext = self.require_extension(inst.id().venue)?;
        ext.cancel_native_twap(inst, twap_id)
            .await
            .map_err(venue_err_to_cmd)?;
        // Cancel ACK carries no cumulative executed quantity — keep full reservation
        // until authoritative `twapHistory` confirms terminal status (and post-terminal
        // venue position sync if `executed_qty > 0`).
        self.risk_gate.mark_native_twap_cancel_requested(twap_id);
        Ok(TwapCancelResult { twap_id })
    }

    /// Executes a typed TS strategy trade directly through [`OrderPlanner::plan_strategy_trade`],
    /// `RiskAdmissionGate`, and the strategy's live [`crate::bridge::VeloStrategyBridge`] (or
    /// `VenueExtension` for live native TWAP / `SmartOrderManager` for local smart orders) with
    /// zero DSL formatting or parsing.
    pub async fn execute_strategy_trade(
        &self,
        strategy_id: StrategyId,
        trade: &StrategyTrade,
        instrument: &InstrumentAny,
    ) -> Result<StrategyTradeExecution, CommandError> {
        self.execute_strategy_trade_with_epoch(strategy_id, 1, trade, instrument)
            .await
    }

    /// Epoch-tagged variant of [`Self::execute_strategy_trade`] binding host-verified
    /// `(strategy_id, owner_epoch, run_epoch)` onto strategy-owned smart orders.
    pub async fn execute_strategy_trade_with_epoch(
        &self,
        strategy_id: StrategyId,
        run_epoch: u64,
        trade: &StrategyTrade,
        instrument: &InstrumentAny,
    ) -> Result<StrategyTradeExecution, CommandError> {
        self.require_running()?;

        if let StrategyTrade::Batch { orders } = trade {
            let batch = self
                .execute_strategy_batch(strategy_id, orders, instrument)
                .await?;
            return Ok(StrategyTradeExecution {
                exchange: Some(ExchangeResult::OrderBatch(batch)),
                limit: None,
                market_estimate: None,
            });
        }

        if matches!(
            trade,
            StrategyTrade::Twap { .. } | StrategyTrade::CancelTwap { .. }
        ) && (self.paper_read_only_extension
            || !self.extensions.contains_key(&instrument.id().venue))
        {
            return Err(CommandError::new(
                "unsupported_in_mode",
                "Native venue TWAP is only supported in live mode and is unavailable in paper mode",
            ));
        }

        let needs_quote = !matches!(
            trade,
            StrategyTrade::Cancel { .. }
                | StrategyTrade::CancelAll {}
                | StrategyTrade::Amend { .. }
                | StrategyTrade::CancelTwap { .. }
                | StrategyTrade::CancelAlgo { .. }
        );
        let quote = if needs_quote {
            self.query_quote(instrument).await.ok()
        } else {
            None
        };
        let (avail_balance, open_pos, open_pos_id) = {
            let cache = self.cache.borrow();
            let balance = cache
                .account(&self.account_id)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = cache
                .positions_open(None, Some(&instrument.id()), Some(&strategy_id), None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                .map(|p| {
                    let side = match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    ((side, p.quantity.as_decimal().abs()), p.id)
                });
            match pos {
                Some((qty, pid)) => (balance, Some(qty), Some(pid)),
                None => (balance, None, None),
            }
        };

        let planned = OrderPlanner::plan_strategy_trade(
            trade,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: avail_balance,
                open_position_qty: open_pos,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            },
        )?;

        let mut result = StrategyTradeExecution::default();
        match planned {
            PlannedStrategyTrade::Cancel { client_order_id } => {
                let rx = {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    bridge
                        .cancel_strategy_order(client_order_id, None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?
                };
                match timeout(ORDER_ACK_TIMEOUT, rx).await {
                    Ok(Ok(ManualActionAck::Confirmed)) => {
                        result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                            order_id: client_order_id.to_string(),
                        }));
                    }
                    Ok(Ok(ManualActionAck::Rejected(reason))) => {
                        return Err(CommandError::new("cancel_rejected", reason));
                    }
                    _ => {
                        return Err(CommandError::new(
                            "cancel_timeout",
                            "Cancel timed out waiting for acknowledgment",
                        ));
                    }
                }
            }
            PlannedStrategyTrade::CancelAll => {
                {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    bridge
                        .cancel_all_strategy_orders(instrument.id(), None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?;
                }
                result.exchange = Some(ExchangeResult::CancelBatch(CancelBatchResult {
                    canceled: 0,
                    rejected: 0,
                    unknown: 0,
                    not_sent: 0,
                    omitted: 0,
                    items: vec![],
                }));
            }
            PlannedStrategyTrade::Amend {
                client_order_id,
                price,
                remaining_quantity,
            } => {
                let total_qty = remaining_quantity
                    .map(|remaining| {
                        let cache = self.cache.borrow();
                        let order = cache.order(&client_order_id).ok_or_else(|| {
                            CommandError::new(
                                "order_not_found",
                                format!("Order {client_order_id} not found"),
                            )
                        })?;
                        amendment_total_quantity(&order, remaining)
                    })
                    .transpose()?;
                let rx = {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    bridge
                        .modify_strategy_order(client_order_id, total_qty, price, None, None)
                        .map_err(|e| CommandError::new("modify_failed", e.to_string()))?
                };
                match timeout(ORDER_ACK_TIMEOUT, rx).await {
                    Ok(Ok(ManualActionAck::Confirmed)) => {}
                    Ok(Ok(ManualActionAck::Rejected(reason))) => {
                        return Err(CommandError::new("modify_rejected", reason));
                    }
                    _ => {
                        return Err(CommandError::new(
                            "modify_timeout",
                            "Modify timed out waiting for acknowledgment",
                        ));
                    }
                }
            }
            PlannedStrategyTrade::NativeTwap {
                side,
                quantity,
                minutes,
                randomize,
                reduce_only,
            } => {
                let placed = self
                    .execute_native_twap(
                        instrument,
                        side,
                        quantity,
                        minutes,
                        randomize,
                        reduce_only,
                        Some(strategy_id),
                    )
                    .await?;
                result.exchange = Some(ExchangeResult::TwapPlaced(placed));
            }
            PlannedStrategyTrade::CancelNativeTwap { twap_id } => {
                let cancel = self.execute_cancel_native_twap(instrument, twap_id).await?;
                result.exchange = Some(ExchangeResult::TwapCancel(cancel));
            }
            PlannedStrategyTrade::SmartOrder(plan) => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not attached to this node",
                    )
                })?;
                let summary = mgr
                    .submit_strategy_plan(strategy_id, run_epoch, *plan, quote)
                    .await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
            }
            PlannedStrategyTrade::CancelSmartOrder { parent_id } => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not attached to this node",
                    )
                })?;
                let summary = mgr
                    .cancel_strategy_parent(strategy_id, run_epoch, &parent_id)
                    .await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
            }
            PlannedStrategyTrade::Submit(sub) => match *sub {
                PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                } => {
                    self.admit_with_twap_reconcile(instrument, &risk, 1).await?;
                    let pos_id = order.is_reduce_only().then_some(open_pos_id).flatten();
                    let rx = {
                        let mut bridge =
                            try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                                &strategy_id.inner(),
                            )
                            .ok_or_else(|| {
                                CommandError::new(
                                    "strategy_not_found",
                                    "Strategy bridge is not active",
                                )
                            })?;
                        bridge
                            .submit_strategy_order(order, pos_id, None, params)
                            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?
                    };
                    let ack = timeout(ORDER_ACK_TIMEOUT, rx)
                        .await
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Strategy order timed out waiting for acknowledgment",
                            )
                        })?
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Strategy order acknowledgment channel closed",
                            )
                        })?;
                    match ack {
                        ManualOrderAck::Accepted { report, .. }
                        | ManualOrderAck::Filled { report, .. }
                        | ManualOrderAck::Canceled { report, .. } => {
                            if let Some(r) = report {
                                result.exchange = Some(ExchangeResult::Order(r));
                            }
                        }
                        ManualOrderAck::Denied { reason, .. } => {
                            return Err(denial_reason_to_cmd(&reason));
                        }
                        ManualOrderAck::Rejected { reason, .. } => {
                            return Err(CommandError::new("order_rejected", reason));
                        }
                    }
                }
                PlannedSubmission::List {
                    orders,
                    params,
                    risk,
                } => {
                    self.admit_with_twap_reconcile(instrument, &risk, orders.len())
                        .await?;
                    let pos_id = if orders.iter().all(Order::is_reduce_only) {
                        open_pos_id
                    } else {
                        None
                    };
                    let receivers = {
                        let mut bridge =
                            try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                                &strategy_id.inner(),
                            )
                            .ok_or_else(|| {
                                CommandError::new(
                                    "strategy_not_found",
                                    "Strategy bridge is not active",
                                )
                            })?;
                        bridge
                            .submit_strategy_order_list(orders, pos_id, None, params)
                            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?
                    };
                    let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
                    let acks = join_all(
                        receivers
                            .into_iter()
                            .map(|(_, rx)| async move { timeout_at(deadline, rx).await }),
                    )
                    .await;
                    let mut reports = Vec::with_capacity(acks.len());
                    for ack_res in acks {
                        let ack = ack_res
                            .map_err(|_| {
                                CommandError::new(
                                    "order_outcome_unknown",
                                    "Strategy order list timed out waiting for acknowledgment",
                                )
                            })?
                            .map_err(|_| {
                                CommandError::new(
                                    "order_outcome_unknown",
                                    "Strategy order list acknowledgment channel closed",
                                )
                            })?;
                        match ack {
                            ManualOrderAck::Accepted {
                                report: Some(r), ..
                            }
                            | ManualOrderAck::Filled {
                                report: Some(r), ..
                            }
                            | ManualOrderAck::Canceled {
                                report: Some(r), ..
                            } => reports.push(r),
                            ManualOrderAck::Denied { reason, .. } => {
                                return Err(denial_reason_to_cmd(&reason));
                            }
                            ManualOrderAck::Rejected { reason, .. } => {
                                return Err(CommandError::new("order_rejected", reason));
                            }
                            _ => {}
                        }
                    }
                    result.exchange = Some(ExchangeResult::Orders(reports));
                }
            },
        }

        Ok(result)
    }

    /// Executes a TS strategy batch order (`ctx.trade.batch`) through a live
    /// [`crate::bridge::VeloStrategyBridge`] as a single Nautilus `SubmitOrderList`.
    ///
    /// Hyperliquid packs all legs into ONE WebSocket `order` action (consuming 1 token from the
    /// 2,000 msg/min WS budget), while preserving per-order SQLite intent persistence, per-order
    /// ACK / partial rejection / denial status reporting, and `on_order_event` delivery.
    pub async fn execute_strategy_batch(
        &self,
        strategy_id: StrategyId,
        legs: &[StrategyBatchOrder],
        instrument: &InstrumentAny,
    ) -> Result<OrderBatchResult, CommandError> {
        self.require_running()?;

        let quote = self.query_quote(instrument).await.ok();
        let (avail_balance, open_pos, open_pos_id) = {
            let cache = self.cache.borrow();
            let balance = cache
                .account(&self.account_id)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = cache
                .positions_open(None, Some(&instrument.id()), Some(&strategy_id), None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                .map(|p| {
                    let side = match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    ((side, p.quantity.as_decimal().abs()), p.id)
                });
            match pos {
                Some((qty, pid)) => (balance, Some(qty), Some(pid)),
                None => (balance, None, None),
            }
        };

        let planned = OrderPlanner::plan_batch(
            legs,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: avail_balance,
                open_position_qty: open_pos,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            },
        )?;

        let PlannedSubmission::List {
            orders,
            params,
            risk,
        } = planned
        else {
            return Err(CommandError::new(
                "internal",
                "Batch planner produced unexpected single submission",
            ));
        };

        self.admit_with_twap_reconcile(instrument, &risk, orders.len())
            .await?;

        let pos_id = if orders.iter().all(Order::is_reduce_only) {
            open_pos_id
        } else {
            None
        };

        let receivers = {
            let mut bridge =
                try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(&strategy_id.inner())
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
            bridge
                .submit_strategy_order_list(orders, pos_id, None, params)
                .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?
        };

        let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
        let settled = join_all(
            receivers
                .into_iter()
                .map(|(cid, rx)| async move { (cid, timeout_at(deadline, rx).await) }),
        )
        .await;

        let mut accepted = 0usize;
        let mut filled = 0usize;
        let mut canceled = 0usize;
        let mut denied = 0usize;
        let mut rejected = 0usize;
        let mut unknown = 0usize;
        let mut items = Vec::with_capacity(settled.len());

        for (cid, ack_res) in settled {
            let cid_str = cid.to_string();
            let outcome = match ack_res {
                Ok(Ok(ManualOrderAck::Accepted { report, .. })) => {
                    let report = self.query_order_from_cache(&cid_str).or(report);
                    match report {
                        Some(r)
                            if matches!(
                                r.order_status,
                                nautilus_model::enums::OrderStatus::Canceled
                                    | nautilus_model::enums::OrderStatus::Expired
                            ) =>
                        {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(r)
                        }
                        Some(r) if r.order_status == nautilus_model::enums::OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(r)
                        }
                        Some(r) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(r)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Accepted order missing from cache",
                            ))
                        }
                    }
                }
                Ok(Ok(ManualOrderAck::Filled { report, .. })) => {
                    let report = self.query_order_from_cache(&cid_str).or(report);
                    match report {
                        Some(r) if r.order_status == nautilus_model::enums::OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(r)
                        }
                        Some(r)
                            if matches!(
                                r.order_status,
                                nautilus_model::enums::OrderStatus::Canceled
                                    | nautilus_model::enums::OrderStatus::Expired
                            ) =>
                        {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(r)
                        }
                        Some(r) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(r)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Filled order missing from cache",
                            ))
                        }
                    }
                }
                Ok(Ok(ManualOrderAck::Canceled { report, .. })) => {
                    let report = self.query_order_from_cache(&cid_str).or(report);
                    match report {
                        Some(r) => {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(r)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Canceled order missing from cache",
                            ))
                        }
                    }
                }
                Ok(Ok(ManualOrderAck::Denied { reason, .. })) => {
                    denied += 1;
                    OrderBatchOutcome::Denied(denial_reason_to_cmd(&reason))
                }
                Ok(Ok(ManualOrderAck::Rejected { reason, .. })) => {
                    rejected += 1;
                    OrderBatchOutcome::Rejected(CommandError::new("order_rejected", reason))
                }
                Ok(Err(_)) => {
                    unknown += 1;
                    OrderBatchOutcome::Unknown(CommandError::new(
                        "order_outcome_unknown",
                        "Order acknowledgment channel closed",
                    ))
                }
                Err(_) => {
                    unknown += 1;
                    OrderBatchOutcome::Unknown(CommandError::new(
                        "order_outcome_unknown",
                        "Order timed out waiting for acknowledgment",
                    ))
                }
            };
            items.push(OrderBatchItem {
                client_order_id: cid_str,
                outcome,
            });
        }

        Ok(OrderBatchResult {
            instrument: instrument.id(),
            accepted,
            filled,
            canceled,
            denied,
            rejected,
            unknown,
            orders: items,
        })
    }

    /// Resolves the manual-desk-owned open position ID when `order` is `reduce_only`.
    fn resolve_reduce_only_position_id(
        &self,
        order: &OrderAny,
    ) -> Option<nautilus_model::identifiers::PositionId> {
        if !order.is_reduce_only() {
            return None;
        }
        let manual_sid = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
        let cache = self.cache.borrow();
        cache
            .positions_open(None, Some(&order.instrument_id()), None, None, None)
            .into_iter()
            .find(|p| {
                p.strategy_id == manual_sid
                    && !p.quantity.is_zero()
                    && order.would_reduce_only(p.side, p.quantity)
            })
            .map(|p| p.id)
    }

    pub(crate) fn submit_via_manual_desk(
        &self,
        order: OrderAny,
        params: Option<Params>,
    ) -> Result<oneshot::Receiver<ManualOrderAck>, CommandError> {
        let position_id = self.resolve_reduce_only_position_id(&order);
        let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
        let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
            CommandError::new("internal", "VeloManualDesk strategy is not registered")
        })?;
        let rx = desk
            .submit_manual_order(order, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?;
        Ok(rx)
    }

    fn submit_list_via_manual_desk(
        &self,
        orders: Vec<OrderAny>,
        params: Option<Params>,
    ) -> Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>, CommandError> {
        let position_id = orders
            .first()
            .and_then(|o| self.resolve_reduce_only_position_id(o));
        let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
        let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
            CommandError::new("internal", "VeloManualDesk strategy is not registered")
        })?;
        let rxs = desk
            .submit_manual_order_list(orders, position_id, None, params)
            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?;
        Ok(rxs)
    }

    async fn cancel_order_by_id(&self, id: &str) -> Result<ManualActionAck, CommandError> {
        let order = {
            let cache = self.cache.borrow();
            let cid = ClientOrderId::from(id);
            cache
                .order(&cid)
                .map(|o| (*o).clone())
                .or_else(|| {
                    let vid = VenueOrderId::from(id);
                    cache
                        .orders_open(None, None, None, None, None)
                        .into_iter()
                        .find(|o| o.venue_order_id() == Some(vid))
                        .map(|o| (*o).clone())
                })
                .ok_or_else(|| {
                    CommandError::new("order_not_found", format!("Order {id} not found"))
                })?
        };

        let rx = {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new("internal", "VeloManualDesk strategy is not registered")
            })?;
            desk.cancel_manual_order(&order, None)
                .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?
        };

        timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("cancel_timeout", "Cancel request timed out"))?
            .map_err(|_| CommandError::new("cancel_timeout", "Cancel channel closed"))
    }

    async fn cancel_all(&self, instrument_id: Option<InstrumentId>) -> CancelBatchResult {
        // Snapshot the exact orders and keep their command IDs for denial/rejection correlation.
        let mut pending = HashMap::new();
        let mut receivers = Vec::new();
        let now = get_atomic_clock_realtime().get_time_ns();
        let cancels_by_instrument = {
            let cache = self.cache.borrow();
            let mut by_inst: HashMap<InstrumentId, Vec<CancelOrder>> = HashMap::new();
            for order in cache.orders_open(
                None,
                instrument_id.as_ref(),
                None,
                Some(&self.account_id),
                None,
            ) {
                let cid = order.client_order_id();
                let command_id = nautilus_core::UUID4::new();
                let (tx, rx) = oneshot::channel();
                pending.insert(cid, (command_id, tx));
                receivers.push((cid, rx));
                by_inst
                    .entry(order.instrument_id())
                    .or_default()
                    .push(CancelOrder::new(
                        self.trader_id,
                        None,
                        order.strategy_id(),
                        order.instrument_id(),
                        cid,
                        order.venue_order_id(),
                        command_id,
                        now,
                        None,
                        None,
                    ));
            }
            by_inst
        };
        let pending = RefCell::new(pending);
        let cache = Rc::clone(&self.cache);
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            let cid = event.client_order_id();
            let mut pending = pending.borrow_mut();
            let Some((command_id, _)) = pending.get(&cid) else {
                return;
            };
            let outcome = match event {
                OrderEventAny::CancelRejected(event) if event.causation_id == Some(*command_id) => {
                    (CancelBatchStatus::Rejected, Some(event.reason.to_string()))
                }
                OrderEventAny::CancelDenied(event) if event.causation_id == Some(*command_id) => {
                    (CancelBatchStatus::NotSent, Some(event.reason.to_string()))
                }
                OrderEventAny::Canceled(_)
                | OrderEventAny::Expired(_)
                | OrderEventAny::Filled(_)
                | OrderEventAny::Rejected(_)
                | OrderEventAny::Denied(_)
                | OrderEventAny::FillVoided(_) => {
                    // The engine applies lifecycle events before publishing them. A later
                    // cancel rejection may be discarded once the order has become terminal.
                    let cache = cache.borrow();
                    let Some(order) = cache
                        .order(&cid)
                        .filter(|order| order.last_event() == event && order.is_closed())
                    else {
                        return;
                    };
                    match event {
                        OrderEventAny::Canceled(canceled)
                            if order.status() == OrderStatus::Canceled
                                && canceled.causation_id.is_none_or(|id| id == *command_id) =>
                        {
                            (CancelBatchStatus::Canceled, None)
                        }
                        _ if order.status() == OrderStatus::Canceled => return,
                        _ => {
                            let reason = event.message().map_or_else(
                                || {
                                    format!(
                                        "Order {} before cancellation was confirmed",
                                        order.status().as_ref().to_ascii_lowercase()
                                    )
                                },
                                |reason| reason.to_string(),
                            );
                            (CancelBatchStatus::Rejected, Some(reason))
                        }
                    }
                }
                _ => return,
            };
            if let Some((_, sender)) = pending.remove(&cid) {
                let _ = sender.send(outcome);
            }
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
        let _subscription = CancelBatchSubscription(handler);
        let deadline = tokio::time::Instant::now() + CANCEL_BATCH_CONFIRM_TIMEOUT;
        for (inst_id, cancels) in cancels_by_instrument {
            for chunk in cancels.chunks(MAX_NATIVE_CANCEL_ORDERS) {
                let command = TradingCommand::CancelOrders(BatchCancelOrders::new(
                    self.trader_id,
                    None,
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    inst_id,
                    chunk.to_vec(),
                    nautilus_core::UUID4::new(),
                    now,
                    None,
                    None,
                ));
                msgbus::send_trading_command(
                    MessagingSwitchboard::exec_engine_queue_execute(),
                    command,
                );
            }
        }

        let mut result = CancelBatchResult {
            canceled: 0,
            rejected: 0,
            unknown: 0,
            not_sent: 0,
            omitted: 0,
            items: Vec::with_capacity(receivers.len()),
        };
        for (cid, receiver) in receivers {
            let (status, message) = match tokio::time::timeout_at(deadline, receiver).await {
                Ok(Ok(outcome)) => outcome,
                _ => (
                    CancelBatchStatus::Unknown,
                    Some("Cancel confirmation timed out".to_owned()),
                ),
            };
            match status {
                CancelBatchStatus::Canceled => result.canceled += 1,
                CancelBatchStatus::Rejected => result.rejected += 1,
                CancelBatchStatus::Unknown => result.unknown += 1,
                CancelBatchStatus::NotSent => result.not_sent += 1,
            }
            result.items.push(CancelBatchItem {
                order_id: cid.to_string(),
                status,
                message,
            });
        }
        result
    }

    fn prune_terminal_strategy_native_twaps(&self, rows: &[velo_venues::VenueTwapHistoryEntry]) {
        let mut tracked = self.strategy_native_twaps.borrow_mut();
        if tracked.is_empty() {
            return;
        }
        for entry in rows {
            if let Some(tid) = entry.twap_id
                && matches!(
                    entry.status,
                    velo_venues::VenueTwapStatus::Finished
                        | velo_venues::VenueTwapStatus::Terminated
                        | velo_venues::VenueTwapStatus::Stopped
                        | velo_venues::VenueTwapStatus::Error
                )
            {
                tracked.retain(|(_, tracked_id), _| *tracked_id != tid);
            }
        }
    }

    /// Cancels all open orders and active native TWAPs belonging to `strategy_id` during a
    /// strategy handover within `deadline`, and verifies zero open or `OutcomeUnknown` pending
    /// orders remain before the target may start.
    pub async fn cancel_strategy_orders_for_handover(
        &self,
        strategy_id: StrategyId,
        instrument_id: Option<InstrumentId>,
        deadline: tokio::time::Instant,
    ) -> Result<usize, CommandError> {
        let remaining_budget = |cap: Duration| -> Result<Duration, CommandError> {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(CommandError::new(
                    "handover_unresolved_orders",
                    "Handover timed out while canceling/verifying source strategy orders and native TWAPs; source strategy remains paused/frozen.",
                ));
            }
            Ok((deadline - now).min(cap))
        };
        let _ = remaining_budget(Duration::from_secs(1))?;

        // Deterministic paper-simulation fault-injection hook for handover unresolved-order tests
        // (never active in live testnet/mainnet mode because `paper_manual_quotes` is paper-only).
        let reject_paper_cancel = self.paper_manual_quotes
            && std::env::var_os("VELO_PAPER_SIM_REJECT_CANCEL")
                .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));

        // Fence and cancel any active strategy-owned smart-order parents FIRST so no background
        // smart-order timer can emit a new child order while handover drains resting orders.
        let mut canceled_count = 0usize;
        if let Some(mgr) = self.smart_order_manager() {
            canceled_count += mgr
                .cancel_strategy_parents_for_stop_or_handover(
                    strategy_id,
                    None,
                    deadline,
                    true,
                    reject_paper_cancel,
                )
                .await?;
        }

        let mut pending = HashMap::new();
        let mut receivers = Vec::new();
        let now = get_atomic_clock_realtime().get_time_ns();
        let cancels_by_instrument = {
            let cache = self.cache.borrow();
            let mut by_inst: HashMap<InstrumentId, Vec<CancelOrder>> = HashMap::new();
            for order in
                cache.orders_open(None, None, Some(&strategy_id), Some(&self.account_id), None)
            {
                let cid = order.client_order_id();
                let command_id = nautilus_core::UUID4::new();
                let (tx, rx) = oneshot::channel();
                pending.insert(cid, (command_id, tx));
                receivers.push((cid, rx));
                by_inst
                    .entry(order.instrument_id())
                    .or_default()
                    .push(CancelOrder::new(
                        self.trader_id,
                        None,
                        order.strategy_id(),
                        order.instrument_id(),
                        cid,
                        order.venue_order_id(),
                        command_id,
                        now,
                        None,
                        None,
                    ));
            }
            by_inst
        };

        let mut unresolved = Vec::new();

        if !receivers.is_empty() && !reject_paper_cancel {
            let pending = RefCell::new(pending);
            let cache = Rc::clone(&self.cache);
            let handler = TypedHandler::from(move |event: &OrderEventAny| {
                let cid = event.client_order_id();
                let mut pending = pending.borrow_mut();
                let Some((command_id, _)) = pending.get(&cid) else {
                    return;
                };
                let outcome = match event {
                    OrderEventAny::CancelRejected(event)
                        if event.causation_id == Some(*command_id) =>
                    {
                        (CancelBatchStatus::Rejected, Some(event.reason.to_string()))
                    }
                    OrderEventAny::CancelDenied(event)
                        if event.causation_id == Some(*command_id) =>
                    {
                        (CancelBatchStatus::NotSent, Some(event.reason.to_string()))
                    }
                    OrderEventAny::Canceled(_)
                    | OrderEventAny::Expired(_)
                    | OrderEventAny::Filled(_)
                    | OrderEventAny::Rejected(_)
                    | OrderEventAny::Denied(_)
                    | OrderEventAny::FillVoided(_) => {
                        let cache = cache.borrow();
                        let Some(order) = cache
                            .order(&cid)
                            .filter(|order| order.last_event() == event && order.is_closed())
                        else {
                            return;
                        };
                        match event {
                            OrderEventAny::Canceled(canceled)
                                if order.status() == OrderStatus::Canceled
                                    && canceled.causation_id.is_none_or(|id| id == *command_id) =>
                            {
                                (CancelBatchStatus::Canceled, None)
                            }
                            _ if order.status() == OrderStatus::Canceled => return,
                            _ => (CancelBatchStatus::Canceled, None),
                        }
                    }
                    _ => return,
                };
                if let Some((_, sender)) = pending.remove(&cid) {
                    let _ = sender.send(outcome);
                }
            });
            msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
            let _subscription = CancelBatchSubscription(handler);
            let cancel_deadline =
                deadline.min(tokio::time::Instant::now() + CANCEL_BATCH_CONFIRM_TIMEOUT);
            for (inst_id, cancels) in cancels_by_instrument {
                for chunk in cancels.chunks(MAX_NATIVE_CANCEL_ORDERS) {
                    let command = TradingCommand::CancelOrders(BatchCancelOrders::new(
                        self.trader_id,
                        None,
                        strategy_id,
                        inst_id,
                        chunk.to_vec(),
                        nautilus_core::UUID4::new(),
                        now,
                        None,
                        None,
                    ));
                    msgbus::send_trading_command(
                        MessagingSwitchboard::exec_engine_queue_execute(),
                        command,
                    );
                }
            }
            for (cid, receiver) in receivers {
                let (status, _) = match tokio::time::timeout_at(cancel_deadline, receiver).await {
                    Ok(Ok(outcome)) => outcome,
                    _ => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(CommandError::new(
                                "handover_unresolved_orders",
                                format!(
                                    "Handover timed out waiting for cancel confirmation on order {cid}; source strategy remains paused/frozen."
                                ),
                            ));
                        }
                        (
                            CancelBatchStatus::Unknown,
                            Some("Cancel confirmation timed out".to_owned()),
                        )
                    }
                };
                match status {
                    CancelBatchStatus::Canceled => canceled_count += 1,
                    CancelBatchStatus::Unknown
                    | CancelBatchStatus::Rejected
                    | CancelBatchStatus::NotSent => {
                        unresolved.push(cid.to_string());
                    }
                }
            }
        }

        // Re-check Nautilus Cache for any orders belonging to this strategy that are still open.
        {
            let cache = self.cache.borrow();
            for order in
                cache.orders_open(None, None, Some(&strategy_id), Some(&self.account_id), None)
            {
                let cid = order.client_order_id().to_string();
                if !unresolved.contains(&cid) {
                    unresolved.push(cid);
                }
            }
        }

        // Cancel and verify terminal status for any accepted native TWAPs owned by `strategy_id`.
        // Loop until a synchronous post-check (zero `.await` across it) confirms simultaneously
        // that `strategy_native_twaps`, `strategy_pending_native_twaps`, `intent_db`, and
        // `cache.orders_open` all have zero remaining unresolved source entries — catching any
        // concurrent `resolve twap <seq> <id>` promotion that occurred while venue RPCs awaited.
        let is_terminal = |rows: &[velo_venues::VenueTwapHistoryEntry], twap_id: u64| {
            rows.iter().any(|entry| {
                entry.twap_id == Some(twap_id)
                    && matches!(
                        entry.status,
                        velo_venues::VenueTwapStatus::Finished
                            | velo_venues::VenueTwapStatus::Terminated
                            | velo_venues::VenueTwapStatus::Stopped
                            | velo_venues::VenueTwapStatus::Error
                    )
            })
        };
        let mut attempted_twaps: std::collections::HashSet<u64> = std::collections::HashSet::new();
        loop {
            let mut twaps_by_instrument: std::collections::BTreeMap<InstrumentId, Vec<u64>> =
                std::collections::BTreeMap::new();
            for ((sid, twap_id), inst_id) in self.strategy_native_twaps.borrow().iter() {
                if *sid == strategy_id && attempted_twaps.insert(*twap_id) {
                    twaps_by_instrument
                        .entry(*inst_id)
                        .or_default()
                        .push(*twap_id);
                }
            }
            for (twap_inst_id, mut twap_ids) in twaps_by_instrument {
                twap_ids.sort_unstable();
                let inst = self.cache.borrow().instrument(&twap_inst_id).cloned();
                let ext = self.extensions.get(&twap_inst_id.venue).cloned();
                let (Some(inst), Some(ext)) = (inst, ext) else {
                    for twap_id in twap_ids {
                        let label = format!("TWAP-{twap_id}");
                        if !unresolved.contains(&label) {
                            unresolved.push(label);
                        }
                    }
                    continue;
                };

                // Pass 1: Fetch full unbounded TWAP history once for this instrument and prune any
                // already-terminal TWAPs before issuing cancellations.
                let pre_budget = remaining_budget(VENUE_QUERY_TIMEOUT)?;
                let mut active_twap_ids = Vec::new();
                match timeout(pre_budget, ext.query_twap_history(&inst, Some(usize::MAX))).await {
                    Ok(Ok(rows)) => {
                        self.risk_gate.apply_native_twap_history_statuses(&rows);
                        self.prune_terminal_strategy_native_twaps(&rows);
                        for twap_id in twap_ids {
                            if !is_terminal(&rows, twap_id) {
                                active_twap_ids.push(twap_id);
                            }
                        }
                    }
                    Ok(Err(_)) => {
                        active_twap_ids.extend(twap_ids);
                    }
                    Err(_) => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(CommandError::new(
                                "handover_unresolved_orders",
                                "Handover timed out querying native TWAP history; source strategy remains paused/frozen.",
                            ));
                        }
                        active_twap_ids.extend(twap_ids);
                    }
                }
                if active_twap_ids.is_empty() {
                    continue;
                }
                if reject_paper_cancel {
                    for twap_id in active_twap_ids {
                        let label = format!("TWAP-{twap_id}");
                        if !unresolved.contains(&label) {
                            unresolved.push(label);
                        }
                    }
                    continue;
                }

                // Pass 2: Cancel all remaining active TWAPs for this instrument concurrently under the
                // remaining handover deadline.
                let cancel_budget = remaining_budget(VENUE_QUERY_TIMEOUT)?;
                let cancel_futs = active_twap_ids.iter().map(|&twap_id| {
                    let ext = Arc::clone(&ext);
                    let inst = inst.clone();
                    async move {
                        (
                            twap_id,
                            timeout(cancel_budget, ext.cancel_native_twap(&inst, twap_id)).await,
                        )
                    }
                });
                let cancel_outcomes = futures_util::future::join_all(cancel_futs).await;
                let mut cancel_requested = Vec::new();
                let mut timed_out_ids = Vec::new();
                for (twap_id, outcome) in cancel_outcomes {
                    let twap_label = format!("TWAP-{twap_id}");
                    match outcome {
                        Ok(Ok(())) => {
                            self.risk_gate.mark_native_twap_cancel_requested(twap_id);
                            cancel_requested.push(twap_id);
                        }
                        Ok(Err(_)) => {
                            if !unresolved.contains(&twap_label) {
                                unresolved.push(twap_label);
                            }
                        }
                        Err(_) => {
                            timed_out_ids.push(twap_label.clone());
                            if !unresolved.contains(&twap_label) {
                                unresolved.push(twap_label);
                            }
                        }
                    }
                }
                if !timed_out_ids.is_empty() && tokio::time::Instant::now() >= deadline {
                    return Err(CommandError::new(
                        "handover_unresolved_orders",
                        format!(
                            "Handover timed out canceling native TWAPs [{}]; source strategy remains paused/frozen.",
                            timed_out_ids.join(", ")
                        ),
                    ));
                }

                // Pass 3: Fetch full unbounded TWAP history once for this instrument to prove
                // terminal cancellation status for every cancel-requested TWAP.
                if !cancel_requested.is_empty() {
                    let verify_budget = remaining_budget(VENUE_QUERY_TIMEOUT)?;
                    match timeout(
                        verify_budget,
                        ext.query_twap_history(&inst, Some(usize::MAX)),
                    )
                    .await
                    {
                        Ok(Ok(rows)) => {
                            self.risk_gate.apply_native_twap_history_statuses(&rows);
                            self.prune_terminal_strategy_native_twaps(&rows);
                            for twap_id in cancel_requested {
                                if is_terminal(&rows, twap_id) {
                                    canceled_count += 1;
                                } else {
                                    let label = format!("TWAP-{twap_id}");
                                    if !unresolved.contains(&label) {
                                        unresolved.push(label);
                                    }
                                }
                            }
                        }
                        Ok(Err(_)) => {
                            for twap_id in cancel_requested {
                                let label = format!("TWAP-{twap_id}");
                                if !unresolved.contains(&label) {
                                    unresolved.push(label);
                                }
                            }
                        }
                        Err(_) => {
                            if tokio::time::Instant::now() >= deadline {
                                return Err(CommandError::new(
                                    "handover_unresolved_orders",
                                    "Handover timed out verifying native TWAP cancellation; source strategy remains paused/frozen.",
                                ));
                            }
                            for twap_id in cancel_requested {
                                let label = format!("TWAP-{twap_id}");
                                if !unresolved.contains(&label) {
                                    unresolved.push(label);
                                }
                            }
                        }
                    }
                }
            }

            // Check persisted intent DB for any pending/OutcomeUnknown records (strictly fail-closed).
            // Note: `db.pending_native_attempts()` runs synchronously at the end of this call.
            if let Some(db) = &self.intent_db {
                let _ = remaining_budget(Duration::from_secs(1))?;
                collect_unresolved_intent_db_orders(
                    db,
                    &self.cache,
                    strategy_id,
                    instrument_id,
                    &mut unresolved,
                )
                .await?;
            }

            // Synchronous post-check barrier (ZERO `.await` across this block and return):
            // verify `strategy_native_twaps`, `strategy_pending_native_twaps`, and `cache`
            // simultaneously so no concurrent `resolve twap` promotion can escape handover.
            let mut remaining_accepted = Vec::new();
            let mut has_newly_promoted = false;
            for (sid, twap_id) in self.strategy_native_twaps.borrow().keys() {
                if *sid == strategy_id {
                    if !attempted_twaps.contains(twap_id) {
                        has_newly_promoted = true;
                    }
                    remaining_accepted.push(*twap_id);
                }
            }
            if has_newly_promoted && unresolved.is_empty() && tokio::time::Instant::now() < deadline
            {
                continue;
            }
            remaining_accepted.sort_unstable();
            for twap_id in remaining_accepted {
                let label = format!("TWAP-{twap_id}");
                if !unresolved.contains(&label) {
                    unresolved.push(label);
                }
            }
            let mut remaining_pending: Vec<i64> = self
                .strategy_pending_native_twaps
                .borrow()
                .iter()
                .filter_map(|(&seq, (sid, _))| (*sid == strategy_id).then_some(seq))
                .collect();
            remaining_pending.sort_unstable();
            for seq in remaining_pending {
                let label = format!("TWAP-UNKNOWN-{seq}");
                if !unresolved.contains(&label) {
                    unresolved.push(label);
                }
            }
            {
                let cache = self.cache.borrow();
                for order in
                    cache.orders_open(None, None, Some(&strategy_id), Some(&self.account_id), None)
                {
                    let cid = order.client_order_id().to_string();
                    if !unresolved.contains(&cid) {
                        unresolved.push(cid);
                    }
                }
            }
            break;
        }

        if !unresolved.is_empty() {
            return Err(CommandError::new(
                "handover_unresolved_orders",
                format!(
                    "Handover held: source strategy remains paused with unresolved orders/trades: [{}]. Inspect and resolve them before retrying.",
                    unresolved.join(", ")
                ),
            ));
        }

        let _ = remaining_budget(Duration::from_secs(1))?;
        Ok(canceled_count)
    }

    async fn amend_order_by_id(
        &self,
        id: &str,
        price_expr: Option<&velo_command::dsl::Expr>,
        amount_expr: Option<&velo_command::dsl::Expr>,
    ) -> Result<(), CommandError> {
        let (order, instrument) = {
            let cache = self.cache.borrow();
            let cid = ClientOrderId::from(id);
            let order = cache
                .order(&cid)
                .map(|o| (*o).clone())
                .or_else(|| {
                    let vid = VenueOrderId::from(id);
                    cache
                        .orders_open(None, None, None, None, None)
                        .into_iter()
                        .find(|o| o.venue_order_id() == Some(vid))
                        .map(|o| (*o).clone())
                })
                .ok_or_else(|| {
                    CommandError::new("order_not_found", format!("Order {id} not found"))
                })?;
            let inst = cache
                .instrument(&order.instrument_id())
                .cloned()
                .ok_or_else(|| {
                    CommandError::new("unknown_instrument", "Instrument not in cache")
                })?;
            (order, inst)
        };

        let new_price = price_expr
            .and_then(|e| e.literal())
            .map(|s| {
                Decimal::from_str_exact(s)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    .and_then(|d| {
                        instrument
                            .try_make_price_from_decimal(d)
                            .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    })
            })
            .transpose()?;

        let new_qty = amount_expr
            .and_then(|e| e.literal())
            .map(|s| {
                Decimal::from_str_exact(s)
                    .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    .and_then(|d| {
                        instrument
                            .try_make_qty_from_decimal(d, Some(true))
                            .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                    })
                    .and_then(|remaining| amendment_total_quantity(&order, remaining))
            })
            .transpose()?;

        let rx = {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&key).ok_or_else(|| {
                CommandError::new("internal", "VeloManualDesk strategy is not registered")
            })?;
            desk.modify_manual_order(&order, new_qty, new_price, None, None)
                .map_err(|e| CommandError::new("amend_failed", e.to_string()))?
        };

        match timeout(ORDER_ACK_TIMEOUT, rx)
            .await
            .map_err(|_| CommandError::new("amend_timeout", "Amend timed out"))?
            .map_err(|_| CommandError::new("amend_timeout", "Amend channel closed"))?
        {
            ManualActionAck::Confirmed => Ok(()),
            ManualActionAck::Rejected(reason) => Err(CommandError::new("amend_rejected", reason)),
        }
    }

    /// Shared optimistic admission across manual, native TWAP, and TS strategy single/batch paths.
    ///
    /// Performs ZERO HTTP calls on the hot path; only queries `twapHistory` on demand when an
    /// opening order is actually blocked by `max_market_exposure` AND an active native TWAP
    /// reservation (or failed startup TWAP reconciliation) exists.
    async fn admit_with_twap_reconcile(
        &self,
        inst: &InstrumentAny,
        risk: &[crate::risk_gate::ProposedRiskOrder],
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let first_attempt = {
            let cache = self.cache.borrow();
            self.risk_gate.admit_with_leg_count(&cache, risk, leg_count)
        };
        match first_attempt {
            Ok(()) => Ok(()),
            Err(err)
                if err.code == "reconciliation_required"
                    && risk.iter().any(|r| !r.reduce_only)
                    && self.live_execution_enabled =>
            {
                // Reachable on-demand account-wide recovery retry when no reconciliation sweep is
                // currently in flight; fails closed immediately if background reconciliation is
                // already running.
                let _ = self.try_reconcile_account_recovery_if_needed().await;
                let cache = self.cache.borrow();
                self.risk_gate.admit_with_leg_count(&cache, risk, leg_count)
            }
            Err(err)
                if err.code == "risk_market_limit"
                    && risk.iter().any(|r| !r.reduce_only)
                    && self.risk_gate.has_active_native_twaps(inst.id()) =>
            {
                if self.risk_gate.needs_account_twap_reconcile() {
                    // Account-wide recovery MUST be resolved by a full account-wide reconciliation
                    // before clearing the account-level block; if background reconciliation is
                    // already in flight, fail closed immediately without blocking the order path.
                    let _ = self.try_reconcile_account_recovery_if_needed().await;
                } else {
                    self.reconcile_active_native_twaps(inst).await;
                }
                let cache = self.cache.borrow();
                self.risk_gate.admit_with_leg_count(&cache, risk, leg_count)
            }
            Err(err) => Err(err),
        }
    }

    /// Attempts to complete account-wide post-restore reconciliation across all primary-venue
    /// instruments and clearinghouses (handling zero active TWAPs and missing exposure limits).
    ///
    /// Returns `true` if `restored_requires_reconcile` is now cleared (both in memory and durably
    /// in SQLite `db_meta`), or `false` if reconciliation still fails closed.
    pub async fn try_complete_restored_reconciliation(&self) -> bool {
        if !self.risk_gate.restored_reconcile_required() {
            return true;
        }
        if !self.live_execution_enabled {
            return false;
        }
        let _ = self.reconcile_account_recovery_if_needed().await;
        !self.risk_gate.restored_reconcile_required()
    }

    /// Runs a single-flight account-wide startup/restore reconciliation across all venue
    /// instruments and clearinghouses. Only clears `restored_requires_reconcile` (in memory and
    /// durably in SQLite `db_meta`) on explicit full success.
    pub async fn reconcile_account_recovery(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        self.run_account_recovery_locked().await
    }

    async fn reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let _guard = self.reconcile_lock.lock().await;
        if !self.risk_gate.restored_reconcile_required()
            && !self.risk_gate.needs_account_twap_reconcile()
        {
            return Ok(());
        }
        self.run_account_recovery_locked().await
    }

    async fn try_reconcile_account_recovery_if_needed(&self) -> Result<(), String> {
        let Ok(_guard) = self.reconcile_lock.try_lock() else {
            return Err("Account reconciliation is currently in progress".to_owned());
        };
        if !self.risk_gate.restored_reconcile_required()
            && !self.risk_gate.needs_account_twap_reconcile()
        {
            return Ok(());
        }
        self.run_account_recovery_locked().await
    }

    async fn run_account_recovery_locked(&self) -> Result<(), String> {
        if !self.live_execution_enabled {
            return Ok(());
        }
        let all_instrument_ids: Vec<InstrumentId> = {
            let cache = self.cache.borrow();
            cache
                .instruments(&self.primary_venue, None)
                .into_iter()
                .map(Instrument::id)
                .collect()
        };
        match self
            .reconcile_startup_native_twaps(&all_instrument_ids)
            .await
        {
            Ok(()) => {
                if self.risk_gate.restored_reconcile_required() {
                    if self.risk_gate.needs_account_twap_reconcile() {
                        let msg = "account TWAP reconciliation is still required".to_owned();
                        *self.last_reconcile_error.borrow_mut() = Some(msg.clone());
                        return Err(msg);
                    }
                    if let Err(err) = self.risk_gate.complete_restored_reconcile() {
                        let msg = format!("failed to clear restored_requires_reconcile: {err}");
                        eprintln!("velod live_host: {msg}");
                        *self.last_reconcile_error.borrow_mut() = Some(msg.clone());
                        return Err(msg);
                    }
                }
                self.risk_gate
                    .sync_to_risk_engine(&self.risk_engine, &all_instrument_ids);
                *self.last_reconcile_error.borrow_mut() = None;
                if !self.risk_gate.account_reconcile_blocking()
                    && let Some(mgr) = self.smart_order_manager()
                {
                    let _ = mgr.complete_deferred_startup_recovery(self);
                }
                Ok(())
            }
            Err(err) => {
                self.risk_gate
                    .sync_to_risk_engine(&self.risk_engine, &all_instrument_ids);
                *self.last_reconcile_error.borrow_mut() = Some(err.clone());
                Err(err)
            }
        }
    }

    async fn reconcile_active_native_twaps(&self, inst: &InstrumentAny) {
        if !self.live_execution_enabled || !self.risk_gate.has_active_native_twaps(inst.id()) {
            return;
        }
        let Ok(ext) = self.require_extension(inst.id().venue) else {
            return;
        };
        if let Ok(Ok(rows)) = timeout(
            VENUE_QUERY_TIMEOUT,
            ext.query_twap_history(inst, Some(usize::MAX)),
        )
        .await
        {
            self.risk_gate.apply_native_twap_history_statuses(&rows);
            self.prune_terminal_strategy_native_twaps(&rows);
            if self.risk_gate.has_position_sync_targets(inst.id()) {
                self.sync_terminal_twap_positions(inst).await;
            }
        }
    }

    /// Queries an authoritative post-terminal venue position snapshot (`clearinghouseState`)
    /// strictly AFTER capturing the exact `(target, state_version)` set awaiting position sync on
    /// `inst`, releasing ONLY those pre-captured entries whose `state_version` still matches when
    /// local `Cache` signed net position is quiescent and synced with the venue snapshot.
    async fn sync_terminal_twap_positions(&self, inst: &InstrumentAny) {
        let captured = self.risk_gate.capture_position_sync_targets(inst.id());
        if captured.is_empty() {
            return;
        }
        let Ok(ext) = self.require_extension(inst.id().venue) else {
            return;
        };
        let cache_before_signed_qty = {
            let cache = self.cache.borrow();
            self.risk_gate
                .observed_signed_position_qty(&cache, inst.id())
        };
        let Ok(Ok(details)) = timeout(
            VENUE_QUERY_TIMEOUT,
            ext.query_position_details(Some(inst), std::slice::from_ref(inst)),
        )
        .await
        else {
            return;
        };
        let venue_signed_qty: Decimal = details
            .into_iter()
            .filter(|d| d.position.instrument_id == inst.id())
            .map(|d| d.position.signed_decimal_qty)
            .fold(Decimal::ZERO, |acc, q| acc + q);
        let cache = self.cache.borrow();
        self.risk_gate.release_position_sync_targets_if_synced(
            &cache,
            inst.id(),
            cache_before_signed_qty,
            venue_signed_qty,
            &captured,
        );
    }

    /// Startup (and account-wide retry) reconciliation restoring ALL active opening native TWAPs
    /// across all venue clearinghouses (default perpetuals + HIP-3) from `twapHistory`, loading
    /// unconfirmed `OutcomeUnknown` SQLite attempts conservatively (NEVER heuristically claiming
    /// them), and verifying a complete post-`twapHistory` authoritative position snapshot across
    /// ALL supported clearinghouses BEFORE returning `Ok(())`.
    ///
    /// Returns an explicit `Err` on ANY DB read failure, missing extension, `twapHistory` timeout
    /// or error, position snapshot failure, incomplete clearinghouse coverage, or cache drift —
    /// regardless of whether `max_market_exposure` is configured.
    async fn reconcile_startup_native_twaps(
        &self,
        instrument_ids: &[InstrumentId],
    ) -> Result<(), String> {
        if !self.live_execution_enabled {
            return Ok(());
        }
        let has_exposure_limit = self.risk_gate.settings().max_market_exposure.is_some();
        let restored_required = self.risk_gate.restored_reconcile_required();
        let pending_attempts = match &self.intent_db {
            Some(db) => match db.pending_native_attempts() {
                Ok(rows) => rows,
                Err(err) => {
                    if has_exposure_limit {
                        self.risk_gate.set_twap_reconcile_required(true);
                    }
                    return Err(format!("Failed to read pending native attempts: {err}"));
                }
            },
            None => Vec::new(),
        };
        if !has_exposure_limit && pending_attempts.is_empty() && !restored_required {
            self.risk_gate.set_twap_reconcile_required(false);
            return Ok(());
        }

        // 1. Load any unconfirmed `OutcomeUnknown` opening TWAP attempts from SQLite fail-closed.
        //    These are NEVER heuristically auto-claimed from `twapHistory`; operators explicitly
        //    resolve them via `resolve twap <seq> <twap-id|none>`.
        for attempt in pending_attempts {
            if !attempt.intent.starts_with("twap ") || attempt.intent.ends_with(" reduce") {
                continue;
            }
            let Ok(inst_id) = attempt.instrument_id.parse::<InstrumentId>() else {
                continue;
            };
            let parsed_qty = parse_native_twap_intent_qty(&attempt.intent);
            let ref_px = self.resolve_twap_startup_ref_px(inst_id, None).await;
            self.risk_gate
                .mark_native_twap_unknown(crate::risk_gate::UnknownNativeTwapInput {
                    cid: ClientOrderId::from(format!("TWAP-UNKNOWN-{}", attempt.sequence).as_str()),
                    attempt_seq: Some(attempt.sequence),
                    instrument_id: inst_id,
                    qty: parsed_qty,
                    fallback_ref_px: ref_px,
                });
        }

        let instruments: Vec<InstrumentAny> = {
            let cache = self.cache.borrow();
            instrument_ids
                .iter()
                .filter_map(|id| cache.instrument(id).cloned())
                .collect()
        };

        // 2. Fetch account-wide `twapHistory` across ALL supported clearinghouses (default + HIP-3).
        let ext = match self.require_extension(self.primary_venue) {
            Ok(ext) => ext,
            Err(err) => {
                if has_exposure_limit {
                    self.risk_gate.set_twap_reconcile_required(true);
                }
                return Err(format!(
                    "Venue extension unavailable during reconciliation: {err}"
                ));
            }
        };
        let rows = match timeout(
            VENUE_QUERY_TIMEOUT,
            ext.query_all_twap_history(&instruments),
        )
        .await
        {
            Ok(Ok(rows)) => rows,
            Ok(Err(err)) => {
                if has_exposure_limit {
                    self.risk_gate.set_twap_reconcile_required(true);
                }
                return Err(format!(
                    "Venue twapHistory query failed during reconciliation: {err}"
                ));
            }
            Err(_) => {
                if has_exposure_limit {
                    self.risk_gate.set_twap_reconcile_required(true);
                }
                return Err(format!(
                    "Venue twapHistory query timed out during reconciliation (budget {}s)",
                    VENUE_QUERY_TIMEOUT.as_secs()
                ));
            }
        };

        let mut terminal_ids = std::collections::HashSet::new();
        for row in &rows {
            if let Some(twap_id) = row.twap_id
                && matches!(
                    row.status,
                    velo_venues::VenueTwapStatus::Finished
                        | velo_venues::VenueTwapStatus::Terminated
                        | velo_venues::VenueTwapStatus::Stopped
                        | velo_venues::VenueTwapStatus::Error
                )
            {
                terminal_ids.insert(twap_id);
            }
        }
        let mut restored_ids = std::collections::HashSet::new();
        let mut restored = Vec::new();
        for row in &rows {
            let Some(twap_id) = row.twap_id else {
                continue;
            };
            if row.reduce_only || terminal_ids.contains(&twap_id) || !restored_ids.insert(twap_id) {
                continue;
            }
            if matches!(
                row.status,
                velo_venues::VenueTwapStatus::Activated
                    | velo_venues::VenueTwapStatus::WaitingForTrigger
                    | velo_venues::VenueTwapStatus::Unknown
            ) {
                let ref_px = self
                    .resolve_twap_startup_ref_px(row.instrument_id, Some(row))
                    .await;
                restored.push(crate::risk_gate::RestoredNativeTwap {
                    twap_id,
                    instrument_id: row.instrument_id,
                    reserved_qty: row.quantity.as_decimal(),
                    fallback_ref_px: ref_px,
                });
            }
        }

        if !has_exposure_limit && !restored_required {
            self.risk_gate
                .complete_account_twap_reconciliation_without_limit(&restored, &rows);
            return Ok(());
        }

        // Stage active TWAPs & terminal transitions BEFORE capturing position-sync targets so
        // the post-`twapHistory` authoritative position snapshot causally covers them.
        self.risk_gate.stage_account_twap_history(&restored, &rows);

        // 3. Post-`twapHistory` authoritative position snapshot across ALL supported clearinghouses
        //    (default perpetuals + every HIP-3 dex) STRICTLY AFTER `twapHistory`!
        for _attempt in 0..2 {
            let mut captured_by_inst = HashMap::with_capacity(instruments.len());
            let mut cache_before_by_inst = HashMap::with_capacity(instruments.len());
            {
                let cache = self.cache.borrow();
                for inst in &instruments {
                    let id = inst.id();
                    captured_by_inst.insert(id, self.risk_gate.capture_position_sync_targets(id));
                    cache_before_by_inst
                        .insert(id, self.risk_gate.observed_signed_position_qty(&cache, id));
                }
            }

            let snapshot_budget = position_snapshot_timeout_for_instruments(&instruments);
            let snapshot = match timeout(
                snapshot_budget,
                ext.query_all_position_snapshots(&instruments),
            )
            .await
            {
                Ok(Ok(snapshot)) => snapshot,
                Ok(Err(err)) => {
                    if has_exposure_limit {
                        self.risk_gate.set_twap_reconcile_required(true);
                    }
                    return Err(format!(
                        "Venue position snapshot failed during reconciliation: {err}"
                    ));
                }
                Err(_) => {
                    if has_exposure_limit {
                        self.risk_gate.set_twap_reconcile_required(true);
                    }
                    return Err(format!(
                        "Venue position snapshot timed out during reconciliation (budget {}s across {} instruments)",
                        snapshot_budget.as_secs(),
                        instruments.len()
                    ));
                }
            };

            let mut venue_by_inst: HashMap<InstrumentId, (Decimal, Option<Decimal>)> =
                HashMap::new();
            for d in snapshot.positions {
                let id = d.position.instrument_id;
                let px = d
                    .mark_price
                    .map(|p| p.as_decimal())
                    .or(d.position.avg_px_open)
                    .filter(|p| *p > Decimal::ZERO);
                let entry = venue_by_inst.entry(id).or_insert((Decimal::ZERO, None));
                entry.0 += d.position.signed_decimal_qty;
                if entry.1.is_none() {
                    entry.1 = px;
                }
            }

            // Completeness check: ONLY treat an instrument as flat if its clearinghouse snapshot
            // actually succeeded (`covered_instruments.contains(&id)`), and ONLY clear the
            // account-level `twap_reconcile_required` gate if EVERY clearinghouse succeeded and
            // EVERY perpetual instrument is covered!
            let complete_coverage = snapshot.failed_clearinghouses.is_empty()
                && instruments
                    .iter()
                    .filter(|i| matches!(i, InstrumentAny::CryptoPerpetual(_)))
                    .all(|i| snapshot.covered_instruments.contains(&i.id()));

            let mut synced_captured_by_inst = HashMap::new();
            let mut position_lags = Vec::new();
            let cache = self.cache.borrow();
            for inst in &instruments {
                let id = inst.id();
                if !snapshot.covered_instruments.contains(&id) {
                    // Uncovered clearinghouse -> NEVER treat as flat or release pre-captured targets!
                    continue;
                }
                let before_qty = cache_before_by_inst
                    .get(&id)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                let (venue_qty, venue_px) = venue_by_inst
                    .get(&id)
                    .copied()
                    .unwrap_or((Decimal::ZERO, None));
                if before_qty == venue_qty || venue_qty.is_zero() {
                    if let Some(captured) = captured_by_inst.remove(&id)
                        && !captured.is_empty()
                    {
                        synced_captured_by_inst.insert(id, captured);
                    }
                } else {
                    let lag_qty = (venue_qty - before_qty).abs();
                    let fallback_ref_px = cache
                        .quote(&id)
                        .map(|q| {
                            (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
                        })
                        .or(venue_px)
                        .unwrap_or(Decimal::ONE);
                    position_lags.push(crate::risk_gate::StartupPositionLagInput {
                        instrument_id: id,
                        lag_qty,
                        fallback_ref_px,
                    });
                }
            }

            if self
                .risk_gate
                .complete_account_twap_position_reconciliation(
                    &cache,
                    &cache_before_by_inst,
                    &synced_captured_by_inst,
                    &position_lags,
                    complete_coverage,
                )
            {
                if !complete_coverage {
                    // Partial/incomplete clearinghouse coverage: keep account-level reconciliation
                    // required fail-closed while retaining any lags discovered above.
                    if has_exposure_limit {
                        self.risk_gate.set_twap_reconcile_required(true);
                    }
                    let detail = if !snapshot.failed_clearinghouses.is_empty() {
                        format!(
                            "failed {} clearinghouse(s): {}",
                            snapshot.failed_clearinghouses.len(),
                            snapshot.failed_clearinghouses.join(", ")
                        )
                    } else {
                        let uncovered = instruments
                            .iter()
                            .filter(|i| {
                                matches!(i, InstrumentAny::CryptoPerpetual(_))
                                    && !snapshot.covered_instruments.contains(&i.id())
                            })
                            .count();
                        format!("{uncovered} perpetual instrument(s) uncovered")
                    };
                    return Err(format!(
                        "Incomplete clearinghouse position snapshot coverage during reconciliation ({detail})"
                    ));
                }
                return Ok(());
            }
        }

        // If `Cache` kept drifting across both attempts, remain fail-closed until next retry.
        if has_exposure_limit {
            self.risk_gate.set_twap_reconcile_required(true);
        }
        Err("Local position cache drifted during reconciliation snapshot".to_owned())
    }

    async fn resolve_twap_startup_ref_px(
        &self,
        inst_id: InstrumentId,
        row: Option<&velo_venues::VenueTwapHistoryEntry>,
    ) -> Decimal {
        {
            let cache = self.cache.borrow();
            if let Some(q) = cache.quote(&inst_id) {
                return (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
            }
            if let Some(pos) = cache
                .positions_open(None, Some(&inst_id), None, None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                && pos.avg_px_open > Decimal::ZERO
            {
                return pos.avg_px_open;
            }
        }
        let inst_opt = self.cache.borrow().instrument(&inst_id).cloned();
        if let Some(inst) = inst_opt
            && let Ok(q) = self.query_quote(&inst).await
        {
            return (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
        }
        if let Some(r) = row
            && r.executed_qty.as_decimal() > Decimal::ZERO
            && r.executed_notional > Decimal::ZERO
        {
            return r.executed_notional / r.executed_qty.as_decimal();
        }
        Decimal::ONE
    }

    async fn close_all_positions(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Result<CloseBatchResult, CommandError> {
        let open_positions: Vec<(InstrumentAny, OrderSide, Decimal)> = {
            let cache = self.cache.borrow();
            cache
                .positions_open(None, instrument_id.as_ref(), None, None, None)
                .into_iter()
                .filter_map(|p| {
                    if p.quantity.is_zero() {
                        return None;
                    }
                    let inst = cache.instrument(&p.instrument_id)?.clone();
                    let side = match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    Some((inst, side, p.quantity.as_decimal().abs()))
                })
                .collect()
        };

        let mut items = Vec::new();
        for (inst, pos_side, size) in open_positions {
            let quote = self.query_quote(&inst).await.ok();
            let close_cmd = CompiledCommand {
                action: Action::Close { amount: None },
                instrument: Some(inst.id().to_string()),
                condition: None,
                dependencies: vec![],
                required_capabilities: vec![],
                edge: false,
                reduce_only: true,
            };
            let plan_ctx = PlanContext {
                trader_id: self.trader_id,
                strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                instrument: &inst,
                quote,
                mark_price: None,
                available_quote_balance: None,
                open_position_qty: Some((pos_side, size)),
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            };
            match OrderPlanner::plan(&close_cmd, &plan_ctx) {
                Ok(PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                }) => {
                    // Enforce the same per-leg submit rate quota as single `close` orders (while
                    // `reduce_only: true` continues to bypass pause / opening exposure limits).
                    let gate_result = {
                        let cache = self.cache.borrow();
                        self.risk_gate.admit_with_leg_count(&cache, &risk, 1)
                    };
                    if let Err(err) = gate_result {
                        items.push(velo_command::protocol::CloseBatchItem {
                            instrument: inst.id(),
                            outcome: velo_command::protocol::CloseBatchOutcome::Failed(err),
                        });
                        continue;
                    }
                    match self.submit_via_manual_desk(order, params) {
                        Ok(rx) => match timeout(ORDER_ACK_TIMEOUT, rx).await {
                            Ok(Ok(
                                ManualOrderAck::Accepted {
                                    report: Some(r), ..
                                }
                                | ManualOrderAck::Filled {
                                    report: Some(r), ..
                                }
                                | ManualOrderAck::Canceled {
                                    report: Some(r), ..
                                },
                            )) => {
                                items.push(velo_command::protocol::CloseBatchItem {
                                    instrument: inst.id(),
                                    outcome: velo_command::protocol::CloseBatchOutcome::Submitted(
                                        r,
                                    ),
                                });
                            }
                            Ok(Ok(
                                ManualOrderAck::Accepted { report: None, .. }
                                | ManualOrderAck::Filled { report: None, .. },
                            )) => {
                                items.push(velo_command::protocol::CloseBatchItem {
                                    instrument: inst.id(),
                                    outcome: velo_command::protocol::CloseBatchOutcome::Flat,
                                });
                            }
                            Ok(Ok(ManualOrderAck::Denied { reason, .. })) => {
                                items.push(velo_command::protocol::CloseBatchItem {
                                    instrument: inst.id(),
                                    outcome: velo_command::protocol::CloseBatchOutcome::Failed(
                                        denial_reason_to_cmd(&reason),
                                    ),
                                });
                            }
                            Ok(Ok(ManualOrderAck::Rejected { reason, .. })) => {
                                items.push(velo_command::protocol::CloseBatchItem {
                                    instrument: inst.id(),
                                    outcome: velo_command::protocol::CloseBatchOutcome::Failed(
                                        CommandError::new("order_rejected", reason),
                                    ),
                                });
                            }
                            _ => {
                                items.push(velo_command::protocol::CloseBatchItem {
                                    instrument: inst.id(),
                                    outcome: velo_command::protocol::CloseBatchOutcome::Unknown(
                                        CommandError::new(
                                            "order_outcome_unknown",
                                            "Close order timed out awaiting confirmation",
                                        ),
                                    ),
                                });
                            }
                        },
                        Err(e) => {
                            items.push(velo_command::protocol::CloseBatchItem {
                                instrument: inst.id(),
                                outcome: velo_command::protocol::CloseBatchOutcome::Failed(e),
                            });
                        }
                    }
                }
                Ok(_) => {
                    items.push(velo_command::protocol::CloseBatchItem {
                        instrument: inst.id(),
                        outcome: velo_command::protocol::CloseBatchOutcome::Failed(
                            CommandError::new("internal", "Unexpected close plan shape"),
                        ),
                    });
                }
                Err(e) => {
                    items.push(velo_command::protocol::CloseBatchItem {
                        instrument: inst.id(),
                        outcome: velo_command::protocol::CloseBatchOutcome::Failed(e),
                    });
                }
            }
        }

        Ok(CloseBatchResult { items, omitted: 0 })
    }
}

fn amendment_total_quantity(
    order: &OrderAny,
    remaining: Quantity,
) -> Result<Quantity, CommandError> {
    OrderPlanner::amendment_total_quantity(order, remaining)
}

fn ack_to_exchange_result(ack: ManualOrderAck) -> Result<ExchangeResult, CommandError> {
    match ack {
        ManualOrderAck::Accepted {
            report: Some(r), ..
        }
        | ManualOrderAck::Filled {
            report: Some(r), ..
        }
        | ManualOrderAck::Canceled {
            report: Some(r), ..
        } => Ok(ExchangeResult::Order(r)),
        ManualOrderAck::Accepted {
            client_order_id,
            venue_order_id,
            report: None,
        } => Ok(ExchangeResult::Cancel(CancelResult {
            order_id: format!("{client_order_id}:{venue_order_id}"),
        })),
        ManualOrderAck::Filled {
            client_order_id,
            venue_order_id,
            report: None,
        } => Ok(ExchangeResult::Cancel(CancelResult {
            order_id: format!("{client_order_id}:{venue_order_id}"),
        })),
        ManualOrderAck::Canceled {
            client_order_id,
            venue_order_id,
            report: None,
        } => Ok(ExchangeResult::Cancel(CancelResult {
            order_id: match venue_order_id {
                Some(vid) => format!("{client_order_id}:{vid}"),
                None => client_order_id.to_string(),
            },
        })),
        ManualOrderAck::Denied { reason, .. } => Err(denial_reason_to_cmd(&reason)),
        ManualOrderAck::Rejected { reason, .. } => Err(CommandError::new("order_rejected", reason)),
    }
}

pub(crate) fn denial_reason_to_cmd(reason: &str) -> CommandError {
    if reason.contains("disconnected") {
        CommandError::new("execution_disconnected", reason)
    } else if reason.contains("reconciliation") {
        CommandError::new("execution_recovering", reason)
    } else if reason.contains("paused") || reason.contains("REDUCING") {
        CommandError::new("risk_paused", reason)
    } else {
        CommandError::new("order_denied", reason)
    }
}

fn venue_err_to_cmd(err: velo_venues::VenueError) -> CommandError {
    CommandError::new(err.code(), err.to_string())
}

pub use velo_engine::backtest_strategy_core::{instrument_to_info, order_to_status_report};

/// Parses contract quantity from a persisted native TWAP intent (`"twap <SIDE> <QTY> <MIN>m[ reduce]"`).
fn parse_native_twap_intent_qty(intent: &str) -> Option<Decimal> {
    let mut parts = intent.split_whitespace();
    if parts.next()? != "twap" {
        return None;
    }
    let _side = parts.next()?;
    let qty_str = parts.next()?;
    Decimal::from_str_exact(qty_str)
        .ok()
        .filter(|q| *q > Decimal::ZERO)
}

/// Helper loading credentials for a `(venue, environment)` via [`CredentialsStore`].
pub fn load_venue_credentials(
    venue: Venue,
    environment: VenueEnvironment,
    base_dir: Option<&Path>,
) -> Result<VenueCredentials, CommandError> {
    let store = match base_dir {
        Some(dir) => CredentialsStore::with_base_dir(dir),
        None => CredentialsStore::new(),
    };
    store
        .load(venue, environment, &AccountProfile::default())
        .map_err(venue_err_to_cmd)
}

async fn collect_unresolved_intent_db_orders(
    db: &VeloIntentDatabase,
    cache: &RefCell<Cache>,
    strategy_id: StrategyId,
    instrument_id: Option<InstrumentId>,
    unresolved: &mut Vec<String>,
) -> Result<(), CommandError> {
    use nautilus_common::cache::database::CacheDatabaseAdapter as _;

    let rows = db.list_order_intents().map_err(|err| {
        CommandError::new(
            "handover_db_check_failed",
            format!(
                "Handover held: failed to read persisted order intents ({err}); source strategy remains paused."
            ),
        )
    })?;
    for row in rows {
        let cached_owner = cache
            .borrow()
            .order(&row.client_order_id)
            .map(|o| o.strategy_id());
        let blocks_handover = match cached_owner {
            Some(owner) => owner == strategy_id,
            None => {
                let matches_instrument = instrument_id.is_none_or(|inst| row.instrument_id == inst);
                let persisted = db
                    .load_order(&row.client_order_id)
                    .await
                    .map_err(|err| {
                        CommandError::new(
                            "handover_db_check_failed",
                            format!(
                                "Handover held: failed to inspect persisted intent {} ({err}); source strategy remains paused.",
                                row.client_order_id
                            ),
                        )
                    })?;
                persisted.is_some_and(|order| order.strategy_id() == strategy_id)
                    || matches_instrument
            }
        };
        if blocks_handover {
            let cid = row.client_order_id.to_string();
            if !unresolved.contains(&cid) {
                unresolved.push(cid);
            }
        }
    }
    let native_rows = db.pending_native_attempts().map_err(|err| {
        CommandError::new(
            "handover_db_check_failed",
            format!(
                "Handover held: failed to read pending native order attempts ({err}); source strategy remains paused."
            ),
        )
    })?;
    let inst_str = instrument_id.map(|id| id.to_string());
    for row in native_rows {
        if inst_str
            .as_deref()
            .is_none_or(|inst| row.instrument_id == inst)
        {
            let id = format!("TWAP-UNKNOWN-{}", row.sequence);
            if !unresolved.contains(&id) {
                unresolved.push(id);
            }
        }
    }
    Ok(())
}

/// Process-wide test serialization lock because Nautilus enforces a single `LiveNode` per process.
#[doc(hidden)]
pub static LIVE_NODE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::{runtime::Builder, task::LocalSet};

    use super::*;

    #[test]
    fn cached_instrument_query_pages_sorted_markets_and_clamps_out_of_range_page() {
        use nautilus_model::{identifiers::Symbol, types::Money};

        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let venue = Venue::from("HYPERLIQUID");
            let host = LiveNodeHost::build_paper(
                &VenueRegistry::with_defaults(),
                TraderId::from("TRADER-PAPER"),
                venue,
                Money::from("1000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let fixture = velo_replay::default_decoder_for_venue(venue).unwrap();
            let InstrumentAny::CryptoPerpetual(template) = fixture.instrument() else {
                panic!("fixture must be a perpetual");
            };
            for index in (0..51).rev() {
                let symbol = format!("PAGE{index:02}");
                let mut instrument = template.clone();
                instrument.id = InstrumentId::new(Symbol::from(symbol.as_str()), venue);
                instrument.raw_symbol = Symbol::from(symbol.as_str());
                host.ctx
                    .cache
                    .borrow_mut()
                    .add_instrument(InstrumentAny::CryptoPerpetual(instrument))
                    .unwrap();
            }

            for (expression, expected_page, expected_symbols) in [
                ("query instruments", 1, 0..50),
                ("query instruments 2", 2, 50..51),
                ("query instruments 3", 2, 50..51),
            ] {
                let command = velo_command::dsl::compile(expression).unwrap();
                let result = host
                    .ctx
                    .execute_manual_command(&command, None)
                    .await
                    .unwrap();
                let Some(ExchangeResult::Instruments(page)) = result.exchange else {
                    panic!("expected instrument page for {expression}");
                };
                assert_eq!(page.page, expected_page);
                assert_eq!(page.page_size, 50);
                assert_eq!(page.total, 51);
                let symbols: Vec<_> = page.instruments.into_iter().map(|row| row.symbol).collect();
                assert_eq!(
                    symbols,
                    expected_symbols
                        .map(|index| format!("PAGE{index:02}"))
                        .collect::<Vec<_>>()
                );
            }
        });
    }

    #[test]
    fn watcher_guard_aborts_in_flight_task_when_finish_is_cancelled() {
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let (cancel_tx, _cancel_rx) = watch::channel(false);
            let (started_tx, started_rx) = oneshot::channel::<()>();
            let (release_tx, release_rx) = oneshot::channel::<()>();
            let retained = Rc::new(());
            let weak_retained = Rc::downgrade(&retained);
            let opened_gate = Arc::new(AtomicBool::new(false));
            let opened_gate_task = Arc::clone(&opened_gate);

            let mut guard = WatcherGuard::new(tokio::task::spawn_local(async move {
                let _hold = retained;
                let _ = started_tx.send(());
                // Deliberately ignore `_cancel_rx` to model a blocked `.await` inside the watcher.
                let _ = release_rx.await;
                opened_gate_task.store(true, Ordering::SeqCst);
            }));

            started_rx.await.unwrap();

            // Start awaiting `guard.finish(...)`, then cancel it while suspended on the task join.
            {
                let mut finish_fut = Box::pin(guard.finish(&cancel_tx));
                tokio::select! {
                    biased;
                    () = &mut finish_fut => panic!("watcher should still be blocked in flight"),
                    () = tokio::time::sleep(Duration::from_millis(10)) => {}
                }
            }
            drop(guard);

            // Release the blocked channel and yield so an unaborted task would run to completion.
            let _ = release_tx.send(());
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }

            assert!(
                weak_retained.upgrade().is_none(),
                "aborted watcher task must drop retained handles"
            );
            assert!(
                !opened_gate.load(Ordering::SeqCst),
                "aborted watcher task must never run post-reconciliation gate opening"
            );
        }));
    }

    #[test]
    fn handover_intent_db_check_fails_closed_for_cache_absent_intents() {
        use nautilus_common::cache::database::CacheDatabaseAdapter as _;
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            orders::MarketOrder,
            types::Quantity,
        };

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("intents.sqlite");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();
        let inst_btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let inst_eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let strat_a = StrategyId::from("VELO-STRAT-A");
        let strat_b = StrategyId::from("VELO-STRAT-B");

        let cid_a = ClientOrderId::from("O-UNRECONCILED-A");
        let order_a = OrderAny::Market(MarketOrder::new(
            TraderId::from("TRADER-001"),
            strat_a,
            inst_btc,
            cid_a,
            OrderSide::Buy,
            Quantity::from("0.01"),
            TimeInForce::Ioc,
            nautilus_core::UUID4::new(),
            UnixNanos::from(1),
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ));
        let cid_eth = ClientOrderId::from("O-OTHER-INST");
        let order_eth = OrderAny::Market(MarketOrder::new(
            TraderId::from("TRADER-001"),
            strat_b,
            inst_eth,
            cid_eth,
            OrderSide::Buy,
            Quantity::from("0.1"),
            TimeInForce::Ioc,
            nautilus_core::UUID4::new(),
            UnixNanos::from(2),
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ));
        db.add_order(&order_a, None).unwrap();
        db.add_order(&order_eth, None).unwrap();
        let seq = db.record_native_attempt(inst_btc, "twap buy 0.1").unwrap();
        db.flush_writes().unwrap();

        // Empty Cache simulates persisted pre-submission intents absent from in-memory Cache.
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let cache = RefCell::new(Cache::default());
        let mut unresolved = Vec::new();
        rt.block_on(collect_unresolved_intent_db_orders(
            &db,
            &cache,
            strat_a,
            Some(inst_btc),
            &mut unresolved,
        ))
        .unwrap();
        assert!(
            unresolved.contains(&cid_a.to_string()),
            "cache-absent intent for strat_a/BTC must block handover: {unresolved:?}"
        );
        assert!(
            unresolved.contains(&format!("TWAP-UNKNOWN-{seq}")),
            "pending native attempt on BTC must block handover: {unresolved:?}"
        );
        assert!(
            !unresolved.contains(&cid_eth.to_string()),
            "unrelated ETH intent for strat_b should not block BTC strat_a: {unresolved:?}"
        );

        // Even when strat_b hands over on BTC, the cache-absent BTC intent fails closed!
        let mut unresolved_b = Vec::new();
        rt.block_on(collect_unresolved_intent_db_orders(
            &db,
            &cache,
            strat_b,
            Some(inst_btc),
            &mut unresolved_b,
        ))
        .unwrap();
        assert!(
            unresolved_b.contains(&cid_a.to_string()),
            "cache-absent intent on target instrument must fail closed: {unresolved_b:?}"
        );
    }

    #[test]
    fn handover_cancels_or_holds_accepted_strategy_native_twap_with_empty_order_cache() {
        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Mutex as StdMutex;

        use nautilus_model::{
            enums::OrderSide,
            types::{Currency, Money, Quantity},
        };
        use velo_venues::{
            VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
            VenueTwapParams, VenueTwapStatus,
        };

        #[derive(Debug)]
        struct MockTwapExtension {
            venue: Venue,
            allow_cancel: AtomicBool,
            status: StdMutex<VenueTwapStatus>,
            canceled_ids: StdMutex<Vec<u64>>,
        }

        #[async_trait::async_trait]
        impl VenueExtension for MockTwapExtension {
            fn venue(&self) -> Venue {
                self.venue
            }

            async fn submit_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _params: VenueTwapParams,
            ) -> VenueResult<u64> {
                *self.status.lock().unwrap() = VenueTwapStatus::Activated;
                Ok(4242)
            }

            async fn cancel_native_twap(
                &self,
                _instrument: &InstrumentAny,
                twap_id: u64,
            ) -> VenueResult<()> {
                if !self.allow_cancel.load(Ordering::Acquire) {
                    return Err(VenueError::rejected(
                        "cancel_failed",
                        "simulated venue cancel failure",
                    ));
                }
                self.canceled_ids.lock().unwrap().push(twap_id);
                *self.status.lock().unwrap() = VenueTwapStatus::Terminated;
                Ok(())
            }

            async fn query_twap_history(
                &self,
                instrument: &InstrumentAny,
                _limit: Option<usize>,
            ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
                Ok(vec![VenueTwapHistoryEntry {
                    twap_id: Some(4242),
                    instrument_id: instrument.id(),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.01"),
                    executed_qty: Quantity::from("0"),
                    executed_notional: Decimal::ZERO,
                    minutes: 10,
                    reduce_only: false,
                    randomize: false,
                    status: *self.status.lock().unwrap(),
                    ts_created: UnixNanos::from(1),
                    ts_event: UnixNanos::from(2),
                }])
            }
        }

        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();

        rt.block_on(local.run_until(async {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = LiveNodeHost::build_paper(
                &registry,
                TraderId::from("TRADER-TWAP-HO"),
                venue,
                Money::new(10_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("twap_handover.sqlite");
            let account_id = host.ctx.account_id;
            let mock_ext = Arc::new(MockTwapExtension {
                venue,
                allow_cancel: AtomicBool::new(false),
                status: StdMutex::new(VenueTwapStatus::Activated),
                canceled_ids: StdMutex::new(Vec::new()),
            });
            let mock_ext_ref = Arc::clone(&mock_ext);

            host.run_hosted(move |mut ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                ctx.intent_db = Some(VeloIntentDatabase::open(&db_path, account_id)?);
                ctx.extensions.insert(venue, mock_ext_ref.clone());
                let inst = ctx.resolve_instrument("btc").unwrap();
                let strat_a = StrategyId::from("VELO-STRAT-TWAP-SRC");

                // Submit accepted native TWAP via the typed strategy execution path.
                let trade = StrategyTrade::Twap {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    minutes: 10,
                    randomize: false,
                    reduce_only: false,
                };
                let res = ctx
                    .execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap();
                assert!(matches!(
                    res.exchange,
                    Some(ExchangeResult::TwapPlaced(ref placed)) if placed.twap_id == 4242
                ));
                // Standard order cache and `pending_native_attempts` are both empty!
                assert!(
                    ctx.cache
                        .borrow()
                        .orders_open(None, None, None, None, None)
                        .is_empty()
                );
                assert!(
                    ctx.intent_db
                        .as_ref()
                        .unwrap()
                        .pending_native_attempts()
                        .unwrap()
                        .is_empty()
                );

                // 1. When TWAP cancel cannot succeed, handover MUST hold with `TWAP-4242`!
                let held_err = ctx
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst.id()),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(held_err.code, "handover_unresolved_orders");
                assert!(
                    held_err.message.contains("TWAP-4242"),
                    "{}",
                    held_err.message
                );

                // 2. Once venue cancels and `twapHistory` confirms `Terminated`, handover succeeds!
                mock_ext_ref.allow_cancel.store(true, Ordering::Release);
                let canceled = ctx
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst.id()),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
                    .unwrap();
                assert_eq!(canceled, 1);
                assert_eq!(*mock_ext_ref.canceled_ids.lock().unwrap(), vec![4242]);
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn handover_tracks_strategy_native_twap_across_outcome_unknown_and_resolve_twap() {
        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Mutex as StdMutex;

        use nautilus_model::{
            enums::OrderSide,
            types::{Currency, Money, Quantity},
        };
        use velo_venues::{
            VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
            VenueTwapParams, VenueTwapStatus,
        };

        #[derive(Debug)]
        struct UnknownThenRecoverTwapExt {
            venue: Venue,
            allow_cancel: AtomicBool,
            status: StdMutex<VenueTwapStatus>,
        }

        #[async_trait::async_trait]
        impl VenueExtension for UnknownThenRecoverTwapExt {
            fn venue(&self) -> Venue {
                self.venue
            }

            async fn submit_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _params: VenueTwapParams,
            ) -> VenueResult<u64> {
                Err(VenueError::outcome_unknown(
                    "twap_submit_unknown",
                    "simulated network drop after submit",
                ))
            }

            async fn cancel_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _twap_id: u64,
            ) -> VenueResult<()> {
                if !self.allow_cancel.load(Ordering::Acquire) {
                    return Err(VenueError::rejected("cancel_failed", "still active"));
                }
                *self.status.lock().unwrap() = VenueTwapStatus::Terminated;
                Ok(())
            }

            async fn query_twap_history(
                &self,
                instrument: &InstrumentAny,
                _limit: Option<usize>,
            ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
                Ok(vec![VenueTwapHistoryEntry {
                    twap_id: Some(7777),
                    instrument_id: instrument.id(),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.01"),
                    executed_qty: Quantity::from("0"),
                    executed_notional: Decimal::ZERO,
                    minutes: 10,
                    reduce_only: false,
                    randomize: false,
                    status: *self.status.lock().unwrap(),
                    ts_created: UnixNanos::from(1),
                    ts_event: UnixNanos::from(2),
                }])
            }
        }

        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = LiveNodeHost::build_paper(
                &registry,
                TraderId::from("TRADER-TWAP-UNK"),
                venue,
                Money::new(10_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("twap_unknown_resolve.sqlite");
            let account_id = host.ctx.account_id;
            let mock_ext = Arc::new(UnknownThenRecoverTwapExt {
                venue,
                allow_cancel: AtomicBool::new(false),
                status: StdMutex::new(VenueTwapStatus::Activated),
            });

            host.run_hosted(move |mut ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                ctx.intent_db = Some(VeloIntentDatabase::open(&db_path, account_id)?);
                ctx.extensions.insert(venue, mock_ext.clone());
                let inst = ctx.resolve_instrument("btc").unwrap();
                let strat_a = StrategyId::from("VELO-STRAT-UNK-TWAP");

                // 1. Strategy submits native TWAP and gets `OutcomeUnknown`.
                let trade = StrategyTrade::Twap {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    minutes: 10,
                    randomize: false,
                    reduce_only: false,
                };
                let submit_err = ctx
                    .execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap_err();
                assert_eq!(submit_err.code, "twap_submit_unknown");

                let pending = ctx
                    .intent_db
                    .as_ref()
                    .unwrap()
                    .pending_native_attempts()
                    .unwrap();
                assert_eq!(pending.len(), 1);
                let seq = pending[0].sequence;

                // 2. Operator resolves the unknown attempt as accepted venue TWAP ID 7777.
                ctx.resolve_unknown_native_twap(seq, Some(7777), Some("btc"))
                    .await
                    .unwrap();
                assert!(
                    ctx.intent_db
                        .as_ref()
                        .unwrap()
                        .pending_native_attempts()
                        .unwrap()
                        .is_empty(),
                    "resolved row drops out of pending_native_attempts"
                );
                assert!(
                    ctx.cache
                        .borrow()
                        .orders_open(None, None, None, None, None)
                        .is_empty(),
                    "standard order cache is empty"
                );

                // 3. Handover MUST still track recovered TWAP 7777 and hold while cancel fails!
                let held = ctx
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst.id()),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(held.code, "handover_unresolved_orders");
                assert!(held.message.contains("TWAP-7777"), "{}", held.message);

                // 4. Once cancel succeeds and history confirms Terminated, handover completes!
                mock_ext.allow_cancel.store(true, Ordering::Release);
                let canceled = ctx
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst.id()),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
                    .unwrap();
                assert_eq!(canceled, 1);
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn handover_sees_terminal_twap_beyond_default_50_row_history_limit() {
        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::atomic::AtomicUsize;

        use nautilus_model::{
            enums::OrderSide,
            types::{Currency, Money, Quantity},
        };
        use velo_venues::{
            VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
            VenueTwapParams, VenueTwapStatus,
        };

        #[derive(Debug)]
        struct DeepHistoryTwapExt {
            venue: Venue,
            cancel_calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl VenueExtension for DeepHistoryTwapExt {
            fn venue(&self) -> Venue {
                self.venue
            }

            async fn submit_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _params: VenueTwapParams,
            ) -> VenueResult<u64> {
                Ok(1001)
            }

            async fn cancel_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _twap_id: u64,
            ) -> VenueResult<()> {
                self.cancel_calls.fetch_add(1, Ordering::Relaxed);
                Err(VenueError::rejected(
                    "twap_already_finished",
                    "cannot cancel terminal TWAP",
                ))
            }

            async fn query_twap_history(
                &self,
                instrument: &InstrumentAny,
                limit: Option<usize>,
            ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
                // Mirror Hyperliquid's `limit.or(Some(50))` truncation with 60 newer rows ahead of 1001.
                let mut rows = Vec::with_capacity(61);
                for idx in 0..60u64 {
                    rows.push(VenueTwapHistoryEntry {
                        twap_id: Some(2000 + idx),
                        instrument_id: instrument.id(),
                        side: OrderSide::Buy,
                        quantity: Quantity::from("0.01"),
                        executed_qty: Quantity::from("0.01"),
                        executed_notional: Decimal::ZERO,
                        minutes: 5,
                        reduce_only: false,
                        randomize: false,
                        status: VenueTwapStatus::Finished,
                        ts_created: UnixNanos::from(1000 + idx),
                        ts_event: UnixNanos::from(2000 + idx),
                    });
                }
                rows.push(VenueTwapHistoryEntry {
                    twap_id: Some(1001),
                    instrument_id: instrument.id(),
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.01"),
                    executed_qty: Quantity::from("0.01"),
                    executed_notional: Decimal::ZERO,
                    minutes: 5,
                    reduce_only: false,
                    randomize: false,
                    status: VenueTwapStatus::Finished,
                    ts_created: UnixNanos::from(10),
                    ts_event: UnixNanos::from(20),
                });
                if let Some(cap) = limit.or(Some(50)) {
                    rows.truncate(cap);
                }
                Ok(rows)
            }
        }

        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = LiveNodeHost::build_paper(
                &registry,
                TraderId::from("TRADER-TWAP-DEEP"),
                venue,
                Money::new(10_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let mock_ext = Arc::new(DeepHistoryTwapExt {
                venue,
                cancel_calls: AtomicUsize::new(0),
            });

            host.run_hosted(move |mut ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                ctx.extensions.insert(venue, mock_ext.clone());
                let inst = ctx.resolve_instrument("btc").unwrap();
                let strat_a = StrategyId::from("VELO-STRAT-OLD-TWAP");

                let trade = StrategyTrade::Twap {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                };
                ctx.execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap();

                // Even though 1001 sits at row index 60 (outside the default 50-row window) and
                // cancel_native_twap rejects, handover queries unbounded history (`Some(usize::MAX)`),
                // sees Finished, prunes 1001, skips cancel, and completes cleanly!
                let canceled = ctx
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst.id()),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
                    .unwrap();
                assert_eq!(canceled, 0);
                assert_eq!(mock_ext.cancel_calls.load(Ordering::Relaxed), 0);
                assert!(ctx.strategy_native_twaps.borrow().is_empty());
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn handover_cancels_multiple_slow_twaps_concurrently_within_budget() {
        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::{
            Mutex as StdMutex,
            atomic::{AtomicU64, AtomicUsize},
        };

        use nautilus_model::{
            enums::OrderSide,
            types::{Currency, Money, Quantity},
        };
        use velo_venues::{
            VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry, VenueTwapParams,
            VenueTwapStatus,
        };

        #[derive(Debug)]
        struct SlowMultiTwapExt {
            venue: Venue,
            next_id: AtomicU64,
            cancel_delay: Duration,
            history_calls: AtomicUsize,
            statuses: StdMutex<HashMap<u64, VenueTwapStatus>>,
        }

        #[async_trait::async_trait]
        impl VenueExtension for SlowMultiTwapExt {
            fn venue(&self) -> Venue {
                self.venue
            }

            async fn submit_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _params: VenueTwapParams,
            ) -> VenueResult<u64> {
                let id = self.next_id.fetch_add(1, Ordering::Relaxed);
                self.statuses
                    .lock()
                    .unwrap()
                    .insert(id, VenueTwapStatus::Activated);
                Ok(id)
            }

            async fn cancel_native_twap(
                &self,
                _instrument: &InstrumentAny,
                twap_id: u64,
            ) -> VenueResult<()> {
                tokio::time::sleep(self.cancel_delay).await;
                self.statuses
                    .lock()
                    .unwrap()
                    .insert(twap_id, VenueTwapStatus::Terminated);
                Ok(())
            }

            async fn query_twap_history(
                &self,
                instrument: &InstrumentAny,
                _limit: Option<usize>,
            ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
                self.history_calls.fetch_add(1, Ordering::Relaxed);
                let rows = self
                    .statuses
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(&twap_id, &status)| VenueTwapHistoryEntry {
                        twap_id: Some(twap_id),
                        instrument_id: instrument.id(),
                        side: OrderSide::Buy,
                        quantity: Quantity::from("0.01"),
                        executed_qty: Quantity::from("0"),
                        executed_notional: Decimal::ZERO,
                        minutes: 5,
                        reduce_only: false,
                        randomize: false,
                        status,
                        ts_created: UnixNanos::from(1),
                        ts_event: UnixNanos::from(2),
                    })
                    .collect();
                Ok(rows)
            }
        }

        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = LiveNodeHost::build_paper(
                &registry,
                TraderId::from("TRADER-TWAP-CONC"),
                venue,
                Money::new(10_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let mock_ext = Arc::new(SlowMultiTwapExt {
                venue,
                next_id: AtomicU64::new(8001),
                cancel_delay: Duration::from_millis(250),
                history_calls: AtomicUsize::new(0),
                statuses: StdMutex::new(HashMap::new()),
            });

            host.run_hosted(move |mut ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                ctx.extensions.insert(venue, mock_ext.clone());
                let inst = ctx.resolve_instrument("btc").unwrap();
                let strat_a = StrategyId::from("VELO-STRAT-MULTI-TWAP");

                let trade = StrategyTrade::Twap {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                };
                ctx.execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap();
                ctx.execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap();

                // 2 cancels x 250ms = 500ms sequential, ~250ms concurrent.
                // Tight 450ms deadline proves concurrent `join_all` cancellation AND batched
                // per-instrument history lookup (1 before + 1 after = 2 calls, not 4!).
                let started = tokio::time::Instant::now();
                let canceled = ctx
                    .cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst.id()),
                        started + Duration::from_millis(450),
                    )
                    .await
                    .unwrap();
                assert_eq!(canceled, 2);
                assert_eq!(mock_ext.history_calls.load(Ordering::Relaxed), 2);
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn handover_catches_native_twap_resolved_during_in_flight_handover() {
        use std::sync::{Mutex as StdMutex, atomic::AtomicUsize};

        use nautilus_model::{
            enums::OrderSide,
            types::{Currency, Money, Quantity},
        };
        use velo_venues::{
            VenueError, VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry,
            VenueTwapParams, VenueTwapStatus,
        };

        #[derive(Debug)]
        struct ConcurrentResolveTwapExt {
            venue: Venue,
            submit_count: AtomicUsize,
            allow_cancel_b: AtomicBool,
            cancel_a_entered: Arc<tokio::sync::Notify>,
            cancel_a_release: Arc<tokio::sync::Notify>,
            statuses: StdMutex<HashMap<u64, VenueTwapStatus>>,
            canceled_ids: StdMutex<Vec<u64>>,
        }

        #[async_trait::async_trait]
        impl VenueExtension for ConcurrentResolveTwapExt {
            fn venue(&self) -> Venue {
                self.venue
            }

            async fn submit_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _params: VenueTwapParams,
            ) -> VenueResult<u64> {
                match self.submit_count.fetch_add(1, Ordering::Relaxed) {
                    0 => {
                        self.statuses
                            .lock()
                            .unwrap()
                            .insert(4242, VenueTwapStatus::Activated);
                        Ok(4242)
                    }
                    1 => {
                        self.statuses
                            .lock()
                            .unwrap()
                            .insert(7777, VenueTwapStatus::Activated);
                        Err(VenueError::outcome_unknown(
                            "twap_submit_unknown",
                            "simulated network drop for TWAP B",
                        ))
                    }
                    2 => {
                        self.statuses
                            .lock()
                            .unwrap()
                            .insert(5252, VenueTwapStatus::Activated);
                        Ok(5252)
                    }
                    _ => {
                        self.statuses
                            .lock()
                            .unwrap()
                            .insert(8888, VenueTwapStatus::Activated);
                        Err(VenueError::outcome_unknown(
                            "twap_submit_unknown",
                            "simulated network drop for TWAP C",
                        ))
                    }
                }
            }

            async fn cancel_native_twap(
                &self,
                _instrument: &InstrumentAny,
                twap_id: u64,
            ) -> VenueResult<()> {
                if twap_id == 4242 || twap_id == 5252 {
                    self.cancel_a_entered.notify_one();
                    self.cancel_a_release.notified().await;
                }
                if twap_id == 7777 && !self.allow_cancel_b.load(Ordering::Acquire) {
                    return Err(VenueError::rejected("cancel_failed", "TWAP B still active"));
                }
                self.canceled_ids.lock().unwrap().push(twap_id);
                self.statuses
                    .lock()
                    .unwrap()
                    .insert(twap_id, VenueTwapStatus::Terminated);
                Ok(())
            }

            async fn query_twap_history(
                &self,
                instrument: &InstrumentAny,
                _limit: Option<usize>,
            ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
                let rows = self
                    .statuses
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(&twap_id, &status)| VenueTwapHistoryEntry {
                        twap_id: Some(twap_id),
                        instrument_id: instrument.id(),
                        side: OrderSide::Buy,
                        quantity: Quantity::from("0.01"),
                        executed_qty: Quantity::from("0"),
                        executed_notional: Decimal::ZERO,
                        minutes: 5,
                        reduce_only: false,
                        randomize: false,
                        status,
                        ts_created: UnixNanos::from(1),
                        ts_event: UnixNanos::from(2),
                    })
                    .collect();
                Ok(rows)
            }
        }

        let _live_node_guard = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = LiveNodeHost::build_paper(
                &registry,
                TraderId::from("TRADER-TWAP-RACE"),
                venue,
                Money::new(10_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("twap_concurrent_resolve.sqlite");
            let account_id = host.ctx.account_id;
            let cancel_a_entered = Arc::new(tokio::sync::Notify::new());
            let cancel_a_release = Arc::new(tokio::sync::Notify::new());
            let mock_ext = Arc::new(ConcurrentResolveTwapExt {
                venue,
                submit_count: AtomicUsize::new(0),
                allow_cancel_b: AtomicBool::new(false),
                cancel_a_entered: Arc::clone(&cancel_a_entered),
                cancel_a_release: Arc::clone(&cancel_a_release),
                statuses: StdMutex::new(HashMap::new()),
                canceled_ids: StdMutex::new(Vec::new()),
            });

            host.run_hosted(move |mut ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                ctx.intent_db = Some(VeloIntentDatabase::open(&db_path, account_id)?);
                ctx.extensions.insert(venue, mock_ext.clone());
                let inst = ctx.resolve_instrument("btc").unwrap();
                let strat_a = StrategyId::from("VELO-STRAT-RACE-TWAP");
                let trade = StrategyTrade::Twap {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                };

                // Case 1: Submit TWAP A (4242, accepted) and TWAP B (OutcomeUnknown -> resolved to 7777
                // while TWAP A's cancel RPC is blocked). TWAP B cannot be canceled, so handover MUST
                // catch TWAP-7777 and hold fail-closed instead of returning Ok!
                ctx.execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap();
                let _ = ctx
                    .execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap_err();
                let seq_b = ctx
                    .intent_db
                    .as_ref()
                    .unwrap()
                    .pending_native_attempts()
                    .unwrap()[0]
                    .sequence;

                let ctx_for_ho = ctx.clone();
                let inst_id = inst.id();
                let ho_task = tokio::task::spawn_local(async move {
                    ctx_for_ho
                        .cancel_strategy_orders_for_handover(
                            strat_a,
                            Some(inst_id),
                            tokio::time::Instant::now() + Duration::from_secs(5),
                        )
                        .await
                });

                // Wait until handover is mid-flight canceling TWAP 4242, then resolve pending TWAP B!
                cancel_a_entered.notified().await;
                ctx.resolve_unknown_native_twap(seq_b, Some(7777), Some("btc"))
                    .await
                    .unwrap();
                cancel_a_release.notify_one();

                let held = ho_task.await.unwrap().unwrap_err();
                assert_eq!(held.code, "handover_unresolved_orders");
                assert!(
                    held.message.contains("TWAP-7777"),
                    "newly resolved TWAP-7777 must not escape handover: {}",
                    held.message
                );

                // Clean up TWAP 7777 now that cancel is allowed.
                mock_ext.allow_cancel_b.store(true, Ordering::Release);
                assert_eq!(
                    ctx.cancel_strategy_orders_for_handover(
                        strat_a,
                        Some(inst_id),
                        tokio::time::Instant::now() + Duration::from_secs(5),
                    )
                    .await
                    .unwrap(),
                    1
                );

                // Case 2: Repeat with TWAP 5252 (accepted) + TWAP C (OutcomeUnknown -> resolved to
                // 8888 while 5252's cancel is blocked), where 8888 CAN be canceled: handover loops,
                // cancels + verifies BOTH 5252 and 8888, and returns Ok(2)!
                ctx.execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap();
                let _ = ctx
                    .execute_strategy_trade(strat_a, &trade, &inst)
                    .await
                    .unwrap_err();
                let seq_c = ctx
                    .intent_db
                    .as_ref()
                    .unwrap()
                    .pending_native_attempts()
                    .unwrap()[0]
                    .sequence;

                let ctx_for_ho2 = ctx.clone();
                let ho_task2 = tokio::task::spawn_local(async move {
                    ctx_for_ho2
                        .cancel_strategy_orders_for_handover(
                            strat_a,
                            Some(inst_id),
                            tokio::time::Instant::now() + Duration::from_secs(5),
                        )
                        .await
                });

                cancel_a_entered.notified().await;
                ctx.resolve_unknown_native_twap(seq_c, Some(8888), Some("btc"))
                    .await
                    .unwrap();
                cancel_a_release.notify_one();

                let canceled = ho_task2.await.unwrap().unwrap();
                assert_eq!(canceled, 2);
                assert!(ctx.strategy_native_twaps.borrow().is_empty());
                assert!(ctx.strategy_pending_native_twaps.borrow().is_empty());
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn effective_reconcile_grace_and_wave_scaled_position_timeout_respect_budgets() {
        let now = Instant::now();
        // Without startup_deadline: returns configured grace unchanged.
        assert_eq!(
            compute_effective_reconcile_grace(Duration::from_secs(4), None, now),
            Duration::from_secs(4)
        );
        // Plenty of remaining budget: capped at configured grace (4s).
        assert_eq!(
            compute_effective_reconcile_grace(
                Duration::from_secs(4),
                Some(now + Duration::from_secs(18)),
                now,
            ),
            Duration::from_secs(4)
        );
        // Tight remaining budget (2s > 1s headroom): leaves 500ms headroom -> 1.5s grace.
        assert_eq!(
            compute_effective_reconcile_grace(
                Duration::from_secs(4),
                Some(now + Duration::from_secs(2)),
                now,
            ),
            Duration::from_millis(1_500)
        );
        // Near-deadline remaining budget (<= 1s): immediately parks with ZERO inline wait!
        assert_eq!(
            compute_effective_reconcile_grace(
                Duration::from_secs(4),
                Some(now + Duration::from_millis(800)),
                now,
            ),
            Duration::ZERO
        );
        assert_eq!(
            compute_effective_reconcile_grace(Duration::from_secs(4), Some(now), now),
            Duration::ZERO
        );

        // Wave-scaled outer timeout:
        // 1..=16 DEXes -> 20s floor; 65 DEXes (5 waves) -> 39s; 296 DEXes (19 waves) -> 123s.
        assert_eq!(
            position_snapshot_timeout_for_dexes(1),
            Duration::from_secs(20)
        );
        assert_eq!(
            position_snapshot_timeout_for_dexes(16),
            Duration::from_secs(20)
        );
        assert_eq!(
            position_snapshot_timeout_for_dexes(32),
            Duration::from_secs(21)
        );
        assert_eq!(
            position_snapshot_timeout_for_dexes(65),
            Duration::from_secs(39)
        );
        assert_eq!(
            position_snapshot_timeout_for_dexes(296),
            Duration::from_secs(123)
        );
    }
}
