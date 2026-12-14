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

mod builder;
mod context;
mod handover;
mod lifecycle;
mod manual;
mod queries;
mod reconciliation;
mod startup_intent_cleanup;
mod strategy;
#[cfg(test)]
mod tests;

use std::{
    cell::RefCell,
    collections::HashMap,
    path::Path,
    rc::Rc,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use nautilus_common::{
    cache::Cache,
    msgbus::{self, typed_handler::TypedHandler},
};
use nautilus_data::engine::DataEngine;
use nautilus_execution::engine::ExecutionEngine;
use nautilus_live::node::{LiveNode, LiveNodeHandle};
use nautilus_model::{
    events::OrderEventAny,
    identifiers::{AccountId, InstrumentId, StrategyId, TraderId, Venue},
    orders::OrderAny,
    types::Quantity,
};
use nautilus_portfolio::portfolio::Portfolio;
use nautilus_risk::engine::RiskEngine;
use nautilus_system::{controller::Controller, trader::Trader};
use rust_decimal::Decimal;
use tokio::time::Instant;
use velo_command::protocol::{
    CancelResult, CommandError, ExchangeResult, LimitResult, MarketEstimate,
};
use velo_venues::{
    AccountProfile, CredentialsStore, OrderGate, VenueCredentials, VenueEnvironment,
    VenueExtension, VenueLiveOptions,
};

use crate::{
    intent_db::VeloIntentDatabase,
    manual_desk::{ManualDeskWaiters, ManualOrderAck},
    order_planner::OrderPlanner,
    risk_gate::RiskAdmissionGate,
};

pub use lifecycle::HostedLiveNode;
pub(crate) use reconciliation::{
    compute_effective_reconcile_grace, count_clearinghouse_dexes,
    position_snapshot_timeout_for_dexes, position_snapshot_timeout_for_instruments,
};
#[doc(hidden)]
pub use startup_intent_cleanup::StartupIntentCleanupDiagnostics;

const ORDER_ACK_TIMEOUT: Duration = Duration::from_secs(15);
const VENUE_QUERY_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_RECEIPT_WAIT: Duration = Duration::from_secs(1);

/// Bounded inline grace window that startup waits on initial account reconciliation before
/// publishing degraded `WaitingForReconciliation` readiness (strictly below `local.rs`'s 20s
/// `startup_timeout()` even when baseline multi-DEX instrument loading + connect takes ~12–15s,
/// so slow venue snapshots never dispose/roll back a healthy `connect`).
const INITIAL_RECONCILE_GRACE: Duration = Duration::from_secs(4);

const ORDER_EVENT_PATTERN: &str = "events.order.*";

const MAX_NATIVE_CANCEL_ORDERS: usize = 100;

struct OrderEventSubscription(TypedHandler<OrderEventAny>);

impl Drop for OrderEventSubscription {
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
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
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
    /// Keep original instance ownership even when a strategy ID is reused.
    strategy_native_twaps: Rc<RefCell<HashMap<(StrategyId, u64), NativeTwapOwner>>>,
    /// Pending strategy-submitted native TWAP attempts by sequence,
    /// preserving ownership across `OutcomeUnknown` until `resolve twap` binds or dismisses them.
    strategy_pending_native_twaps: Rc<RefCell<HashMap<i64, NativeTwapOwner>>>,
    reconcile_lock: Rc<tokio::sync::Mutex<()>>,
    last_reconcile_error: Rc<RefCell<Option<String>>>,
    pub(crate) nuke_state: Rc<crate::nuke_manager::NukeManagerState>,
    pub(crate) defer_smart_order_recovery: bool,
    initial_reconcile_grace: Duration,
    startup_deadline: Option<Instant>,
    nuke_inline_wait: Duration,
    close_batch_budget: Duration,
    close_receipt_wait: Duration,
    smart_order_manager:
        Rc<RefCell<Option<std::rc::Weak<crate::smart_order_manager::SmartOrderManager>>>>,
    active_strategy_instances: Rc<RefCell<HashMap<StrategyId, ActiveStrategyInstance>>>,
    order_instance_stamps: crate::bridge::SharedOrderInstanceStamps,
    startup_intent_cleanup: Rc<RefCell<startup_intent_cleanup::StartupIntentCleanupState>>,
    blocking_db_ops_in_flight: Rc<std::cell::Cell<usize>>,
}

/// Registered active TS strategy instance tracked on [`LiveNodeContext`] for strict
/// `(owner_strategy_id, owner_epoch, run_epoch)` fencing and execution-event routing.
#[derive(Clone)]
pub struct ActiveStrategyInstance {
    pub identity: crate::bridge::StrategyInstanceIdentity,
    pub frozen: Arc<AtomicBool>,
    pub smart_orders_allowed: bool,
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

pub use velo_engine_core::backtest_strategy_core::{instrument_to_info, order_to_status_report};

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

/// Process-wide test serialization lock because Nautilus enforces a single `LiveNode` per process.
#[doc(hidden)]
pub static LIVE_NODE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Clone, Debug, PartialEq, Eq)]
struct NativeTwapOwner {
    identity: crate::bridge::StrategyInstanceIdentity,
    instrument_id: InstrumentId,
}
