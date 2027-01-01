//! Nautilus `LiveNode` host running on a single-threaded `tokio::task::LocalSet`.

mod actors;
mod builder;
mod context;
mod fault_orders;
mod lifecycle;
mod manual;
mod market;
mod queries;
mod reconciliation;
mod strategy;
#[cfg(test)]
mod tests;
mod twap;
pub(crate) use twap::TwapStream;

use std::{cell::RefCell, future::Future, rc::Rc, sync::Arc, time::Duration};

use nautilus_common::{
    cache::Cache,
    msgbus::{self, typed_handler::TypedHandler},
};
use nautilus_data::engine::DataEngine;
use nautilus_execution::engine::ExecutionEngine;
use nautilus_live::node::{LiveNode, LiveNodeHandle};
use nautilus_model::{
    events::OrderEventAny,
    identifiers::{AccountId, TraderId, Venue},
};
use nautilus_portfolio::portfolio::Portfolio;
use nautilus_risk::engine::RiskEngine;
use nautilus_system::controller::Controller;
use rust_decimal::Decimal;
use tokio::time::{Instant, timeout};
use velo_command::protocol::{CancelResult, CommandError, ExchangeResult};
use velo_venues::{
    HyperliquidAdapter, HyperliquidLiveOptions, OrderGate, VenueCredentials, VenueEnvironment,
};

use crate::{
    manual_desk::ManualOrderAck,
    risk_guard::{LiveRiskSupervisor, ProposedRiskOrder},
};

pub(crate) use actors::with_manual_desk;
pub use lifecycle::HostedLiveNode;
pub use market::ManualMarket;
pub(crate) use reconciliation::compute_effective_reconcile_grace;
pub use velo_command::protocol::{DEFAULT_ORDER_RATE_LIMIT, validate_order_rate_limit};
pub use velo_engine_core::projections::{instrument_to_info, order_to_status_report};

const ORDER_ACK_TIMEOUT: Duration = Duration::from_secs(15);
const VENUE_QUERY_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_RECEIPT_WAIT: Duration = Duration::from_secs(1);
const INITIAL_RECONCILE_GRACE: Duration = Duration::from_secs(15);
const ORDER_EVENT_PATTERN: &str = "events.order.*";
const MAX_NATIVE_CANCEL_ORDERS: usize = 100;

struct OrderEventSubscription(TypedHandler<OrderEventAny>);
impl Drop for OrderEventSubscription {
    fn drop(&mut self) {
        msgbus::unsubscribe_order_events(ORDER_EVENT_PATTERN.into(), &self.0);
    }
}

/// Configuration for building a [`LiveNodeHost`].
#[derive(Clone, Debug)]
pub struct LiveNodeHostConfig {
    pub trader_id: TraderId,
    pub venue: Venue,
    pub venue_env: VenueEnvironment,
    pub account_id: AccountId,
    pub live_options: HyperliquidLiveOptions,
    pub credentials: Option<VenueCredentials>,
    pub risk_config_store: Option<velo_storage::RiskConfigStore>,
    pub audit_log: Option<velo_storage::AuditLog>,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
    pub clear_risk_limits: bool,
    pub max_order_submit_rate: Option<String>,
    pub max_order_modify_rate: Option<String>,
}

/// Same-thread handle bundle cloned from [`LiveNode`] before hosted execution.
/// All `RefCell` borrows MUST be dropped before any `.await` point.
#[derive(Clone)]
pub struct LiveNodeContext {
    pub trader_id: TraderId,
    pub primary_venue: Venue,
    pub account_id: AccountId,
    pub node: Rc<NautilusHandles>,
    pub execution: ExecutionControls,
    pub venue: VenueRuntime,
    market: Rc<MarketFeedState>,
    timeouts: HostTimeouts,
}

/// Nautilus handles are thread-local. Keep all borrows inside synchronous operations.
pub struct NautilusHandles {
    pub node_handle: LiveNodeHandle,
    pub controller: Rc<RefCell<Controller>>,
    pub cache: Rc<RefCell<Cache>>,
    pub portfolio: Rc<RefCell<Portfolio>>,
    pub risk_engine: Rc<RefCell<RiskEngine>>,
    pub exec_engine: Rc<RefCell<ExecutionEngine>>,
    pub data_engine: Rc<RefCell<DataEngine>>,
    clock: Rc<RefCell<dyn nautilus_common::clock::Clock>>,
}

// The account monitor must not take a FIFO ticket in front of the next
// foreground verification while another command is still collecting data.
// Both observers and holders run on the node's LocalSet.
#[derive(Default)]
struct ReconcileLock {
    inner: tokio::sync::Mutex<()>,
    released: tokio::sync::Notify,
}

struct ReconcilePermit<'a> {
    _guard: tokio::sync::MutexGuard<'a, ()>,
    released: &'a tokio::sync::Notify,
}

impl Drop for ReconcilePermit<'_> {
    fn drop(&mut self) {
        self.released.notify_waiters();
    }
}

impl ReconcileLock {
    async fn lock(&self) -> ReconcilePermit<'_> {
        ReconcilePermit {
            _guard: self.inner.lock().await,
            released: &self.released,
        }
    }

    fn try_lock(&self) -> Result<ReconcilePermit<'_>, tokio::sync::TryLockError> {
        Ok(ReconcilePermit {
            _guard: self.inner.try_lock()?,
            released: &self.released,
        })
    }
}

/// The same risk gate, revision and recovery controls are shared by every actor on this node.
#[derive(Clone)]
pub struct ExecutionControls {
    pub risk_gate: LiveRiskSupervisor,
    pub audit_log: velo_storage::AuditLog,
    pub quote_audit: Rc<tokio::sync::OnceCell<velo_storage::AuditLog>>,
    reconcile_lock: Rc<ReconcileLock>,
    twaps: Rc<RefCell<twap::TwapBook>>,
    state_version: std::sync::Arc<std::sync::atomic::AtomicU64>,
    execution_revision: Rc<std::cell::Cell<u64>>,
    pub(crate) last_reconcile_error: Rc<RefCell<Option<String>>>,
    fault_orders: Rc<RefCell<fault_orders::FaultOrders>>,
    pub(crate) nuke_state: Rc<crate::nuke_manager::NukeManagerState>,
}

/// Venue connections and their admission gates live for the duration of a host.
#[derive(Clone)]
pub struct VenueRuntime {
    pub adapter: Option<Arc<HyperliquidAdapter>>,
    pub connection_gate: Option<OrderGate>,
    pub recovery_gate: Option<OrderGate>,
    pub opening_gate: Option<OrderGate>,
    pub market_gate: Option<OrderGate>,
    pub live_execution_enabled: bool,
    paper_funding_unsettled: Option<Arc<std::sync::atomic::AtomicBool>>,
}

/// Quote tracking and manual subscriptions belong to this feed session.
struct MarketFeedState {
    paper_manual_quotes: bool,
    manual_markets: market::ManualMarkets,
    book_receipts: market::BookReceipts,
}

/// Startup and emergency-operation deadlines, separate from the trading state.
#[derive(Clone)]
struct HostTimeouts {
    initial_reconcile_grace: Duration,
    startup_deadline: Option<Instant>,
    nuke_inline_wait: Duration,
    close_batch_budget: Duration,
    close_receipt_wait: Duration,
}

pub struct LiveNodeHost {
    pub node: LiveNode,
    pub ctx: LiveNodeContext,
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
        } => Ok(ExchangeResult::Order(
            velo_engine_core::projections::order_report_to_dto(&r)?,
        )),
        ManualOrderAck::Accepted {
            client_order_id,
            venue_order_id,
            report: None,
        }
        | ManualOrderAck::Filled {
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
            order_id: venue_order_id.map_or_else(
                || client_order_id.to_string(),
                |v| format!("{client_order_id}:{v}"),
            ),
        })),
        ManualOrderAck::Denied { reason, .. } => Err(denial_reason_to_cmd(&reason)),
        ManualOrderAck::Rejected { reason, .. } => Err(CommandError::new("order_rejected", reason)),
    }
}

pub(crate) fn denial_reason_to_cmd(reason: &str) -> CommandError {
    let code = if reason.contains("disconnected") {
        "execution_disconnected"
    } else if reason.contains("reconciliation") {
        "execution_recovering"
    } else if reason.contains("paused") || reason.contains("REDUCING") {
        "risk_paused"
    } else {
        "order_denied"
    };
    CommandError::new(code, reason)
}

fn venue_err_to_cmd(err: velo_venues::VenueError) -> CommandError {
    CommandError::new(err.code(), err.to_string())
}

async fn venue_query<T>(
    fut: impl Future<Output = Result<T, velo_venues::VenueError>>,
    timeout_code: &'static str,
    timeout_msg: &'static str,
) -> Result<T, CommandError> {
    timeout(VENUE_QUERY_TIMEOUT, fut)
        .await
        .map_err(|_| CommandError::new(timeout_code, timeout_msg))?
        .map_err(venue_err_to_cmd)
}

fn release_risk_orders(gate: &LiveRiskSupervisor, risk: &[ProposedRiskOrder]) {
    for r in risk {
        gate.release(&r.client_order_id);
    }
}

#[doc(hidden)]
pub static LIVE_NODE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
