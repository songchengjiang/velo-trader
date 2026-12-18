//! Non-blocking boundary between Nautilus callbacks and strategy execution.
//! A driver only borrows the current view. It cannot retain the native strategy
//! or bypass its admission and order-ownership checks.

mod mailbox;
mod replay;
pub use mailbox::{
    DEFAULT_BOOK_SNAPSHOT_DEPTH, DEFAULT_MAILBOX_BAR_CAPACITY, DEFAULT_MAILBOX_TRADE_CAPACITY,
    MailboxDriver, MarketMailbox, StrategyOrderAcks,
};
pub use replay::{
    BacktestStepHandler, BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
    DispatchDelays, ReplayDriver,
};

use crate::{
    bridge::{BridgeTelemetry, MarketInputs, SubscriptionPlan},
    risk_guard::{ProposedRiskOrder, VeloRiskGuard},
    role_gate::DispatchLease,
};
use nautilus_core::Params;
use nautilus_model::{
    data::{Bar, OrderBookDeltas, QuoteTick, TradeTick},
    events::OrderPendingUpdate,
    identifiers::{ClientOrderId, InstrumentId, PositionId, StrategyId},
    orders::OrderAny,
    types::{Price, Quantity},
};
use nautilus_trading::strategy::{BatchModifyOrder, StrategyCore};
use std::{io, sync::Arc};
use velo_command::{
    protocol::CommandError,
    strategy::{MarkFundingEvent, StrategyExecutionEvent},
};

pub struct DriverContext<'a> {
    pub core: &'a StrategyCore,
    pub strategy_id: StrategyId,
    pub plan: &'a SubscriptionPlan,
    pub risk_gate: &'a VeloRiskGuard,
    pub telemetry: &'a BridgeTelemetry,
    pub started: bool,
}

/// The mask describes worker inputs. Infrastructure subscriptions can still
/// drive native execution or maintain a snapshot without waking the worker.
#[derive(Clone, Copy)]
pub enum MarketEvent<'a> {
    Book(&'a OrderBookDeltas, MarketInputs),
    Quote(&'a QuoteTick, MarketInputs),
    Trade(&'a TradeTick, MarketInputs),
    Bar(&'a Bar, bool),
    /// True for a funding update, false for a price component.
    MarkFunding(MarkFundingEvent, bool),
}

/// A command released by a driver. Revalidate each command immediately before
/// dispatch, including changes caused by a preceding command in the same batch.
pub struct ReadyCommand {
    pub(crate) visible_ns: u64,
    pub(crate) halt_epoch: u64,
    pub(crate) command: BufferedStrategyCommand,
}

pub enum MarketPreparation {
    Consumed,
    Deliver(Vec<ReadyCommand>),
}

/// One callback, one visible version. The host decides where to poll the
/// future. Only an owned frame crosses this boundary, never a cache borrow.
pub trait TsExecutionDriver {
    fn step(
        &mut self,
        frame: velo_command::strategy_step::StrategyStepEnvelope,
    ) -> impl Future<Output = io::Result<crate::StrategyStepOutcome>>;
}

/// Native order notifications include acknowledgements that need no TS callback.
#[expect(
    clippy::large_enum_variant,
    reason = "Move the native report into the queue without a heap allocation for each fill"
)]
pub enum ExecutionNotice {
    Report(StrategyExecutionEvent),
    Submitted(ClientOrderId),
    PendingUpdate(OrderPendingUpdate),
    Rejected(CommandRejection),
}

/// Ingress on the Nautilus thread. Both paths consume the same two event
/// streams, without polling a worker future from a synchronous callback.
pub trait StrategyEventSink: 'static {
    fn on_market(&mut self, ctx: &DriverContext<'_>, event: MarketEvent<'_>) -> anyhow::Result<()>;
    fn on_execution(&mut self, ctx: &DriverContext<'_>, event: ExecutionNotice);
}

/// An order schedule has a separate lifetime from a worker. Only the engine
/// can release risk-admitted commands to the native dispatch boundary.
pub(crate) trait OrderSchedule {
    fn start(&mut self, ctx: &DriverContext<'_>);
    fn prepare(
        &mut self,
        ctx: &DriverContext<'_>,
        event: MarketEvent<'_>,
    ) -> anyhow::Result<MarketPreparation>;
    fn stop(&mut self, ctx: &DriverContext<'_>) -> Vec<BufferedStrategyCommand>;
    fn release(&mut self, risk: &VeloRiskGuard);
}

pub struct StrategyBinding {
    // The strategy id may be reused across registrations. A host handle is
    // scoped to this allocation instead, even during overlapping teardown.
    pub(crate) identity: std::rc::Rc<()>,
    pub(crate) events: Box<dyn StrategyEventSink>,
    pub(crate) schedule: Option<Box<dyn OrderSchedule>>,
}

impl<S: StrategyEventSink> From<S> for StrategyBinding {
    fn from(events: S) -> Self {
        Self {
            identity: std::rc::Rc::new(()),
            events: Box::new(events),
            schedule: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CommandRejection {
    pub instrument_id: InstrumentId,
    pub client_order_ids: Vec<ClientOrderId>,
    pub error: CommandError,
}

pub type ActionReceipt = Arc<std::sync::OnceLock<Result<(), CommandError>>>;

#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "Keep buffered strategy commands source-compatible"
)]
pub enum BufferedStrategyCommand {
    SubmitOrder {
        order: OrderAny,
        position_id: Option<PositionId>,
        params: Option<Params>,
        risk: Vec<ProposedRiskOrder>,
    },
    SubmitOrderList {
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        params: Option<Params>,
        risk: Vec<ProposedRiskOrder>,
    },
    CancelOrder {
        receipt: ActionReceipt,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
    },
    CancelAllOrders {
        instrument_id: InstrumentId,
    },
    CancelAllOwnedOrders,
    Leased {
        lease: DispatchLease,
        command: Box<BufferedStrategyCommand>,
    },
    BatchModify {
        instrument_id: InstrumentId,
        updates: Vec<BatchModifyOrder>,
    },
    ModifyOrder {
        receipt: ActionReceipt,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        quantity: Option<Quantity>,
        price: Option<Price>,
        trigger_price: Option<Price>,
    },
}
