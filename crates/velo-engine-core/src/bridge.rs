//! Single unified Nautilus [`Strategy`] + [`DataActor`] bridge (`VeloStrategyBridge`)
//! shared 100% isomorphically across Live (`LiveNode`), Paper (`LiveNode` + simulated exec),
//! Backtest (`BacktestEngine`), and Replay (`BacktestEngine` streaming).
//!
//! Architecture Decisions D1, D3 & Production Invariants #4, #5:
//! - Live / Paper (`BridgeMode::Live`):
//!   - Mounted/removed dynamically via `nautilus_system::controller::Controller`
//!     (`create_strategy(bridge, true)` / `remove_strategy(&strategy_id)`).
//!   - Each running TS strategy owns its own `StrategyId` and isolated `PositionId`.
//!   - Market callbacks use non-blocking `try_send` so slow TS never blocks `LiveNode`.
//!   - Native `Strategy` execution/position callbacks convert directly into
//!     `StrategyExecutionEvent` over an unbounded channel (never dropped).
//! - Backtest / Replay (`BridgeMode::Backtest`):
//!   - Pre-mounted via `BacktestEngine::add_strategy(bridge)` before data streaming (zero missed frames).
//!   - Enforces the strict Two-Phase Frame Boundary + `NextFrameCommandBuffer` next-frame matching
//!     protocol:
//!     - Phase A (`on_book_deltas`): flushes eligible commands buffered from prior frames against
//!       frame `k`'s newly-applied L2 order book, and caches `deltas_k`.
//!     - Phase B (`on_quote`): delivers execution callbacks from Phase A, delivers `deltas_k` and
//!       `quote_k` synchronously to the TS runner, and buffers frame `k`'s newly-emitted commands
//!       into `NextFrameCommandBuffer` for frame `k+1` (with `RiskAdmissionGate` exposure
//!       reservation).
//!     - Final-frame commands remain unsubmitted in `NextFrameCommandBuffer` when data ends so
//!       they never phantom-fill.

use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    fmt, io,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use nautilus_common::{
    actor::{DataActor, DataActorNative},
    cache::Cache,
};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::{Bar, BarType, Data, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BookType, OrderStatus},
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
        OrderEventAny, OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected,
        OrderPendingUpdate, OrderRejected, OrderTriggered, OrderUpdated, PositionChanged,
        PositionClosed, PositionOpened,
    },
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use tokio::sync::{mpsc, oneshot};
use velo_command::{protocol::CommandError, strategy::StrategyExecutionEvent};

use crate::{
    manual_desk::{ManualActionAck, ManualOrderAck},
    risk_gate::{ProposedRiskOrder, RiskAdmissionGate},
    risk_store::OrderIntentStore,
};

/// Market data subscriptions declared by a TS strategy instance.
#[derive(Clone, Debug)]
pub struct BridgeSubscriptions {
    pub instrument_id: InstrumentId,
    pub quotes: bool,
    pub trades: bool,
    pub book_deltas: bool,
    pub bar_types: Vec<BarType>,
}

/// Market event pushed non-blockingly from `VeloStrategyBridge (Live)` to its supervisor.
#[derive(Clone, Debug)]
pub enum BridgeMarketEvent {
    /// The first successfully queued event after a source-local overflow.
    AfterGap(Box<BridgeMarketEvent>),
    Quote(QuoteTick),
    Trade(TradeTick),
    BookDeltas(Box<OrderBookDeltas>),
    Bar(Bar),
}
fn enqueue_market(
    tx: &mpsc::Sender<BridgeMarketEvent>,
    gap: &mut bool,
    event: BridgeMarketEvent,
) -> bool {
    let event = if *gap {
        BridgeMarketEvent::AfterGap(Box::new(event))
    } else {
        event
    };
    *gap = tx.try_send(event).is_err();
    *gap
}

/// Command rejected in backtest/replay before reaching `SimulatedExchange`
/// (e.g. `RiskAdmissionGate` denial or `Strategy::submit_order*` failure).
#[derive(Clone, Debug)]
pub struct BacktestCommandRejection {
    pub client_order_ids: Vec<ClientOrderId>,
    pub error: CommandError,
}

/// Synchronous step frame delivered from `VeloStrategyBridge (Backtest)` to the TS runner.
#[derive(Clone, Debug)]
pub struct BacktestStepInput {
    pub ts_event_ns: u64,
    pub execution_events: Vec<StrategyExecutionEvent>,
    pub rejected_commands: Vec<BacktestCommandRejection>,
    pub book_deltas: Option<Box<OrderBookDeltas>>,
    pub quote: Option<QuoteTick>,
    pub trade: Option<TradeTick>,
    pub bar: Option<Bar>,
}

/// One completion per buffered cancel or amend. Both the bridge and the
/// originating strategy core hold the same slot until dispatch or run end.
pub type BacktestActionReceipt = Arc<std::sync::OnceLock<Result<(), CommandError>>>;

/// Buffered command emitted by TS during frame `k`, scheduled for submission on frame `k+1`
/// (or later when optional `latency_ms > 0`).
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
        receipt: BacktestActionReceipt,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
    },
    CancelAllOrders {
        instrument_id: InstrumentId,
    },
    ModifyOrder {
        receipt: BacktestActionReceipt,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        quantity: Option<Quantity>,
        price: Option<Price>,
        trigger_price: Option<Price>,
    },
}

/// Reply returned synchronously by the backtest TS runner after processing a [`BacktestStepInput`].
#[derive(Clone, Debug, Default)]
pub struct BacktestStepOutput {
    pub commands: Vec<BufferedStrategyCommand>,
    pub faulted: Option<String>,
}

/// Synchronous callback interface driving a TS strategy (or test double) from `BridgeMode::Backtest`.
pub trait BacktestStepHandler: 'static {
    /// Indicator-only pre-roll. This path cannot return order commands.
    fn warmup(&mut self, _data: &Data) -> io::Result<()> {
        Ok(())
    }

    fn open_trading_window(&mut self) -> io::Result<()> {
        Ok(())
    }

    /// Processes one synchronous frame and returns commands to buffer for the next frame.
    fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput;

    /// Extended step callback providing read-only access to Nautilus [`Cache`] so TS strategies
    /// can execute synchronous `ctx.query.*` calls during backtest/replay callbacks.
    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        _cache: &Cache,
    ) -> BacktestStepOutput {
        self.on_step(input)
    }

    /// Drains any commands emitted synchronously during `on_start` so the bridge can enqueue them
    /// into `next_frame_buffer` for the first executable historical frame.
    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        Vec::new()
    }

    /// Invoked when the backtest/replay stops so TS strategies can process any trailing events
    /// and run their `on_stop` lifecycle callback.
    fn on_finish(&mut self, _trailing_exec_events: Vec<StrategyExecutionEvent>) {}

    /// Extended finish callback also delivering any trailing pre-submission command rejections.
    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        _trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        self.on_finish(trailing_exec_events);
    }

    /// Processes any queued out-of-band strategy controls (such as `strat set`)
    /// strictly between frames on the `BacktestEngine` thread.
    fn poll_controls(&mut self, _cache: &Cache, _ts_ns: u64) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }

    /// Returns `true` when this strategy instance is currently paused via `strat pause`.
    fn is_paused(&self) -> bool {
        false
    }
}

/// Single-init factory constructed on the caller's thread (`Send`) and invoked once on
/// `BacktestEngine`'s dedicated OS thread to build a `!Send` [`BacktestStepHandler`]
/// (such as an in-process V8 runtime) alongside its [`BridgeSubscriptions`].
pub trait BacktestStepHandlerFactory: Send + 'static {
    fn build_on_engine_thread(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)>;

    /// Engine-thread entry point that also provides the host's external cancellation flag.
    /// Defaults to delegating to [`Self::build_on_engine_thread`].
    fn build_on_engine_thread_with_stop_flag(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
        _stop_flag: Arc<AtomicBool>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
        self.build_on_engine_thread(cache_rc)
    }

    /// Invoked if the engine aborts startup before this factory is built (e.g. an earlier strategy
    /// failed `on_start`), allowing implementations to transition any status channel to a terminal
    /// state (`Stopped`) instead of leaving it stuck in `Starting`.
    fn abort_startup(self: Box<Self>) {}
}

/// Shared metrics/inspection handle for a `VeloStrategyBridge` instance.
#[derive(Clone, Default)]
pub struct BridgeTelemetry {
    pub quotes_seen: Arc<AtomicU64>,
    pub trades_seen: Arc<AtomicU64>,
    pub book_deltas_seen: Arc<AtomicU64>,
    pub bars_seen: Arc<AtomicU64>,
    pub market_events_dropped: Arc<AtomicU64>,
    pub bars_dropped: Arc<AtomicU64>,
    pub execution_events_seen: Arc<AtomicU64>,
    pub pending_unsubmitted_commands: Arc<AtomicU64>,
    pub fault: Arc<Mutex<Option<String>>>,
}

impl fmt::Debug for BridgeTelemetry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BridgeTelemetry")
            .field("quotes_seen", &self.quotes_seen.load(Ordering::Relaxed))
            .field("trades_seen", &self.trades_seen.load(Ordering::Relaxed))
            .field(
                "book_deltas_seen",
                &self.book_deltas_seen.load(Ordering::Relaxed),
            )
            .field("bars_seen", &self.bars_seen.load(Ordering::Relaxed))
            .field(
                "market_events_dropped",
                &self.market_events_dropped.load(Ordering::Relaxed),
            )
            .field("bars_dropped", &self.bars_dropped.load(Ordering::Relaxed))
            .field(
                "execution_events_seen",
                &self.execution_events_seen.load(Ordering::Relaxed),
            )
            .field(
                "pending_unsubmitted_commands",
                &self.pending_unsubmitted_commands.load(Ordering::Relaxed),
            )
            .finish()
    }
}

/// Single-threaded waiter map for live strategy trade ACKs (`TradeResult`).
#[derive(Clone, Default)]
pub struct BridgeLiveWaiters {
    inner: Rc<RefCell<BridgeWaitersInner>>,
}

struct PendingBridgeModifyWaiter {
    tx: oneshot::Sender<ManualActionAck>,
    command_id: Option<UUID4>,
}

#[derive(Default)]
struct BridgeWaitersInner {
    order_acks: HashMap<ClientOrderId, oneshot::Sender<ManualOrderAck>>,
    cancel_acks: HashMap<ClientOrderId, oneshot::Sender<ManualActionAck>>,
    modify_acks: HashMap<ClientOrderId, PendingBridgeModifyWaiter>,
}

impl BridgeLiveWaiters {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_order(
        &self,
        client_order_id: ClientOrderId,
    ) -> oneshot::Receiver<ManualOrderAck> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .borrow_mut()
            .order_acks
            .insert(client_order_id, tx);
        rx
    }

    pub fn register_cancel(
        &self,
        client_order_id: ClientOrderId,
    ) -> oneshot::Receiver<ManualActionAck> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .borrow_mut()
            .cancel_acks
            .insert(client_order_id, tx);
        rx
    }

    pub fn register_modify(
        &self,
        client_order_id: ClientOrderId,
    ) -> oneshot::Receiver<ManualActionAck> {
        let (tx, rx) = oneshot::channel();
        self.inner.borrow_mut().modify_acks.insert(
            client_order_id,
            PendingBridgeModifyWaiter {
                tx,
                command_id: None,
            },
        );
        rx
    }

    pub fn try_register_modify(
        &self,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let mut inner = self.inner.borrow_mut();
        if inner.modify_acks.contains_key(&client_order_id) {
            anyhow::bail!(
                "Order {client_order_id} already has an unconfirmed modify awaiting venue acknowledgment"
            );
        }
        let (tx, rx) = oneshot::channel();
        inner.modify_acks.insert(
            client_order_id,
            PendingBridgeModifyWaiter {
                tx,
                command_id: None,
            },
        );
        Ok(rx)
    }

    pub fn bind_modify_command_id(&self, client_order_id: &ClientOrderId, command_id: UUID4) {
        if let Some(waiter) = self.inner.borrow_mut().modify_acks.get_mut(client_order_id) {
            waiter.command_id = Some(command_id);
        }
    }

    pub fn cancel_modify(&self, client_order_id: &ClientOrderId) {
        self.inner.borrow_mut().modify_acks.remove(client_order_id);
    }

    pub fn resolve_order(&self, client_order_id: &ClientOrderId, ack: ManualOrderAck) {
        if let Some(tx) = self.inner.borrow_mut().order_acks.remove(client_order_id) {
            let _ = tx.send(ack);
        }
    }

    pub fn resolve_cancel(&self, client_order_id: &ClientOrderId, ack: ManualActionAck) {
        if let Some(tx) = self.inner.borrow_mut().cancel_acks.remove(client_order_id) {
            let _ = tx.send(ack);
        }
    }

    pub fn resolve_modify(&self, client_order_id: &ClientOrderId, ack: ManualActionAck) {
        if let Some(waiter) = self.inner.borrow_mut().modify_acks.remove(client_order_id) {
            let _ = waiter.tx.send(ack);
        }
    }

    pub fn resolve_modify_for_update(&self, event: &OrderUpdated) {
        let mut inner = self.inner.borrow_mut();
        let matches = inner
            .modify_acks
            .get(&event.client_order_id)
            .is_some_and(|waiter| {
                waiter
                    .command_id
                    .is_none_or(|id| event.causation_id == Some(id))
            });
        if matches && let Some(waiter) = inner.modify_acks.remove(&event.client_order_id) {
            let _ = waiter.tx.send(ManualActionAck::Confirmed);
        }
    }

    pub fn resolve_modify_for_reject(
        &self,
        client_order_id: &ClientOrderId,
        causation_id: Option<UUID4>,
        ack: ManualActionAck,
    ) {
        let mut inner = self.inner.borrow_mut();
        let matches = inner
            .modify_acks
            .get(client_order_id)
            .is_some_and(|waiter| match waiter.command_id {
                Some(expected) => causation_id == Some(expected),
                None => true,
            });
        if matches && let Some(waiter) = inner.modify_acks.remove(client_order_id) {
            let _ = waiter.tx.send(ack);
        }
    }
}

pub struct ScheduledCommand {
    pub eligible_ts_ns: u64,
    pub command: BufferedStrategyCommand,
}

/// Execution mode distinguishing Live (`LiveNode`) vs Backtest/Replay (`BacktestEngine`).
pub enum BridgeMode {
    /// Asynchronous live/paper mode hosted inside `LiveNode`.
    Live {
        market_tx: mpsc::Sender<BridgeMarketEvent>,
        gaps: [bool; 3],
        bar_tx: Option<mpsc::Sender<Bar>>,
        exec_tx: mpsc::UnboundedSender<StrategyExecutionEvent>,
        waiters: BridgeLiveWaiters,
    },
    /// Synchronous deterministic backtest/replay mode hosted inside `BacktestEngine`.
    Backtest {
        handler: Box<dyn BacktestStepHandler>,
        /// Preserve the hook's decision time even when activation delays its drain.
        startup_decision: Option<UnixNanos>,
        /// Optional simulated submission latency in nanoseconds (default `0`).
        latency_ns: u64,
        /// Strict next-frame command buffer (flushed in Phase A of subsequent frames).
        next_frame_buffer: VecDeque<ScheduledCommand>,
        /// Frame `k`'s book deltas cached during Phase A until Phase B (`on_quote`).
        pending_deltas: Box<HashMap<(InstrumentId, u64), Box<OrderBookDeltas>>>,
        quote_frames: VecDeque<(InstrumentId, u64)>,
        /// Execution events emitted during Phase A (or resting fills) awaiting Phase B delivery.
        pending_exec_events: Vec<StrategyExecutionEvent>,
        /// Commands denied by `RiskAdmissionGate` or local submit failures awaiting Phase B delivery.
        pending_command_rejections: Vec<BacktestCommandRejection>,
        /// Whether this strategy has faulted and should stop processing further frames.
        faulted: bool,
    },
}

/// Unified Nautilus [`Strategy`] + [`DataActor`] bridge for TS strategies.
pub struct VeloStrategyBridge {
    core: StrategyCore,
    strategy_id: StrategyId,
    subscriptions: BridgeSubscriptions,
    warming_up: bool,
    mode: BridgeMode,
    risk_gate: RiskAdmissionGate,
    intent_store: Option<Arc<dyn OrderIntentStore>>,
    telemetry: BridgeTelemetry,
}

impl fmt::Debug for VeloStrategyBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VeloStrategyBridge")
            .field("strategy_id", &self.strategy_id)
            .field("subscriptions", &self.subscriptions)
            .field("telemetry", &self.telemetry)
            .finish()
    }
}

impl VeloStrategyBridge {
    /// Creates a new live/paper `VeloStrategyBridge` ready for `Controller::create_strategy(bridge, true)`.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the public live bridge constructor source-compatible"
    )]
    pub fn new_live(
        strategy_id: StrategyId,
        subscriptions: BridgeSubscriptions,
        market_tx: mpsc::Sender<BridgeMarketEvent>,
        exec_tx: mpsc::UnboundedSender<StrategyExecutionEvent>,
        waiters: BridgeLiveWaiters,
        risk_gate: RiskAdmissionGate,
        intent_store: Option<Arc<dyn OrderIntentStore>>,
        telemetry: BridgeTelemetry,
    ) -> Self {
        let config = StrategyConfig {
            strategy_id: Some(strategy_id),
            order_id_tag: None,
            ..StrategyConfig::default()
        };
        Self {
            core: StrategyCore::new(config),
            strategy_id,
            subscriptions,
            warming_up: false,
            mode: BridgeMode::Live {
                market_tx,
                gaps: [false; 3],
                bar_tx: None,
                exec_tx,
                waiters,
            },
            risk_gate,
            intent_store,
            telemetry,
        }
    }

    /// Attaches a dedicated bounded channel for closed [`Bar`] events in `BridgeMode::Live` so
    /// high-frequency quote/trade/L2 bursts on `market_tx` cannot displace or drop closed candles.
    #[must_use]
    pub fn with_live_bar_sender(mut self, bar_tx: mpsc::Sender<Bar>) -> Self {
        if let BridgeMode::Live {
            bar_tx: ref mut slot,
            ..
        } = self.mode
        {
            *slot = Some(bar_tx);
        }
        self
    }

    fn should_log_drop(count: u64) -> bool {
        count == 1 || count.is_power_of_two() || count.is_multiple_of(1_000)
    }

    fn record_market_event_drop(&self, kind: &'static str) {
        let total = self
            .telemetry
            .market_events_dropped
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if Self::should_log_drop(total) {
            eprintln!(
                "velod bridge: strategy {} dropped {kind} due to backpressure (market_events_dropped={total})",
                self.strategy_id
            );
        }
    }

    fn record_bar_drop(&self) {
        let bars = self.telemetry.bars_dropped.fetch_add(1, Ordering::Relaxed) + 1;
        let total = self
            .telemetry
            .market_events_dropped
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if Self::should_log_drop(bars) {
            eprintln!(
                "velod bridge: strategy {} dropped closed bar due to backpressure (bars_dropped={bars}, market_events_dropped={total})",
                self.strategy_id
            );
        }
    }

    /// Creates a new deterministic backtest/replay `VeloStrategyBridge` ready for `BacktestEngine::add_strategy`.
    #[must_use]
    pub fn new_backtest(
        strategy_id: StrategyId,
        subscriptions: BridgeSubscriptions,
        handler: Box<dyn BacktestStepHandler>,
        latency_ms: u64,
        risk_gate: RiskAdmissionGate,
        telemetry: BridgeTelemetry,
    ) -> Self {
        let config = StrategyConfig {
            strategy_id: Some(strategy_id),
            order_id_tag: None,
            ..StrategyConfig::default()
        };
        Self {
            core: StrategyCore::new(config),
            strategy_id,
            subscriptions,
            warming_up: false,
            mode: BridgeMode::Backtest {
                handler,
                startup_decision: Some(UnixNanos::default()),
                latency_ns: latency_ms.saturating_mul(1_000_000),
                next_frame_buffer: VecDeque::new(),
                pending_deltas: Box::default(),
                quote_frames: VecDeque::new(),
                pending_exec_events: Vec::new(),
                pending_command_rejections: Vec::new(),
                faulted: false,
            },
            risk_gate,
            intent_store: None,
            telemetry,
        }
    }

    /// Returns this bridge's [`StrategyId`].
    #[must_use]
    pub const fn strategy_id(&self) -> StrategyId {
        self.strategy_id
    }

    pub(crate) fn warmup(&mut self, data: &[Data]) -> io::Result<()> {
        self.warming_up = true;
        let BridgeMode::Backtest { handler, .. } = &mut self.mode else {
            unreachable!()
        };
        let sub = &self.subscriptions;
        for event in data {
            let subscribed = match event {
                Data::BookDeltas(d) => sub.book_deltas && d.instrument_id == sub.instrument_id,
                Data::Quote(q) => sub.quotes && q.instrument_id == sub.instrument_id,
                Data::Trade(t) => sub.trades && t.instrument_id == sub.instrument_id,
                Data::Bar(b) => sub.bar_types.contains(&b.bar_type),
                _ => false,
            };
            if subscribed {
                handler.warmup(event)?;
            }
        }
        Ok(())
    }

    pub(crate) fn open_trading_window(&mut self, start: UnixNanos) -> io::Result<()> {
        // Eager hooks ran before playback and can trade on frame zero. Only the
        // deferred hook decides at the active window boundary.
        self.ensure_backtest_started();
        self.start_handler_at(start)?;
        if self.warming_up {
            self.warming_up = false;
            // Nautilus already started this actor while processing pre-roll.
            self.ensure_backtest_started();
        }
        Ok(())
    }

    pub(crate) fn start_handler_at(&mut self, start: UnixNanos) -> io::Result<()> {
        if let BridgeMode::Backtest {
            handler,
            startup_decision,
            ..
        } = &mut self.mode
        {
            handler.open_trading_window()?;
            *startup_decision = Some(start);
        }
        Ok(())
    }

    pub(crate) fn stage_quote_frames(&mut self, frames: &[(InstrumentId, u64)]) {
        if let BridgeMode::Backtest {
            quote_frames,
            pending_deltas,
            ..
        } = &mut self.mode
        {
            pending_deltas.clear();
            quote_frames.clear();
            quote_frames.extend(
                frames
                    .iter()
                    .copied()
                    .filter(|(id, _)| *id == self.subscriptions.instrument_id),
            );
        }
    }

    fn should_deliver_execution_event(&self) -> bool {
        !matches!(&self.mode, BridgeMode::Backtest { faulted: true, .. })
    }

    /// Submits a single order from a live strategy and returns its ACK receiver.
    ///
    /// # Errors
    ///
    /// Returns an error if not in `Live` mode or if Nautilus `Strategy::submit_order` fails.
    pub fn submit_strategy_order(
        &mut self,
        order: OrderAny,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<oneshot::Receiver<ManualOrderAck>> {
        let cid = order.client_order_id();
        let waiters = match &self.mode {
            BridgeMode::Live { waiters, .. } => waiters.clone(),
            BridgeMode::Backtest { .. } => {
                anyhow::bail!("submit_strategy_order is only valid in BridgeMode::Live")
            }
        };
        let rx = waiters.register_order(cid);
        if let Err(err) = Strategy::submit_order(self, order, position_id, client_id, params) {
            waiters.resolve_order(
                &cid,
                ManualOrderAck::Denied {
                    client_order_id: cid,
                    reason: err.to_string(),
                },
            );
            self.risk_gate.release(&cid);
            return Err(err);
        }
        Ok(rx)
    }

    /// Submits an atomic order list from a live strategy and returns ACK receivers.
    ///
    /// # Errors
    ///
    /// Returns an error if not in `Live` mode or if Nautilus `Strategy::submit_order_list` fails.
    pub fn submit_strategy_order_list(
        &mut self,
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>> {
        let waiters = match &self.mode {
            BridgeMode::Live { waiters, .. } => waiters.clone(),
            BridgeMode::Backtest { .. } => {
                anyhow::bail!("submit_strategy_order_list is only valid in BridgeMode::Live")
            }
        };
        let cids: Vec<ClientOrderId> = orders.iter().map(Order::client_order_id).collect();
        let mut receivers = Vec::with_capacity(cids.len());
        for &cid in &cids {
            receivers.push((cid, waiters.register_order(cid)));
        }
        let _intent_list_guard = self.intent_store.as_ref().and_then(|store| {
            orders
                .first()
                .and_then(Order::order_list_id)
                .map(|list_id| store.stage_order_list(list_id, orders.len()))
        });
        if let Err(err) = Strategy::submit_order_list(self, orders, position_id, client_id, params)
        {
            for cid in &cids {
                waiters.resolve_order(
                    cid,
                    ManualOrderAck::Denied {
                        client_order_id: *cid,
                        reason: err.to_string(),
                    },
                );
                self.risk_gate.release(cid);
            }
            return Err(err);
        }
        Ok(receivers)
    }

    // Nautilus resolves a cancel/modify by client ID. Check the cached order
    // against the actual submitted target before any waiter or dispatch.
    fn owns_order(&self, id: InstrumentId, cid: ClientOrderId) -> bool {
        id == self.subscriptions.instrument_id
            && DataActorNative::cache_rc(self)
                .borrow()
                .order(&cid)
                .is_some_and(|order| {
                    order.instrument_id() == id && order.strategy_id() == self.strategy_id
                })
    }

    fn dispatch_backtest_action(
        &mut self,
        id: InstrumentId,
        cid: ClientOrderId,
        pending_event: fn(&OrderEventAny) -> bool,
        dispatch: impl FnOnce(&mut Self) -> Result<(), CommandError>,
    ) -> Result<(), CommandError> {
        if !self.owns_order(id, cid) {
            return Err(CommandError::new(
                "order_not_owned",
                "Order outside the strategy binding",
            ));
        }
        let cache = DataActorNative::cache_rc(self);
        let event_index = {
            let cache = cache.borrow();
            let order = cache
                .order(&cid)
                .filter(|o| !o.is_closed() && !o.is_pending_cancel())
                .ok_or_else(|| {
                    CommandError::new("order_not_open", "Order is closed or pending cancel")
                })?;
            // Nautilus routes local orders directly, without a pending event.
            (!order.is_active_local()).then(|| order.event_count())
        };

        dispatch(self)?;
        // In Nautilus 0.69, invalid transitions also return Ok(()) without
        // sending a command. A non-local dispatch must first append its own
        // pending event. Check its position even if the simulator has already
        // appended a subsequent acknowledgement.
        if let Some(index) = event_index
            && !cache.borrow().order(&cid).is_some_and(|order| {
                order
                    .events()
                    .get(index)
                    .is_some_and(|event| pending_event(event))
            })
        {
            return Err(CommandError::new(
                "order_not_open",
                "Order transition did not dispatch",
            ));
        }
        Ok(())
    }

    /// Cancels an order owned by this live strategy.
    ///
    /// # Errors
    ///
    /// Returns an error if not in `Live` mode or if Nautilus `Strategy::cancel_order` fails.
    pub fn cancel_strategy_order(
        &mut self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let waiters = match &self.mode {
            BridgeMode::Live { waiters, .. } => waiters.clone(),
            BridgeMode::Backtest { .. } => {
                anyhow::bail!("cancel_strategy_order is only valid in BridgeMode::Live")
            }
        };
        anyhow::ensure!(
            self.owns_order(instrument_id, client_order_id),
            "Order outside the strategy binding"
        );
        let rx = waiters.register_cancel(client_order_id);
        Strategy::cancel_order(self, client_order_id, client_id, None)?;
        Ok(rx)
    }

    /// Cancels orders owned by this strategy instance for `instrument_id`.
    ///
    /// # Errors
    ///
    /// Returns an error on an unbound target or if any cancellation fails.
    pub fn cancel_all_strategy_orders(
        &mut self,
        instrument_id: InstrumentId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            instrument_id == self.subscriptions.instrument_id,
            "Instrument outside the strategy binding"
        );
        Strategy::cancel_all_orders(self, instrument_id, None, client_id, true, None)
    }

    /// Modifies an open order owned by this live strategy.
    ///
    /// # Errors
    ///
    /// Returns an error if not in `Live` mode or if Nautilus `Strategy::modify_order` fails.
    pub fn modify_strategy_order(
        &mut self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        quantity: Option<Quantity>,
        price: Option<Price>,
        trigger_price: Option<Price>,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let waiters = match &self.mode {
            BridgeMode::Live { waiters, .. } => waiters.clone(),
            BridgeMode::Backtest { .. } => {
                anyhow::bail!("modify_strategy_order is only valid in BridgeMode::Live")
            }
        };
        anyhow::ensure!(
            self.owns_order(instrument_id, client_order_id),
            "Order outside the strategy binding"
        );
        let rx = waiters.try_register_modify(client_order_id)?;
        if let Err(err) = Strategy::modify_order(
            self,
            client_order_id,
            quantity,
            price,
            trigger_price,
            client_id,
            None,
        ) {
            waiters.cancel_modify(&client_order_id);
            return Err(err);
        }
        Ok(rx)
    }

    fn build_order_report(&self, client_order_id: ClientOrderId) -> Option<OrderStatusReport> {
        let cache = DataActorNative::cache_rc(self);
        let cache = cache.borrow();
        let order = cache.order(&client_order_id)?;
        let account_id = order.account_id()?;
        let venue_order_id = order.venue_order_id().unwrap_or_else(|| {
            nautilus_model::identifiers::VenueOrderId::from(client_order_id.as_str())
        });
        let mut report = OrderStatusReport::new(
            account_id,
            order.instrument_id(),
            Some(client_order_id),
            venue_order_id,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            order.status(),
            order.quantity(),
            order.filled_qty(),
            order.init_event().ts_event,
            order.ts_last(),
            UnixNanos::default(),
            None,
        );
        if let Some(px) = order.price() {
            report = report.with_price(px);
        }
        if let Some(tp) = order.trigger_price() {
            report = report.with_trigger_price(tp);
        }
        if order.is_reduce_only() {
            report = report.with_reduce_only(true);
        }
        if order.is_post_only() {
            report = report.with_post_only(true);
        }
        Some(report)
    }

    fn cleanup_terminal(&self, client_order_id: &ClientOrderId) {
        self.risk_gate.release(client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_modify(
                client_order_id,
                ManualActionAck::Rejected(
                    "Order reached terminal state while modify was pending".to_owned(),
                ),
            );
        }
        if let Some(store) = &self.intent_store {
            let _ = store.remove_order_intent(client_order_id);
        }
    }

    fn push_execution_event(&mut self, event: StrategyExecutionEvent) {
        if !self.should_deliver_execution_event() {
            return;
        }
        self.telemetry
            .execution_events_seen
            .fetch_add(1, Ordering::Relaxed);
        match &mut self.mode {
            BridgeMode::Live { exec_tx, .. } => {
                let _ = exec_tx.send(event);
            }
            BridgeMode::Backtest {
                pending_exec_events,
                faulted,
                ..
            } => {
                if !*faulted {
                    pending_exec_events.push(event);
                }
            }
        }
    }

    /// Returns `true` when this backtest/replay bridge is faulted or paused via `strat pause`.
    #[must_use]
    pub fn is_backtest_paused(&self) -> bool {
        match &self.mode {
            BridgeMode::Backtest {
                handler, faulted, ..
            } => *faulted || handler.is_paused(),
            BridgeMode::Live { .. } => false,
        }
    }

    fn ensure_backtest_started(&mut self) -> bool {
        self.drain_committed_startup_commands();
        true
    }

    fn drain_committed_startup_commands(&mut self) {
        let (decision, startup_cmds) = match &mut self.mode {
            BridgeMode::Backtest {
                handler,
                startup_decision,
                faulted: false,
                ..
            } => {
                let Some(decision) = startup_decision.take() else {
                    return;
                };
                (decision, handler.take_startup_commands())
            }
            _ => return,
        };
        if !startup_cmds.is_empty() {
            self.enqueue_backtest_output(
                decision.as_u64(),
                BacktestStepOutput {
                    commands: startup_cmds,
                    faulted: None,
                },
            );
        }
    }

    /// Phase A helper for `BridgeMode::Backtest`: flushes every command in `next_frame_buffer`
    /// whose `eligible_ts_ns <= current_ts_ns` against frame `k`'s newly applied order book.
    fn flush_backtest_next_frame_buffer(&mut self, current_ts_ns: u64) {
        if !self.ensure_backtest_started() {
            return;
        }
        if self.is_backtest_paused() {
            return;
        }
        let mut due = Vec::new();
        if let BridgeMode::Backtest {
            next_frame_buffer, ..
        } = &mut self.mode
        {
            while let Some(front) = next_frame_buffer.front() {
                if front.eligible_ts_ns <= current_ts_ns {
                    due.push(next_frame_buffer.pop_front().unwrap().command);
                } else {
                    break;
                }
            }
            self.telemetry
                .pending_unsubmitted_commands
                .store(next_frame_buffer.len() as u64, Ordering::Relaxed);
        }

        for cmd in due {
            match cmd {
                BufferedStrategyCommand::SubmitOrder {
                    order,
                    position_id,
                    params,
                    ..
                } => {
                    let cid = order.client_order_id();
                    if let Err(err) = Strategy::submit_order(self, order, position_id, None, params)
                    {
                        eprintln!("velod bridge: backtest submit_order {cid} failed: {err}");
                        self.risk_gate.release(&cid);
                        if let BridgeMode::Backtest {
                            pending_command_rejections,
                            ..
                        } = &mut self.mode
                        {
                            pending_command_rejections.push(BacktestCommandRejection {
                                client_order_ids: vec![cid],
                                error: CommandError::new("order_submit_failed", err.to_string()),
                            });
                        }
                    }
                }
                BufferedStrategyCommand::SubmitOrderList {
                    orders,
                    position_id,
                    params,
                    ..
                } => {
                    let cids: Vec<ClientOrderId> =
                        orders.iter().map(Order::client_order_id).collect();
                    if let Err(err) =
                        Strategy::submit_order_list(self, orders, position_id, None, params)
                    {
                        eprintln!("velod bridge: backtest submit_order_list failed: {err}");
                        for cid in &cids {
                            self.risk_gate.release(cid);
                        }
                        if let BridgeMode::Backtest {
                            pending_command_rejections,
                            ..
                        } = &mut self.mode
                        {
                            pending_command_rejections.push(BacktestCommandRejection {
                                client_order_ids: cids,
                                error: CommandError::new("order_submit_failed", err.to_string()),
                            });
                        }
                    }
                }
                BufferedStrategyCommand::CancelOrder {
                    instrument_id,
                    client_order_id,
                    receipt,
                } => {
                    receipt.get_or_init(|| {
                        self.dispatch_backtest_action(
                            instrument_id,
                            client_order_id,
                            |event| matches!(event, OrderEventAny::PendingCancel(_)),
                            |bridge| {
                                Strategy::cancel_order(bridge, client_order_id, None, None).map_err(
                                    |err| CommandError::new("cancel_failed", err.to_string()),
                                )
                            },
                        )
                    });
                }
                BufferedStrategyCommand::CancelAllOrders { instrument_id } => {
                    if instrument_id != self.subscriptions.instrument_id {
                        continue;
                    }
                    if let Err(err) = self.cancel_all_strategy_orders(instrument_id, None) {
                        eprintln!(
                            "velod bridge: backtest cancel_all_orders {instrument_id} failed: {err}"
                        );
                    }
                }
                BufferedStrategyCommand::ModifyOrder {
                    instrument_id,
                    client_order_id,
                    receipt,
                    quantity,
                    price,
                    trigger_price,
                } => {
                    receipt.get_or_init(|| {
                        self.dispatch_backtest_action(
                            instrument_id,
                            client_order_id,
                            |event| matches!(event, OrderEventAny::PendingUpdate(_)),
                            |bridge| {
                                Strategy::modify_order(
                                    bridge,
                                    client_order_id,
                                    quantity,
                                    price,
                                    trigger_price,
                                    None,
                                    None,
                                )
                                .map_err(|err| CommandError::new("amend_failed", err.to_string()))
                            },
                        )
                    });
                }
            }
        }
    }

    /// Phase B helper for `BridgeMode::Backtest`: buffers commands emitted during frame `k`
    /// into `next_frame_buffer` and reserves exposure in `RiskAdmissionGate` immediately so
    /// multiple orders within frame `k` cannot exceed `max_market_exposure` (Invariant #5).
    fn enqueue_backtest_output(&mut self, frame_ts_ns: u64, output: BacktestStepOutput) {
        if let Some(err) = output.faulted {
            *self.telemetry.fault.lock().unwrap() = Some(err);
            if let BridgeMode::Backtest {
                faulted,
                pending_deltas,
                pending_exec_events,
                pending_command_rejections,
                ..
            } = &mut self.mode
            {
                *faulted = true;
                pending_deltas.clear();
                pending_exec_events.clear();
                pending_command_rejections.clear();
            }
            self.release_buffered_backtest_reservations();
            self.telemetry
                .pending_unsubmitted_commands
                .store(0, Ordering::Relaxed);
            return;
        }

        let cache_rc = DataActorNative::cache_rc(self);
        let latency_ns = match &self.mode {
            BridgeMode::Backtest {
                latency_ns,
                faulted: false,
                ..
            } => *latency_ns,
            _ => return,
        };
        let eligible_ts_ns = eligible_at(frame_ts_ns, latency_ns);

        for cmd in output.commands {
            // Check & reserve risk for order-creating commands BEFORE buffering into next_frame_buffer
            let (risk_check, cmd_cids) = match &cmd {
                BufferedStrategyCommand::SubmitOrder { order, risk, .. } => {
                    let cache = cache_rc.borrow();
                    (
                        self.risk_gate.admit_with_leg_count(&cache, risk, 1),
                        vec![order.client_order_id()],
                    )
                }
                BufferedStrategyCommand::SubmitOrderList { orders, risk, .. } => {
                    let cache = cache_rc.borrow();
                    (
                        self.risk_gate
                            .admit_with_leg_count(&cache, risk, orders.len()),
                        orders.iter().map(Order::client_order_id).collect(),
                    )
                }
                _ => (Ok(()), Vec::new()),
            };
            if let Err(err) = risk_check {
                eprintln!(
                    "velod bridge: backtest strategy {} command denied by RiskAdmissionGate: {}",
                    self.strategy_id, err.message
                );
                if let BridgeMode::Backtest {
                    pending_command_rejections,
                    ..
                } = &mut self.mode
                {
                    pending_command_rejections.push(BacktestCommandRejection {
                        client_order_ids: cmd_cids,
                        error: err,
                    });
                }
                continue;
            }
            if let BridgeMode::Backtest {
                next_frame_buffer, ..
            } = &mut self.mode
            {
                next_frame_buffer.push_back(ScheduledCommand {
                    eligible_ts_ns,
                    command: cmd,
                });
                self.telemetry
                    .pending_unsubmitted_commands
                    .store(next_frame_buffer.len() as u64, Ordering::Relaxed);
            }
        }
    }

    /// Releases every `RiskAdmissionGate` exposure reservation held by unsubmitted commands in
    /// `next_frame_buffer` (called on stop/drop so abandoned final-frame or 0-frame commands
    /// never leak exposure into subsequent historical runs on the same daemon).
    fn release_buffered_backtest_reservations(&mut self) {
        if let BridgeMode::Backtest {
            next_frame_buffer, ..
        } = &mut self.mode
        {
            for scheduled in next_frame_buffer.drain(..) {
                match scheduled.command {
                    BufferedStrategyCommand::SubmitOrder { order, .. } => {
                        self.risk_gate.release(&order.client_order_id());
                    }
                    BufferedStrategyCommand::SubmitOrderList { orders, .. } => {
                        for order in orders {
                            self.risk_gate.release(&order.client_order_id());
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// Explicitly settles and tears down a mounted backtest/replay strategy when a historical run
    /// finishes with 0 data frames (`BacktestEngine::run` / `end` never started or stopped actors).
    pub fn finish_unstarted_backtest(&mut self) {
        self.release_buffered_backtest_reservations();
        if let BridgeMode::Backtest {
            handler,
            pending_exec_events,
            pending_command_rejections,
            faulted,
            ..
        } = &mut self.mode
        {
            let _ = handler.take_startup_commands();
            let trailing = std::mem::take(pending_exec_events);
            let trailing_rejections = std::mem::take(pending_command_rejections);
            if !*faulted {
                handler.on_finish_with_context(trailing, trailing_rejections);
            }
            *faulted = true;
        }
    }

    /// Runs any pending out-of-band controls (such as `strat set` or `strat cmd`) on a mounted
    /// backtest/replay strategy strictly between frames.
    pub fn poll_backtest_controls(&mut self, ts_ns: u64) {
        if !self.ensure_backtest_started() {
            return;
        }
        let cache_rc = self.core.cache_rc();
        let output = match &mut self.mode {
            BridgeMode::Backtest {
                handler, faulted, ..
            } if !*faulted => {
                let cache_ref = cache_rc.borrow();
                handler.poll_controls(&cache_ref, ts_ns)
            }
            _ => return,
        };
        if !output.commands.is_empty() || output.faulted.is_some() {
            self.enqueue_backtest_output(ts_ns, output);
        }
    }

    /// Cleanly stops and detaches a mounted backtest/replay strategy.
    pub fn detach_backtest(&mut self) {
        self.finish_unstarted_backtest();
    }
}

/// Strictly later than decision time even at zero latency.
pub(crate) fn eligible_at(decision_ns: u64, latency_ns: u64) -> u64 {
    decision_ns.saturating_add(latency_ns.max(1))
}

fn take_frame(
    pending: &mut HashMap<(InstrumentId, u64), Box<OrderBookDeltas>>,
    key: (InstrumentId, u64),
    quote: &QuoteTick,
) -> Option<Box<OrderBookDeltas>> {
    if key.0 != quote.instrument_id {
        return None;
    }
    let book = pending.get(&key)?;
    if book.instrument_id != key.0 || book.sequence != key.1 || book.ts_event != quote.ts_event {
        return None;
    }
    pending.remove(&key)
}

impl DataActor for VeloStrategyBridge {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let inst = self.subscriptions.instrument_id;
        let is_backtest = matches!(self.mode, BridgeMode::Backtest { .. });

        // In Backtest mode, ALWAYS subscribe to both book_deltas and quotes to drive the
        // two-phase frame boundary (`on_book_deltas` Phase A + `on_quote` Phase B).
        if is_backtest || self.subscriptions.book_deltas {
            self.subscribe_book_deltas(inst, BookType::L2_MBP, None, None, false, None);
        }
        if is_backtest || self.subscriptions.quotes {
            self.subscribe_quotes(inst, None, None);
        }
        if self.subscriptions.trades {
            self.subscribe_trades(inst, None, None);
        }
        for bar_type in self.subscriptions.bar_types.clone() {
            self.subscribe_bars(bar_type, None, None);
        }
        if !self.warming_up {
            self.ensure_backtest_started();
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let inst = self.subscriptions.instrument_id;
        let is_backtest = matches!(self.mode, BridgeMode::Backtest { .. });

        if let BridgeMode::Backtest {
            next_frame_buffer, ..
        } = &mut self.mode
        {
            // Final-frame guarantee: do NOT submit buffered commands when engine stops!
            self.telemetry
                .pending_unsubmitted_commands
                .store(next_frame_buffer.len() as u64, Ordering::Relaxed);
        }
        self.release_buffered_backtest_reservations();

        if is_backtest || self.subscriptions.book_deltas {
            self.unsubscribe_book_deltas(inst, None, None);
        }
        if is_backtest || self.subscriptions.quotes {
            self.unsubscribe_quotes(inst, None, None);
        }
        if self.subscriptions.trades {
            self.unsubscribe_trades(inst, None, None);
        }
        for bar_type in self.subscriptions.bar_types.clone() {
            self.unsubscribe_bars(bar_type, None, None);
        }
        if let BridgeMode::Backtest {
            handler,
            pending_exec_events,
            pending_command_rejections,
            faulted: false,
            ..
        } = &mut self.mode
        {
            let trailing = std::mem::take(pending_exec_events);
            let trailing_rejections = std::mem::take(pending_command_rejections);
            handler.on_finish_with_context(trailing, trailing_rejections);
        }
        Ok(())
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        if self.warming_up || deltas.instrument_id != self.subscriptions.instrument_id {
            return Ok(());
        }
        self.telemetry
            .book_deltas_seen
            .fetch_add(1, Ordering::Relaxed);

        match &mut self.mode {
            BridgeMode::Live {
                market_tx, gaps, ..
            } => {
                if self.subscriptions.book_deltas
                    && enqueue_market(
                        market_tx,
                        &mut gaps[0],
                        BridgeMarketEvent::BookDeltas(Box::new(deltas.clone())),
                    )
                {
                    self.record_market_event_drop("book_deltas");
                }
            }
            BridgeMode::Backtest { faulted, .. } => {
                if *faulted {
                    return Ok(());
                }
                let ts_ns = deltas.ts_event.as_u64();
                // Phase A: flush prior-frame commands against frame k's newly applied book!
                self.flush_backtest_next_frame_buffer(ts_ns);
                if let BridgeMode::Backtest {
                    pending_deltas,
                    quote_frames,
                    ..
                } = &mut self.mode
                    && !quote_frames.is_empty()
                {
                    pending_deltas.insert(
                        (deltas.instrument_id, deltas.sequence),
                        Box::new(deltas.clone()),
                    );
                }
            }
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if self.warming_up || quote.instrument_id != self.subscriptions.instrument_id {
            return Ok(());
        }
        self.telemetry.quotes_seen.fetch_add(1, Ordering::Relaxed);

        match &mut self.mode {
            BridgeMode::Live {
                market_tx, gaps, ..
            } => {
                if self.subscriptions.quotes
                    && enqueue_market(market_tx, &mut gaps[1], BridgeMarketEvent::Quote(*quote))
                {
                    self.record_market_event_drop("quote");
                }
            }
            BridgeMode::Backtest { faulted, .. } => {
                let ts_ns = quote.ts_init.as_u64();
                let blocked = *faulted;
                let paired = match &mut self.mode {
                    BridgeMode::Backtest {
                        pending_deltas,
                        quote_frames,
                        ..
                    } => {
                        let pair = quote_frames
                            .front()
                            .copied()
                            .and_then(|key| take_frame(pending_deltas, key, quote));
                        if pair.is_some() {
                            quote_frames.pop_front();
                        }
                        pair
                    }
                    _ => None,
                };
                if blocked || !self.ensure_backtest_started() {
                    return Ok(());
                }
                let wants_deltas = self.subscriptions.book_deltas;
                let wants_quotes = self.subscriptions.quotes;
                let cache_rc = self.core.cache_rc();
                let output = match &mut self.mode {
                    BridgeMode::Backtest {
                        handler,
                        pending_exec_events,
                        pending_command_rejections,
                        faulted,
                        ..
                    } => {
                        if *faulted {
                            return Ok(());
                        }
                        let deltas_for_ts = paired.filter(|_| wants_deltas);
                        let exec_events = std::mem::take(pending_exec_events);
                        let rejected_commands = std::mem::take(pending_command_rejections);
                        let input = BacktestStepInput {
                            ts_event_ns: ts_ns,
                            execution_events: exec_events,
                            rejected_commands,
                            book_deltas: deltas_for_ts,
                            quote: wants_quotes.then_some(*quote),
                            trade: None,
                            bar: None,
                        };
                        let cache_ref = cache_rc.borrow();
                        handler.on_step_with_cache(input, &cache_ref)
                    }
                    BridgeMode::Live { .. } => return Ok(()),
                };

                self.enqueue_backtest_output(ts_ns, output);
            }
        }
        Ok(())
    }

    fn on_trade(&mut self, tick: &TradeTick) -> anyhow::Result<()> {
        if self.warming_up || tick.instrument_id != self.subscriptions.instrument_id {
            return Ok(());
        }
        self.telemetry.trades_seen.fetch_add(1, Ordering::Relaxed);

        match &mut self.mode {
            BridgeMode::Live {
                market_tx, gaps, ..
            } => {
                if self.subscriptions.trades
                    && enqueue_market(market_tx, &mut gaps[2], BridgeMarketEvent::Trade(*tick))
                {
                    self.record_market_event_drop("trade");
                }
            }
            BridgeMode::Backtest { .. } => {
                if !self.subscriptions.trades {
                    return Ok(());
                }
                if !self.ensure_backtest_started() {
                    return Ok(());
                }
                let ts_ns = tick.ts_init.as_u64();
                let cache_rc = self.core.cache_rc();
                let output = match &mut self.mode {
                    BridgeMode::Backtest {
                        handler,
                        pending_exec_events,
                        pending_command_rejections,
                        faulted,
                        ..
                    } => {
                        if *faulted {
                            return Ok(());
                        }
                        let exec_events = std::mem::take(pending_exec_events);
                        let rejected_commands = std::mem::take(pending_command_rejections);
                        let input = BacktestStepInput {
                            ts_event_ns: ts_ns,
                            execution_events: exec_events,
                            rejected_commands,
                            book_deltas: None,
                            quote: None,
                            trade: Some(*tick),
                            bar: None,
                        };
                        let cache_ref = cache_rc.borrow();
                        handler.on_step_with_cache(input, &cache_ref)
                    }
                    BridgeMode::Live { .. } => return Ok(()),
                };
                self.enqueue_backtest_output(ts_ns, output);
            }
        }
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        if self.warming_up || !self.subscriptions.bar_types.contains(&bar.bar_type) {
            return Ok(());
        }
        self.telemetry.bars_seen.fetch_add(1, Ordering::Relaxed);

        match &mut self.mode {
            BridgeMode::Live {
                market_tx, bar_tx, ..
            } => {
                let dropped = if let Some(tx) = bar_tx {
                    tx.try_send(*bar).is_err()
                } else {
                    market_tx.try_send(BridgeMarketEvent::Bar(*bar)).is_err()
                };
                if dropped {
                    self.record_bar_drop();
                }
            }
            BridgeMode::Backtest { .. } => {
                if !self.ensure_backtest_started() {
                    return Ok(());
                }
                if bar.ts_init < bar.ts_event {
                    return Ok(());
                }
                let ts_ns = bar.ts_init.as_u64();
                let cache_rc = self.core.cache_rc();
                let output = match &mut self.mode {
                    BridgeMode::Backtest {
                        handler,
                        pending_exec_events,
                        pending_command_rejections,
                        faulted,
                        ..
                    } => {
                        if *faulted {
                            return Ok(());
                        }
                        let exec_events = std::mem::take(pending_exec_events);
                        let rejected_commands = std::mem::take(pending_command_rejections);
                        let input = BacktestStepInput {
                            ts_event_ns: ts_ns,
                            execution_events: exec_events,
                            rejected_commands,
                            book_deltas: None,
                            quote: None,
                            trade: None,
                            bar: Some(*bar),
                        };
                        let cache_ref = cache_rc.borrow();
                        handler.on_step_with_cache(input, &cache_ref)
                    }
                    BridgeMode::Live { .. } => return Ok(()),
                };
                self.enqueue_backtest_output(ts_ns, output);
            }
        }
        Ok(())
    }
}

nautilus_strategy!(VeloStrategyBridge, {
    fn on_order_denied(&mut self, event: OrderDenied) {
        self.cleanup_terminal(&event.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &event.client_order_id,
                ManualOrderAck::Denied {
                    client_order_id: event.client_order_id,
                    reason: event.reason.to_string(),
                },
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderDenied(event));
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.cleanup_terminal(&event.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &event.client_order_id,
                ManualOrderAck::Rejected {
                    client_order_id: event.client_order_id,
                    reason: event.reason.to_string(),
                },
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderRejected(event));
    }

    fn on_order_accepted(&mut self, event: OrderAccepted) {
        self.risk_gate.release(&event.client_order_id);
        let is_immediate_tif = DataActorNative::cache_rc(self)
            .borrow()
            .order(&event.client_order_id)
            .is_some_and(|o| {
                matches!(
                    o.time_in_force(),
                    nautilus_model::enums::TimeInForce::Ioc
                        | nautilus_model::enums::TimeInForce::Fok
                )
            });
        let report = self.build_order_report(event.client_order_id);
        if !is_immediate_tif && let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &event.client_order_id,
                ManualOrderAck::Accepted {
                    client_order_id: event.client_order_id,
                    venue_order_id: event.venue_order_id,
                    report,
                },
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderAccepted(event));
    }

    fn on_order_triggered(&mut self, event: OrderTriggered) {
        self.push_execution_event(StrategyExecutionEvent::OrderTriggered(event));
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        let (is_closed, is_fully_filled, is_immediate_tif) = DataActorNative::cache_rc(self)
            .borrow()
            .order(&event.client_order_id)
            .map_or((false, false, false), |o| {
                (
                    o.status() == OrderStatus::Filled || o.is_closed(),
                    o.status() == OrderStatus::Filled,
                    matches!(
                        o.time_in_force(),
                        nautilus_model::enums::TimeInForce::Ioc
                            | nautilus_model::enums::TimeInForce::Fok
                    ),
                )
            });
        if is_closed {
            self.cleanup_terminal(&event.client_order_id);
        }
        let report = self.build_order_report(event.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            if is_fully_filled {
                waiters.resolve_order(
                    &event.client_order_id,
                    ManualOrderAck::Filled {
                        client_order_id: event.client_order_id,
                        venue_order_id: event.venue_order_id,
                        report,
                    },
                );
            } else if !is_immediate_tif {
                // Resting order partially filled immediately: report as Accepted (working),
                // NOT fully Filled. Immediate-TIF partial fills wait for remaining fill or
                // terminal OrderCanceled/OrderExpired!
                waiters.resolve_order(
                    &event.client_order_id,
                    ManualOrderAck::Accepted {
                        client_order_id: event.client_order_id,
                        venue_order_id: event.venue_order_id,
                        report,
                    },
                );
            }
        }
        self.push_execution_event(StrategyExecutionEvent::OrderFilled(event.clone()));
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        self.cleanup_terminal(&event.client_order_id);
        let report = self.build_order_report(event.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &event.client_order_id,
                ManualOrderAck::Canceled {
                    client_order_id: event.client_order_id,
                    venue_order_id: event.venue_order_id,
                    report,
                },
            );
            waiters.resolve_cancel(&event.client_order_id, ManualActionAck::Confirmed);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderCanceled(*event));
    }

    fn on_order_expired(&mut self, event: OrderExpired) {
        self.cleanup_terminal(&event.client_order_id);
        let report = self.build_order_report(event.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &event.client_order_id,
                ManualOrderAck::Canceled {
                    client_order_id: event.client_order_id,
                    venue_order_id: event.venue_order_id,
                    report,
                },
            );
        }
    }

    fn on_order_cancel_rejected(&mut self, event: OrderCancelRejected) {
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_cancel(
                &event.client_order_id,
                ManualActionAck::Rejected(event.reason.to_string()),
            );
        }
    }

    fn on_order_cancel_denied(&mut self, event: OrderCancelDenied) {
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_cancel(
                &event.client_order_id,
                ManualActionAck::Rejected(event.reason.to_string()),
            );
        }
    }

    fn on_order_pending_update(&mut self, event: OrderPendingUpdate) {
        if let Some(command_id) = event.causation_id {
            self.risk_gate
                .bind_amend_command_id(&event.client_order_id, command_id);
            if let BridgeMode::Live { waiters, .. } = &self.mode {
                waiters.bind_modify_command_id(&event.client_order_id, command_id);
            }
        }
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        match self.risk_gate.try_release_amend_overlap_for_update(&event) {
            crate::risk_gate::AmendEventMatch::Matched => {
                if let BridgeMode::Live { waiters, .. } = &self.mode {
                    waiters.resolve_modify(&event.client_order_id, ManualActionAck::Confirmed);
                }
            }
            crate::risk_gate::AmendEventMatch::Mismatch => {}
            crate::risk_gate::AmendEventMatch::NoReservation => {
                if let BridgeMode::Live { waiters, .. } = &self.mode {
                    waiters.resolve_modify_for_update(&event);
                }
            }
        }
    }

    fn on_order_modify_rejected(&mut self, event: OrderModifyRejected) {
        let ack = ManualActionAck::Rejected(event.reason.to_string());
        match self.risk_gate.try_release_amend_overlap_for_reject(
            &event.client_order_id,
            event.causation_id,
            event.venue_order_id,
        ) {
            crate::risk_gate::AmendEventMatch::Matched => {
                if let BridgeMode::Live { waiters, .. } = &self.mode {
                    waiters.resolve_modify(&event.client_order_id, ack);
                }
            }
            crate::risk_gate::AmendEventMatch::Mismatch => {}
            crate::risk_gate::AmendEventMatch::NoReservation => {
                if let BridgeMode::Live { waiters, .. } = &self.mode {
                    waiters.resolve_modify_for_reject(
                        &event.client_order_id,
                        event.causation_id,
                        ack,
                    );
                }
            }
        }
    }

    fn on_order_modify_denied(&mut self, event: OrderModifyDenied) {
        let ack = ManualActionAck::Rejected(event.reason.to_string());
        match self.risk_gate.try_release_amend_overlap_for_reject(
            &event.client_order_id,
            event.causation_id,
            event.venue_order_id,
        ) {
            crate::risk_gate::AmendEventMatch::Matched => {
                if let BridgeMode::Live { waiters, .. } = &self.mode {
                    waiters.resolve_modify(&event.client_order_id, ack);
                }
            }
            crate::risk_gate::AmendEventMatch::Mismatch => {}
            crate::risk_gate::AmendEventMatch::NoReservation => {
                if let BridgeMode::Live { waiters, .. } = &self.mode {
                    waiters.resolve_modify_for_reject(
                        &event.client_order_id,
                        event.causation_id,
                        ack,
                    );
                }
            }
        }
    }

    fn on_position_opened(&mut self, event: PositionOpened) {
        self.push_execution_event(StrategyExecutionEvent::PositionOpened(event));
    }

    fn on_position_changed(&mut self, event: PositionChanged) {
        self.push_execution_event(StrategyExecutionEvent::PositionChanged(event));
    }

    fn on_position_closed(&mut self, event: PositionClosed) {
        self.push_execution_event(StrategyExecutionEvent::PositionClosed(event));
    }
});

impl Drop for VeloStrategyBridge {
    fn drop(&mut self) {
        self.release_buffered_backtest_reservations();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interleaved_quote_cannot_consume_another_instruments_sequence() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut pending = HashMap::new();
        for seq in [1, 2] {
            let clear = nautilus_model::data::OrderBookDelta::clear(btc, seq, 10.into(), 10.into());
            pending.insert((btc, seq), Box::new(OrderBookDeltas::new(btc, vec![clear])));
        }
        let clear = nautilus_model::data::OrderBookDelta::clear(eth, 1, 10.into(), 10.into());
        pending.insert((eth, 1), Box::new(OrderBookDeltas::new(eth, vec![clear])));
        assert!(take_frame(&mut pending, (eth, 2), &sample_quote(eth, 10)).is_none());
        assert!(take_frame(&mut pending, (btc, 1), &sample_quote(btc, 9)).is_none());
        assert!(take_frame(&mut pending, (btc, 1), &sample_quote(eth, 10)).is_none());
        assert_eq!(
            take_frame(&mut pending, (btc, 2), &sample_quote(btc, 10))
                .unwrap()
                .sequence,
            2
        );
        assert!(take_frame(&mut pending, (btc, 2), &sample_quote(btc, 10)).is_none());
        assert_eq!(
            take_frame(&mut pending, (eth, 1), &sample_quote(eth, 10))
                .unwrap()
                .instrument_id,
            eth
        );
        assert_eq!(
            take_frame(&mut pending, (btc, 1), &sample_quote(btc, 10))
                .unwrap()
                .sequence,
            1
        );
        assert!(pending.is_empty());
        assert_eq!(eligible_at(10, 0), 11);
        assert_eq!(eligible_at(10, 5), 15);
    }

    fn sample_quote(inst: InstrumentId, ts: u64) -> QuoteTick {
        QuoteTick::new(
            inst,
            Price::from("100.0"),
            Price::from("101.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            ts.into(),
            ts.into(),
        )
    }

    fn sample_bar(bar_type: BarType, ts: u64) -> Bar {
        Bar::new(
            bar_type,
            Price::from("100.0"),
            Price::from("101.0"),
            Price::from("99.0"),
            Price::from("100.5"),
            Quantity::from("1.5"),
            ts.into(),
            ts.into(),
        )
    }

    #[test]
    fn dedicated_bar_channel_isolates_bars_from_quote_backpressure_and_counts_bar_drops() {
        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let bar_type = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let (market_tx, mut market_rx) = mpsc::channel(2);
        let (bar_tx, mut bar_rx) = mpsc::channel(3);
        let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
        let telemetry = BridgeTelemetry::default();

        let mut bridge = VeloStrategyBridge::new_live(
            StrategyId::from("VELO-STRAT-TEST-1"),
            BridgeSubscriptions {
                instrument_id: inst,
                quotes: true,
                trades: false,
                book_deltas: false,
                bar_types: vec![bar_type],
            },
            market_tx,
            exec_tx,
            BridgeLiveWaiters::new(),
            RiskAdmissionGate::in_memory(None, None),
            None,
            telemetry.clone(),
        )
        .with_live_bar_sender(bar_tx);

        // Overflow market_tx (capacity 2) with 6 quotes -> 4 quotes dropped, 0 bars dropped.
        for i in 0..6u64 {
            bridge.on_quote(&sample_quote(inst, i + 1)).unwrap();
        }
        assert_eq!(telemetry.quotes_seen.load(Ordering::Relaxed), 6);
        assert_eq!(telemetry.market_events_dropped.load(Ordering::Relaxed), 4);
        assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 0);

        // Closed bars still queue cleanly onto dedicated bar_tx despite full market_tx.
        for i in 0..3u64 {
            bridge
                .on_bar(&sample_bar(bar_type, (i + 1) * 60_000_000_000))
                .unwrap();
        }
        assert_eq!(telemetry.bars_seen.load(Ordering::Relaxed), 3);
        assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 0);
        assert_eq!(telemetry.market_events_dropped.load(Ordering::Relaxed), 4);

        // Exceeding dedicated bar_tx capacity (3) increments both bars_dropped and market_events_dropped.
        for i in 3..5u64 {
            bridge
                .on_bar(&sample_bar(bar_type, (i + 1) * 60_000_000_000))
                .unwrap();
        }
        assert_eq!(telemetry.bars_seen.load(Ordering::Relaxed), 5);
        assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 2);
        assert_eq!(telemetry.market_events_dropped.load(Ordering::Relaxed), 6);

        // Verify the 3 queued bars arrive in FIFO order and market_rx holds the 2 queued quotes.
        for i in 0..3u64 {
            let bar = bar_rx.try_recv().expect("queued bar");
            assert_eq!(bar.ts_event.as_u64(), (i + 1) * 60_000_000_000);
        }
        assert!(bar_rx.try_recv().is_err());
        assert!(matches!(
            market_rx.try_recv(),
            Ok(BridgeMarketEvent::Quote(_))
        ));
        assert!(matches!(
            market_rx.try_recv(),
            Ok(BridgeMarketEvent::Quote(_))
        ));
        assert!(market_rx.try_recv().is_err());
    }

    #[test]
    fn live_bridge_without_dedicated_bar_sender_counts_bar_drops_on_market_overflow() {
        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let bar_type = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let (market_tx, mut market_rx) = mpsc::channel(2);
        let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
        let telemetry = BridgeTelemetry::default();

        let mut bridge = VeloStrategyBridge::new_live(
            StrategyId::from("VELO-STRAT-TEST-2"),
            BridgeSubscriptions {
                instrument_id: inst,
                quotes: false,
                trades: false,
                book_deltas: false,
                bar_types: vec![bar_type],
            },
            market_tx,
            exec_tx,
            BridgeLiveWaiters::new(),
            RiskAdmissionGate::in_memory(None, None),
            None,
            telemetry.clone(),
        );

        for i in 0..4u64 {
            bridge
                .on_bar(&sample_bar(bar_type, (i + 1) * 60_000_000_000))
                .unwrap();
        }
        assert_eq!(telemetry.bars_seen.load(Ordering::Relaxed), 4);
        assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 2);
        assert_eq!(telemetry.market_events_dropped.load(Ordering::Relaxed), 2);
        assert!(matches!(
            market_rx.try_recv(),
            Ok(BridgeMarketEvent::Bar(_))
        ));
        assert!(matches!(
            market_rx.try_recv(),
            Ok(BridgeMarketEvent::Bar(_))
        ));
        assert!(market_rx.try_recv().is_err());
    }
}
