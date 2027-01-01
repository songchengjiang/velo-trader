//! Paper trading simulation clients for `--environment paper` hosted inside Nautilus `LiveNode`.

pub mod feed;

use std::{
    any::Any,
    cell::{Cell, RefCell},
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    fmt,
    rc::{Rc, Weak},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
#[cfg(test)]
use nautilus_backtest::config::SimulatedVenueConfig as NautilusSimulatedVenueConfig;
use nautilus_backtest::{exchange::SimulatedExchange, execution_client::BacktestExecutionClient};
use nautilus_common::{
    cache::{Cache, CacheView},
    clients::{DataClient, ExecutionClient},
    clock::{Clock, VirtualClock},
    component::Component,
    factories::{ClientConfig, DataClientFactory, SimulatedExecutionClientFactory},
    live::runner::{get_data_event_sender, get_exec_event_sender},
    messages::{
        DataEvent, ExecutionEvent,
        data::{
            SubscribeFundingRates, SubscribeMarkPrices, SubscribeQuotes, UnsubscribeFundingRates,
            UnsubscribeMarkPrices, UnsubscribeQuotes,
        },
        execution::{
            BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, ModifyOrder,
            QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList, TradingCommand,
        },
    },
    msgbus::{self, MStr, Pattern, TypedHandler},
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
#[cfg(test)]
use nautilus_execution::models::fee::{FeeModelHandle, MakerTakerFeeModel};
use nautilus_model::{
    accounts::AccountAny,
    data::{
        Bar, BarSpecification, BarType, BookOrder, Data, FundingRateUpdate, MarkPriceUpdate,
        OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{
        AccountType, AggregationSource, AggressorSide, BarAggregation, BookAction, OmsType,
        OrderSide, PriceType, RecordFlag,
    },
    events::{AccountState, OrderCancelDenied, OrderDenied, OrderEventAny, OrderModifyDenied},
    identifiers::{
        AccountId, ClientId, InstrumentId, StrategyId, Symbol, TradeId, TraderId, Venue,
    },
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    orderbook::OrderBook,
    orders::Order,
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::{sync::Notify, task::JoinHandle};
use velo_command::{manifest::BarSource, protocol::CommandError};
use velo_live_core::risk_supervisor::{LiveRiskSupervisor, OpeningGate};
use velo_venues::{OrderDenial, OrderGate, SimulatedVenueConfig as VeloSimulatedVenueConfig};
use velo_venues_core::funding::{FundingClock, FundingWindow};

#[derive(Clone, Debug)]
pub struct VeloPaperExecConfig {
    pub account_id: AccountId,
    pub sim_venue: VeloSimulatedVenueConfig,
    pub funding: Option<(FundingWindow, Arc<AtomicBool>)>,
    pub risk_gate: LiveRiskSupervisor,
    pub failure: Rc<RefCell<Option<String>>>,
}
impl ClientConfig for VeloPaperExecConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Debug)]
pub struct VeloPaperExecClientFactory;

impl SimulatedExecutionClientFactory for VeloPaperExecClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        _name: &str,
        config: &dyn ClientConfig,
        cache: Rc<RefCell<Cache>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let cfg = config
            .as_any()
            .downcast_ref::<VeloPaperExecConfig>()
            .ok_or_else(|| anyhow::anyhow!("Invalid config type for VeloPaperExecClientFactory"))?;
        anyhow::ensure!(
            cfg.sim_venue.latency_insert_ms == 0,
            "Paper currently requires latency_insert_ms == 0 (got {} ms). \
             Positive insert latency requires InsertDelay::Buffered so pending orders \
             can be withdrawn before dispatch.",
            cfg.sim_venue.latency_insert_ms
        );
        let funding = cfg
            .funding
            .as_ref()
            .map(|(window, status)| {
                FundingClock::paper(
                    cache.clone(),
                    cfg.sim_venue.venue,
                    cfg.account_id,
                    window.clone(),
                )
                .map(|f| (Rc::new(f), status.clone()))
            })
            .transpose()?;
        let modules = funding
            .iter()
            .map(|(clock, _)| {
                nautilus_backtest::modules::SimulationModuleHandle::from_rc(clock.clone())
            })
            .collect();
        let nautilus_cfg = velo_venues_core::build_simulated_venue_config(
            &cfg.sim_venue,
            velo_venues_core::InsertDelay::Exchange,
            modules,
        )?;
        let mut sim = PaperSimState::new(
            trader_id,
            cfg.account_id,
            cache,
            nautilus_cfg,
            cfg.risk_gate.clone(),
        )?;
        sim.funding = funding;
        sim.host_error = cfg.failure.clone();
        feed::bind(&sim);
        Ok(Box::new(LiveSimulatedPaperClient {
            venue: cfg.sim_venue.venue,
            account_id: cfg.account_id,
            account_type: cfg.sim_venue.account_type,
            base_currency: cfg.sim_venue.base_currency,
            starting_balances: cfg.sim_venue.starting_balances.clone(),
            sim,
            consumer: None,
            funding_timer: None,
            connected: AtomicBool::new(false),
            delays_ms: [
                cfg.sim_venue.latency_insert_ms,
                cfg.sim_venue.latency_update_ms,
                cfg.sim_venue.latency_cancel_ms,
            ],
            quote_subscription_active: false,
        }))
    }
    fn name(&self) -> &'static str {
        "VELO-PAPER-SIM"
    }
    fn config_type(&self) -> &'static str {
        "VeloPaperExecConfig"
    }
}

// LocalSet callbacks cannot await capacity. Losing a market event could
// produce a false fill, so exhaustion permanently fails this simulation.
const PAPER_QUEUE_CAPACITY: usize = 4096;

// The execution engine marks a queued submit as dispatched while the cache
// still says Initialized. The emergency sweep cannot see it in open/inflight.
// Capture both gate generations here, independently of the consumer task.
#[derive(Debug)]
struct PaperOpenings {
    account: OrderGate,
    strategies: std::sync::Mutex<HashMap<String, OrderGate>>,
}

impl OpeningGate for PaperOpenings {
    fn close(&self) {
        self.account.close();
    }
    fn open(&self) {
        self.account.open(self.account.state().generation);
    }
    fn set_strategy_paused(&self, sid: &str, paused: bool) {
        let mut strategies = self.strategies.lock().unwrap();
        if paused {
            strategies
                .entry(sid.to_owned())
                .or_insert_with(|| OrderGate::new(OrderDenial::StrategyInvalidated))
                .close();
        } else if let Some(gate) = strategies.get(sid) {
            gate.open(gate.state().generation);
        }
    }
}

impl PaperOpenings {
    fn opening_owner(command: &TradingCommand) -> Option<StrategyId> {
        // Preserve native list atomicity. Amendments are checked separately
        // for each child. Pure reductions and cancels need no opening gate.
        match command {
            TradingCommand::SubmitOrder(c) if !c.order_init.reduce_only => {
                Some(c.order_init.strategy_id)
            }
            TradingCommand::SubmitOrderList(c) => c
                .order_inits
                .iter()
                .find(|o| !o.reduce_only)
                .map(|o| o.strategy_id),
            _ => None,
        }
    }

    fn generations(&self, command: &TradingCommand) -> Option<(u64, u64)> {
        let Some(owner) = Self::opening_owner(command) else {
            return Some((0, 0));
        };
        // An atomic list cannot use one owner's permission for another leg.
        if let TradingCommand::SubmitOrderList(list) = command
            && list
                .order_inits
                .iter()
                .any(|leg| !leg.reduce_only && leg.strategy_id != owner)
        {
            return None;
        }
        self.for_owner(owner, command.ts_init())
    }

    fn for_owner(&self, sid: StrategyId, created: UnixNanos) -> Option<(u64, u64)> {
        let generation = |gate: &OrderGate| {
            let state = gate.state();
            // Also cover commands still in Nautilus's queue during a halt.
            (state.ready && (state.generation == 0 || created.as_u64() >= state.opened_ns))
                .then_some(state.generation)
        };
        let account = generation(&self.account)?;
        let strategies = self.strategies.lock().unwrap();
        let strategy = strategies.get(sid.as_str()).map_or(Some(0), generation)?;
        Some((account, strategy))
    }
}

// A strategy fault revokes the callback epoch, independently of risk pauses.
// Attach once through the local node bus. Only that Paper account's active
// strategies occupy the map. It owns the only strong reference to each epoch.
type Runs = Rc<RefCell<HashMap<StrategyId, Rc<RunEpoch>>>>;

struct RunEpoch {
    generation: u64,
    current: Arc<AtomicU64>,
    started: UnixNanos,
}

struct RunRequest {
    cache: Rc<RefCell<Cache>>,
    response: RefCell<Option<Runs>>,
}

/// Kept by the strategy host for the lifetime of one Paper run.
pub struct PaperRun {
    strategy: StrategyId,
    epoch: Weak<RunEpoch>,
    runs: Runs,
}

impl PaperRun {
    pub fn bind(
        ctx: &crate::live_host::LiveNodeContext,
        strategy: StrategyId,
        generation: u64,
        current: Arc<AtomicU64>,
    ) -> Result<Self, CommandError> {
        let request = RunRequest {
            cache: ctx.node.cache.clone(),
            response: RefCell::default(),
        };
        msgbus::send_any(
            format!("velo.paper.runs.{}", ctx.account_id).into(),
            &request,
        );
        let runs = request.response.into_inner().ok_or_else(|| {
            CommandError::new("paper_unavailable", "Paper strategy run gate unavailable")
        })?;
        let epoch = Rc::new(RunEpoch {
            generation,
            current,
            started: get_atomic_clock_realtime().get_time_ns(),
        });
        let registration = Rc::downgrade(&epoch);
        runs.borrow_mut().insert(strategy, epoch);
        Ok(Self {
            strategy,
            epoch: registration,
            runs,
        })
    }
}

impl Drop for PaperRun {
    fn drop(&mut self) {
        let mut runs = self.runs.borrow_mut();
        if runs
            .get(&self.strategy)
            .is_some_and(|e| self.epoch.ptr_eq(&Rc::downgrade(e)))
        {
            runs.remove(&self.strategy);
        }
    }
}

enum RunPermit {
    Unmanaged,
    Strategy(Weak<RunEpoch>),
}

impl RunPermit {
    fn current(&self, created: UnixNanos) -> bool {
        match self {
            Self::Unmanaged => true,
            // An absent, dropped or replaced registration cannot be revived by
            // a later run. Also fence older messages still in Nautilus risk.
            Self::Strategy(epoch) => epoch.upgrade().is_some_and(|r| {
                created >= r.started && r.current.load(Ordering::Acquire) == r.generation
            }),
        }
    }
}

struct AmendStamp {
    owner: StrategyId,
    increases: bool,
    generations: Option<(u64, u64)>,
    run: RunPermit,
}

struct PaperCommand {
    command: TradingCommand,
    generations: Option<(u64, u64)>,
    run: RunPermit,
    amendments: Vec<AmendStamp>,
    delay_ms: u64,
    quote: Option<QuoteTick>,
}

enum PaperEvent {
    Quote(QuoteTick),
    Depth(OrderBookDeltas, Option<QuoteTick>),
    Mark(MarkPriceUpdate),
    Trade(TradeTick),
    Command(Box<PaperCommand>),
    Funding(UnixNanos),
}

#[derive(Clone)]
struct PaperSimState {
    events: Rc<RefCell<VecDeque<PaperEvent>>>,
    ready: Rc<Notify>,
    stopping: Rc<Cell<bool>>,
    risk_gate: LiveRiskSupervisor,
    openings: Arc<PaperOpenings>,
    runs: Runs,
    report_failure_logged: Rc<Cell<bool>>,
    host_error: Rc<RefCell<Option<String>>>,
    overflows: Rc<Cell<u64>>,
    funding: Option<(Rc<FundingClock>, Arc<AtomicBool>)>,
    cache: Rc<RefCell<Cache>>,
    virtual_clock: Rc<RefCell<VirtualClock>>,
    arrivals: Rc<RefCell<BTreeSet<UnixNanos>>>,
    last_settlement: Rc<Cell<Option<UnixNanos>>>,
    failure: Rc<RefCell<Option<String>>>,
    exchange: Rc<RefCell<SimulatedExchange>>,
    inner: BacktestExecutionClient,
    registered: Rc<RefCell<HashSet<InstrumentId>>>,
    // Present only while the matching book is a synthetic BBO. A fresh
    // managed L2 image replaces it, including after a compact-feed gap.
    quote_books: Rc<RefCell<HashMap<InstrumentId, QuoteTick>>>,
    live_mark_instruments: Rc<RefCell<HashSet<InstrumentId>>>,
}

impl PaperSimState {
    fn new(
        trader_id: TraderId,
        account_id: AccountId,
        cache: Rc<RefCell<Cache>>,
        nautilus_cfg: nautilus_backtest::config::SimulatedVenueConfig,
        risk_gate: LiveRiskSupervisor,
    ) -> anyhow::Result<Self> {
        let virtual_clock = Rc::new(RefCell::new(VirtualClock::new()));
        let clock: Rc<RefCell<dyn Clock>> = virtual_clock.clone();
        let exchange = Rc::new(RefCell::new(SimulatedExchange::new(
            nautilus_cfg,
            cache.clone(),
            clock.clone(),
        )?));
        let inner = BacktestExecutionClient::new(
            trader_id,
            account_id,
            &exchange,
            cache.clone(),
            clock,
            Some(false),
            Some(false),
        );
        exchange
            .borrow_mut()
            .register_client(Rc::new(inner.clone()));
        let openings = Arc::new(PaperOpenings {
            account: OrderGate::new(OrderDenial::RiskPaused),
            strategies: std::sync::Mutex::default(),
        });
        risk_gate.register_opening_gate(openings.clone());
        Ok(Self {
            events: Rc::default(),
            ready: Rc::default(),
            stopping: Rc::default(),
            risk_gate,
            openings,
            runs: Rc::default(),
            report_failure_logged: Rc::default(),
            host_error: Rc::default(),
            overflows: Rc::default(),
            cache,
            virtual_clock,
            funding: None,
            arrivals: Rc::default(),
            last_settlement: Rc::default(),
            failure: Rc::default(),
            exchange,
            inner,
            registered: Rc::default(),
            quote_books: Rc::default(),
            live_mark_instruments: Rc::default(),
        })
    }

    fn fail(&self, reason: impl fmt::Display) {
        if self.failure.borrow().is_some() {
            return;
        }
        let reason = format!("Paper simulation failed: {reason}");
        self.failure.replace(Some(reason.clone()));
        self.host_error.replace(Some(reason.clone()));
        self.risk_gate.set_reconcile_blocking(true);
        self.risk_gate.set_paused_in_memory(true, None);
        if let Some((_, unsettled)) = &self.funding {
            unsettled.store(true, Ordering::Release);
        }
        const SAMPLE_SIZE: usize = 8;
        let mut sample = Vec::with_capacity(SAMPLE_SIZE);
        let mut unresolved = 0usize;
        // Only commands still owned by this FIFO are provably unsent. Native
        // in-flight orders and all their reservations remain untouched.
        let pending_count = if let Ok(cache) = self.cache.try_borrow() {
            let account = self.inner.account_id();
            for id in cache
                .iter_client_order_ids_inflight(None, None, None, Some(&account))
                .filter(|cid| !cache.is_order_open(cid))
                .chain(cache.iter_client_order_ids_open(None, None, None, Some(&account)))
            {
                unresolved += 1;
                if sample.len() < SAMPLE_SIZE {
                    sample.push(id);
                }
            }
            unresolved.to_string()
        } else {
            "unknown number of".to_owned()
        };
        let mut unsent = 0usize;
        for event in self.events.take() {
            if let PaperEvent::Command(cmd) = event {
                unsent += 1;
                self.reject_unsent(&cmd.command, true);
            }
        }
        eprintln!(
            "velod: {reason}; {unsent} queued commands not sent, {pending_count} open/inflight orders require verification, reservations retained (sample {sample:?})"
        );
        self.ready.notify_one();
    }

    fn reject_unsent(&self, command: &TradingCommand, accepted: bool) {
        let now = get_atomic_clock_realtime().get_time_ns();
        let account = self.inner.account_id();
        let publish = |event: OrderEventAny| {
            let delivered = nautilus_common::live::runner::try_get_exec_event_sender()
                .is_some_and(|sender| sender.send(ExecutionEvent::Order(event)).is_ok());
            if !delivered && !self.report_failure_logged.replace(true) {
                eprintln!("velod: Paper rejection channel unavailable, verify unsent orders");
            }
        };
        let deny = |init: &nautilus_model::events::OrderInitialized| {
            self.risk_gate.release(&init.client_order_id);
            // A synchronous submit error is denied by ExecutionEngine. An
            // earlier accepted submit needs its own asynchronous receipt.
            if !accepted {
                return;
            }
            publish(OrderEventAny::Denied(OrderDenied::new(
                init.trader_id,
                init.strategy_id,
                init.instrument_id,
                init.client_order_id,
                "Paper submit not dispatched".into(),
                UUID4::new(),
                now,
                now,
            )));
        };
        let modify = |cmd: &ModifyOrder| {
            self.risk_gate
                .reject_amend(&cmd.client_order_id, Some(cmd.command_id));
            let mut event = OrderModifyDenied::new(
                cmd.trader_id,
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                "Paper modify not dispatched".into(),
                UUID4::new(),
                now,
                now,
                cmd.venue_order_id,
                Some(account),
            );
            event.causation_id = Some(cmd.command_id);
            publish(OrderEventAny::ModifyDenied(event));
        };
        let cancel = |trader, strategy, instrument, cid, vid, command_id| {
            let mut event = OrderCancelDenied::new(
                trader,
                strategy,
                instrument,
                cid,
                "Paper cancel not dispatched".into(),
                UUID4::new(),
                now,
                now,
                vid,
                Some(account),
            );
            event.causation_id = Some(command_id);
            publish(OrderEventAny::CancelDenied(event));
        };
        let cancel_one = |cmd: &CancelOrder| {
            cancel(
                cmd.trader_id,
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                cmd.venue_order_id,
                cmd.command_id,
            )
        };
        match command {
            TradingCommand::SubmitOrder(c) => deny(&c.order_init),
            TradingCommand::SubmitOrderList(c) => c.order_inits.iter().for_each(deny),
            TradingCommand::ModifyOrder(c) => modify(c),
            TradingCommand::ModifyOrders(c) => c.modifies.iter().for_each(modify),
            TradingCommand::CancelOrder(c) => cancel_one(c),
            TradingCommand::CancelOrders(c) => c.cancels.iter().for_each(cancel_one),
            TradingCommand::CancelAllOrders(c) => {
                let cache = self.cache.borrow();
                for order in cache.orders_open_refs(
                    None,
                    Some(&c.instrument_id),
                    Some(&c.strategy_id),
                    Some(&account),
                    c.order_side,
                ) {
                    cancel(
                        c.trader_id,
                        c.strategy_id,
                        order.instrument_id(),
                        order.client_order_id(),
                        order.venue_order_id(),
                        c.command_id,
                    );
                }
            }
            TradingCommand::QueryOrder(_) | TradingCommand::QueryAccount(_) => unreachable!(),
        }
    }

    fn overflow(&self, queue: &str) {
        self.overflows.set(self.overflows.get().saturating_add(1));
        self.fail(format_args!(
            "{queue} overflow (capacity {PAPER_QUEUE_CAPACITY})"
        ));
    }

    fn enqueue(&self, event: PaperEvent) {
        if self.failure.borrow().is_none() && self.events.borrow().len() == PAPER_QUEUE_CAPACITY {
            self.overflow("queue");
        }
        if self.failure.borrow().is_some() {
            if let PaperEvent::Command(cmd) = event {
                self.reject_unsent(&cmd.command, false);
            }
            return;
        }
        self.events.borrow_mut().push_back(event);
        self.ready.notify_one();
    }

    fn amendment_risk(&self, cmd: &ModifyOrder) -> (StrategyId, bool) {
        let cache = self.cache.borrow();
        let Some(order) = cache.order_ref(&cmd.client_order_id) else {
            return (cmd.strategy_id, true);
        };
        let owner = order.strategy_id();
        if order.is_reduce_only() {
            return (owner, false);
        }
        // Nautilus sends total quantity. Use confirmed leaves, not the
        // reservation inflated by this or another pending amendment.
        let leaves = order.leaves_qty().as_decimal();
        let next = cmd
            .quantity
            .map_or(leaves, |q| q.as_decimal() - order.filled_qty().as_decimal());
        let increases = next > leaves
            || order
                .price()
                .or_else(|| order.trigger_price())
                .is_none_or(|px| {
                    let price = cmd.price.or(cmd.trigger_price).unwrap_or(px);
                    next * price.as_decimal() > leaves * px.as_decimal()
                });
        (owner, increases)
    }

    fn stamp_amend(&self, cmd: &ModifyOrder) -> AmendStamp {
        let (owner, increases) = self.amendment_risk(cmd);
        AmendStamp {
            owner,
            increases,
            generations: self.openings.for_owner(owner, cmd.ts_init),
            run: self.run_permit(owner),
        }
    }

    fn valid_amend(&self, cmd: &ModifyOrder, stamp: &AmendStamp) -> bool {
        // An earlier FIFO update may have shrunk the confirmed order.
        let (owner, increases) = self.amendment_risk(cmd);
        owner == stamp.owner
            && ((!stamp.increases && !increases)
                || (stamp.generations.is_some()
                    && stamp.generations == self.openings.for_owner(owner, cmd.ts_init)
                    && stamp.run.current(cmd.ts_init)))
    }

    fn run_permit(&self, owner: StrategyId) -> RunPermit {
        match self.runs.borrow().get(&owner) {
            Some(epoch) => RunPermit::Strategy(Rc::downgrade(epoch)),
            // RunInterrupt::strategy_id reserves VELO-STRAT-<pid>-<start_ns>.
            // A risk command can arrive here *after* its AsyncHost was dropped.
            None if owner.as_str().starts_with("VELO-STRAT-") => RunPermit::Strategy(Weak::new()),
            None => RunPermit::Unmanaged,
        }
    }

    fn queue_command(&self, command: TradingCommand, delay_ms: u64) -> anyhow::Result<()> {
        if delay_ms != 0 && self.arrivals.borrow().len() >= PAPER_QUEUE_CAPACITY {
            self.overflow("arrival table");
        }
        // Only seed an unobserved market. A cache quote captured here may
        // already be newer than the earlier events still waiting in the FIFO.
        let quote = self.cache.borrow().quote(&command.instrument_id()).copied();
        let generations = self.openings.generations(&command);
        let run = PaperOpenings::opening_owner(&command)
            .map_or(RunPermit::Unmanaged, |sid| self.run_permit(sid));
        let amendments = match &command {
            TradingCommand::ModifyOrder(c) => vec![self.stamp_amend(c)],
            TradingCommand::ModifyOrders(c) => {
                c.modifies.iter().map(|m| self.stamp_amend(m)).collect()
            }
            _ => Vec::new(),
        };
        self.enqueue(PaperEvent::Command(Box::new(PaperCommand {
            command,
            generations,
            run,
            amendments,
            delay_ms,
            quote,
        })));
        self.check()
    }

    fn spawn_consumer(&self) -> JoinHandle<()> {
        // Construct the guard before spawning so even abort-before-first-poll
        // closes the gate and resolves queued requests.
        struct Consumer(PaperSimState);
        impl Drop for Consumer {
            fn drop(&mut self) {
                if !self.0.stopping.get() {
                    self.0.fail("consumer exited unexpectedly");
                }
            }
        }
        let consumer = Consumer(self.clone());
        tokio::task::spawn_local(async move { consumer.0.consume().await })
    }

    async fn consume(&self) {
        let mut burst = 0;
        while self.failure.borrow().is_none() && !self.stopping.get() {
            let event = self.events.borrow_mut().pop_front();
            if let Some(event) = event {
                if let Err(err) = self.process_event(event) {
                    self.fail(err);
                    break;
                }
                burst += 1;
                if burst == 64 {
                    burst = 0;
                    tokio::task::yield_now().await;
                }
                continue;
            }
            let next = self.arrivals.borrow().first().copied();
            if let Some(due) = next {
                let delay = due
                    .as_u64()
                    .saturating_sub(get_atomic_clock_realtime().get_time_ns().as_u64());
                tokio::select! {
                    biased;
                    _ = self.ready.notified() => {}
                    _ = tokio::time::sleep(Duration::from_nanos(delay)) => {
                        let ts = self.advance_clock(due);
                        self.settle(ts);
                    }
                }
            } else {
                self.ready.notified().await;
            }
        }
    }

    fn dispatch(&self, queued: PaperCommand) -> anyhow::Result<()> {
        let PaperCommand {
            command,
            generations,
            run,
            amendments,
            delay_ms,
            quote,
        } = queued;
        // A panic during registration or clock advancement is still before
        // handoff. Keep that command covered by the same rejection rule.
        struct Unsent<'a>(&'a PaperSimState, Option<TradingCommand>);
        impl Drop for Unsent<'_> {
            fn drop(&mut self) {
                if let Some(cmd) = &self.1 {
                    self.0.reject_unsent(cmd, true);
                }
            }
        }
        let id = command.instrument_id();
        let sent = command.ts_init();
        let mut pending = Unsent(self, Some(command));
        let ts = self.advance_clock(sent);
        self.check()?;
        if !self.registered.borrow().contains(&id) {
            let inst = self
                .cache
                .borrow()
                .instrument(&id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("unknown Paper instrument {id}"))?;
            self.register_inst(&mut self.exchange.borrow_mut(), inst);
            self.check()?;
        }
        if let Some(q) = quote {
            let mut ex = self.exchange.borrow_mut();
            if ex.get_book(id).is_none_or(|b| b.ts_last < q.ts_event) {
                LiveSimulatedPaperClient::apply_quote(self, &mut ex, q)?;
            }
        }
        if delay_ms != 0 && self.arrivals.borrow().len() >= PAPER_QUEUE_CAPACITY {
            self.overflow("arrival table");
            self.check()?;
        }
        // Clock advancement and quote processing may themselves close a gate.
        // The unsent guard denies every child without faulting the consumer.
        if !run.current(sent)
            || generations.is_none()
            || generations
                != self
                    .openings
                    .generations(pending.1.as_ref().expect("unsent Paper command"))
        {
            return Ok(());
        }
        match pending.1.as_mut().expect("unsent Paper command") {
            TradingCommand::ModifyOrder(cmd) if !self.valid_amend(cmd, &amendments[0]) => {
                return Ok(());
            }
            TradingCommand::ModifyOrders(batch) => {
                let mut stamps = amendments.iter();
                batch.modifies.retain(|cmd| {
                    if self.valid_amend(cmd, stamps.next().expect("one stamp per amendment")) {
                        true
                    } else {
                        self.reject_unsent(&TradingCommand::ModifyOrder(cmd.clone()), true);
                        false
                    }
                });
                if batch.modifies.is_empty() {
                    return Ok(());
                }
            }
            _ => {}
        }
        self.schedule_arrival(sent, delay_ms);
        // Crossing this line transfers ownership to the native exchange.
        // On any error we keep the risk reservation until reconciliation.
        match pending.1.take().expect("unsent Paper command") {
            TradingCommand::SubmitOrder(c) => self.inner.submit_order(c)?,
            TradingCommand::SubmitOrderList(c) => self.inner.submit_order_list(c)?,
            TradingCommand::ModifyOrder(c) => self.inner.modify_order(c)?,
            TradingCommand::ModifyOrders(c) => self.inner.batch_modify_orders(c)?,
            TradingCommand::CancelOrder(c) => self.inner.cancel_order(c)?,
            TradingCommand::CancelOrders(c) => self.inner.batch_cancel_orders(c)?,
            TradingCommand::CancelAllOrders(c) => self.inner.cancel_all_orders(c)?,
            TradingCommand::QueryOrder(_) | TradingCommand::QueryAccount(_) => unreachable!(),
        }
        self.settle(ts);
        self.check()
    }

    fn process_event(&self, event: PaperEvent) -> anyhow::Result<()> {
        if let PaperEvent::Command(command) = event {
            return self.dispatch(*command);
        }
        let (id, time) = match &event {
            PaperEvent::Quote(q) => (Some(q.instrument_id), q.ts_init),
            PaperEvent::Depth(d, _) => (Some(d.instrument_id), d.ts_init),
            PaperEvent::Mark(m) => (Some(m.instrument_id), m.ts_init),
            PaperEvent::Trade(t) => (Some(t.instrument_id), t.ts_init),
            PaperEvent::Command(_) => unreachable!(),
            PaperEvent::Funding(due) => {
                let ts = self.advance_clock(*due);
                self.settle(ts);
                return Ok(());
            }
        };
        let inst = id
            .filter(|id| !self.registered.borrow().contains(id))
            .and_then(|id| self.cache.borrow().instrument(&id).cloned());
        let ts = self.advance_clock(time);
        self.check()?;
        self.inner.drain_queued_events();
        {
            let mut ex = self.exchange.borrow_mut();
            if let Some(inst) = inst {
                self.register_inst(&mut ex, inst);
                self.check()?;
            }
            match event {
                PaperEvent::Quote(q) => {
                    LiveSimulatedPaperClient::apply_quote(self, &mut ex, q)?;
                }
                PaperEvent::Depth(d, fallback) => {
                    let id = d.instrument_id;
                    if ex.get_book(id).is_none_or(|b| b.ts_last <= d.ts_event) {
                        ex.process_order_book_deltas(&d)?;
                        self.quote_books.borrow_mut().remove(&id);
                        if let Some(q) = fallback {
                            LiveSimulatedPaperClient::update_quote(
                                &mut ex,
                                &mut self.quote_books.borrow_mut(),
                                q,
                            )?;
                        }
                    }
                }
                PaperEvent::Mark(update) => {
                    self.live_mark_instruments
                        .borrow_mut()
                        .insert(update.instrument_id);
                    ex.process_mark_price(&update)?;
                }
                PaperEvent::Trade(trade) => ex.process_trade_tick(&trade)?,
                PaperEvent::Command(_) => unreachable!(),
                PaperEvent::Funding(_) => unreachable!(),
            }
        }
        self.settle(ts);
        self.check()
    }

    fn schedule_arrival(&self, sent: UnixNanos, delay_ms: u64) -> Option<UnixNanos> {
        if delay_ms == 0 {
            return None;
        }
        let due = UnixNanos::from(
            sent.as_u64()
                .saturating_add(delay_ms.saturating_mul(1_000_000)),
        );
        (due > self.virtual_clock.borrow().timestamp_ns() && self.arrivals.borrow_mut().insert(due))
            .then_some(due)
    }

    fn advance_clock(&self, target: UnixNanos) -> UnixNanos {
        // A data callback may win the executor race against a sleeping timer.
        // Settle older arrivals before that newer book can change the fill.
        loop {
            let next = self.arrivals.borrow().first().copied();
            let Some(due) = next.filter(|&due| due <= target) else {
                break;
            };
            self.arrivals.borrow_mut().remove(&due);
            if due < target {
                let ts = self.set_clock(due);
                self.settle(ts);
            }
        }
        self.set_clock(target)
    }

    fn set_clock(&self, target: UnixNanos) -> UnixNanos {
        let mut c = self.virtual_clock.borrow_mut();
        let next = target.max(c.timestamp_ns());
        let _ = c.advance_time(next, true);
        drop(c);
        if let Some((funding, unsettled)) = &self.funding
            && self.failure.borrow().is_none()
        {
            match funding.advance_paper(next) {
                Ok(()) => unsettled.store(false, Ordering::Release),
                Err(err) => {
                    unsettled.store(true, Ordering::Release);
                    self.fail(err);
                }
            }
        }
        next
    }

    fn check(&self) -> anyhow::Result<()> {
        if let Some(reason) = self.failure.borrow().as_ref() {
            anyhow::bail!("{reason}");
        }
        Ok(())
    }

    fn settle(&self, ts: UnixNanos) {
        if self.failure.borrow().is_some() {
            return;
        }
        self.inner.drain_queued_events();
        for _ in 0..1024 {
            self.exchange.borrow_mut().process(ts);
            self.inner.drain_queued_events();
            if !self.exchange.borrow().has_pending_commands(ts) {
                if self.last_settlement.get() != Some(ts) {
                    let result = self.exchange.borrow_mut().process_modules(ts);
                    if let Err(err) = result {
                        self.fail(err);
                        return;
                    }
                    self.last_settlement.set(Some(ts));
                    self.inner.drain_queued_events();
                }
                return;
            }
        }
        self.fail("Paper command loop did not settle");
    }

    fn register_inst(&self, ex: &mut SimulatedExchange, inst: InstrumentAny) {
        if self.registered.borrow_mut().insert(inst.id())
            && let Err(err) = ex.add_instrument(inst)
        {
            self.fail(err);
        }
    }
}

struct LiveSimulatedPaperClient {
    venue: Venue,
    account_id: AccountId,
    account_type: AccountType,
    base_currency: Option<Currency>,
    starting_balances: Vec<Money>,
    sim: PaperSimState,
    connected: AtomicBool,
    delays_ms: [u64; 3],
    quote_subscription_active: bool,
    consumer: Option<JoinHandle<()>>,
    funding_timer: Option<JoinHandle<()>>,
}

impl Drop for LiveSimulatedPaperClient {
    fn drop(&mut self) {
        self.stop_funding_timer();
        self.sim.stopping.set(true);
        if let Some(task) = self.consumer.take() {
            task.abort();
        }
    }
}

impl fmt::Debug for LiveSimulatedPaperClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveSimulatedPaperClient")
            .field("venue", &self.venue)
            .field("account_id", &self.account_id)
            .finish()
    }
}

impl LiveSimulatedPaperClient {
    fn stop_funding_timer(&mut self) {
        if let Some(task) = self.funding_timer.take() {
            task.abort();
        }
        if let Some((_, flag)) = &self.sim.funding {
            flag.store(true, Ordering::Release);
        }
    }

    fn start_funding_timer(&mut self, now: UnixNanos) {
        let Some((clock, _)) = &self.sim.funding else {
            return;
        };
        let clock = clock.clone();
        let sim = self.sim.clone();
        self.funding_timer = Some(tokio::task::spawn_local(async move {
            let mut cursor = now;
            while let Some(ms) = clock.next_wakeup_ms(cursor.as_millis()) {
                let due = UnixNanos::from(ms * 1_000_000);
                let delay = due
                    .as_u64()
                    .saturating_sub(get_atomic_clock_realtime().get_time_ns().as_u64());
                tokio::time::sleep(Duration::from_nanos(delay)).await;
                sim.enqueue(PaperEvent::Funding(due));
                cursor = due;
                if sim.check().is_err() {
                    break;
                }
            }
        }));
    }
    fn same_top(book: &OrderBook, quote: &QuoteTick) -> bool {
        book.best_bid_price() == Some(quote.bid_price)
            && book.best_ask_price() == Some(quote.ask_price)
            && book.best_bid_size() == Some(quote.bid_size)
            && book.best_ask_size() == Some(quote.ask_size)
    }

    fn update_quote(
        exchange: &mut SimulatedExchange,
        last_quotes: &mut HashMap<InstrumentId, QuoteTick>,
        quote: QuoteTick,
    ) -> anyhow::Result<()> {
        let previous = last_quotes.get(&quote.instrument_id);
        if previous.is_none()
            && exchange.get_book(quote.instrument_id).is_some_and(|book| {
                book.ts_last > quote.ts_event
                    || (book.ts_last == quote.ts_event && Self::same_top(book, &quote))
            })
        {
            return Ok(());
        }
        if previous.is_some_and(|p| {
            let same = quote.ts_event == p.ts_event
                && quote.bid_price == p.bid_price
                && quote.ask_price == p.ask_price
                && quote.bid_size == p.bid_size
                && quote.ask_size == p.ask_size;
            same || (quote.ts_event, quote.ts_init) < (p.ts_event, p.ts_init)
        }) {
            return Ok(());
        }
        let mut deltas = Vec::with_capacity(4);
        if previous.is_none() {
            // The old book may have many levels. Deleting the last quoted
            // prices alone would leave phantom liquidity behind the new BBO.
            deltas.push(OrderBookDelta::clear(
                quote.instrument_id,
                0,
                quote.ts_event,
                quote.ts_init,
            ));
        }
        let mut push_levels = |action, tick: &QuoteTick| {
            for (side, price, size) in [
                (OrderSide::Buy, tick.bid_price, tick.bid_size),
                (OrderSide::Sell, tick.ask_price, tick.ask_size),
            ] {
                if size.is_positive() {
                    deltas.push(OrderBookDelta::new(
                        quote.instrument_id,
                        action,
                        BookOrder::new(side, price, size, 0),
                        0,
                        0,
                        quote.ts_event,
                        quote.ts_init,
                    ));
                }
            }
        };
        if let Some(prev) = previous {
            push_levels(BookAction::Delete, prev);
        }
        push_levels(BookAction::Add, &quote);
        if let Some(last) = deltas.last_mut() {
            last.flags |= RecordFlag::F_LAST as u8;
            exchange
                .process_order_book_deltas(&OrderBookDeltas::new(quote.instrument_id, deltas))?;
        }
        last_quotes.insert(quote.instrument_id, quote);
        Ok(())
    }

    fn depth_update(
        deltas: &OrderBookDeltas,
        managed: Option<&OrderBook>,
        quote: Option<&QuoteTick>,
        current: Option<&OrderBook>,
        synthetic: bool,
    ) -> Option<OrderBookDeltas> {
        let id = deltas.instrument_id;
        if current.is_some_and(|b| b.ts_last > deltas.ts_event)
            || managed.is_some_and(|b| b.ts_last > deltas.ts_event)
            || quote.is_some_and(|q| q.ts_event > deltas.ts_event)
        {
            return None;
        }
        // Never replay an old L2 image over a newer BBO. In particular, a
        // compact update belongs to its managed book, not to the synthetic
        // one-level book which may currently be driving the simulator.
        let valid = managed.filter(|book| {
            book.ts_last == deltas.ts_event
                && matches!(
                    (book.best_bid_price(), book.best_ask_price()),
                    (Some(bid), Some(ask)) if bid < ask
                )
        });
        if quote.is_some_and(|q| {
            q.ts_event == deltas.ts_event && valid.map_or(synthetic, |b| !Self::same_top(b, q))
        }) {
            return None;
        }
        let Some(book) = valid else {
            let mut clear =
                OrderBookDelta::clear(id, deltas.sequence, deltas.ts_event, deltas.ts_init);
            clear.flags |= RecordFlag::F_LAST as u8;
            return Some(OrderBookDeltas::new(id, vec![clear]));
        };
        // A preceding quote may still be waiting on the LocalSet.
        if !deltas
            .deltas
            .first()
            .is_some_and(|d| d.action == BookAction::Clear)
            && (synthetic
                || current.is_none_or(|b| {
                    !b.has_bid()
                        || !b.has_ask()
                        || quote.is_some_and(|q| {
                            q.ts_event > b.ts_last
                                || (q.ts_event == b.ts_last && !Self::same_top(b, q))
                        })
                }))
        {
            return Some(book.to_deltas(deltas.ts_event, deltas.ts_init));
        }
        Some(deltas.clone())
    }

    fn apply_quote(
        sim: &PaperSimState,
        exchange: &mut SimulatedExchange,
        quote: QuoteTick,
    ) -> anyhow::Result<()> {
        Self::update_quote(exchange, &mut sim.quote_books.borrow_mut(), quote)?;
        if !sim
            .live_mark_instruments
            .borrow()
            .contains(&quote.instrument_id)
        {
            let mid = (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO;
            let value = Price::from_decimal_dp(mid, quote.bid_price.precision)?;
            exchange.process_mark_price(&MarkPriceUpdate::new(
                quote.instrument_id,
                value,
                quote.ts_event,
                quote.ts_init,
            ))?;
        }
        Ok(())
    }

    fn pin_submission(&self, instrument_id: InstrumentId) {
        let _ = crate::live_host::with_manual_desk(|desk| {
            if desk.is_running() {
                desk.pin_paper_quotes(instrument_id);
            }
            Ok(())
        });
    }
}

#[async_trait(?Send)]
impl ExecutionClient for LiveSimulatedPaperClient {
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire) && self.sim.failure.borrow().is_none()
    }
    fn client_id(&self) -> ClientId {
        self.sim.inner.client_id()
    }
    fn account_id(&self) -> AccountId {
        self.account_id
    }
    fn venue(&self) -> Venue {
        self.venue
    }
    fn oms_type(&self) -> OmsType {
        self.sim.inner.oms_type()
    }
    fn get_account(&self) -> Option<AccountAny> {
        self.sim
            .cache
            .borrow()
            .account(&self.account_id)
            .map(|a| (*a).clone())
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        _info: Option<nautilus_core::Params>,
    ) -> anyhow::Result<()> {
        let state = AccountState::new(
            self.account_id,
            self.account_type,
            balances,
            margins,
            reported,
            UUID4::new(),
            ts_event,
            ts_event,
            self.base_currency,
        );
        let _ = get_exec_event_sender().send(ExecutionEvent::Account(state));
        Ok(())
    }

    fn start(&mut self) -> anyhow::Result<()> {
        self.sim.inner.start()
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.stop_funding_timer();
        self.connected.store(false, Ordering::Release);
        self.sim.inner.stop()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        let now = self
            .sim
            .advance_clock(get_atomic_clock_realtime().get_time_ns());
        let insts: Vec<_> = self
            .sim
            .cache
            .borrow()
            .instruments(&self.venue, None)
            .into_iter()
            .cloned()
            .collect();
        {
            let mut ex = self.sim.exchange.borrow_mut();
            for inst in insts {
                self.sim.register_inst(&mut ex, inst);
            }
            ex.initialize_account();
        }
        if self.consumer.is_none() {
            self.consumer = Some(self.sim.spawn_consumer());
        }
        if !self.quote_subscription_active {
            let runs = self.sim.runs.clone();
            let cache = self.sim.cache.clone();
            msgbus::register_any(
                format!("velo.paper.runs.{}", self.account_id).into(),
                msgbus::ShareableMessageHandler::from_typed(move |request: &RunRequest| {
                    if Rc::ptr_eq(&request.cache, &cache) {
                        request.response.replace(Some(runs.clone()));
                    }
                }),
            );
            let sim = self.sim.clone();
            let pattern = MStr::<Pattern>::from(format!("data.quotes.{}.*", self.venue));
            let handler = TypedHandler::from(move |quote: &QuoteTick| {
                sim.enqueue(PaperEvent::Quote(*quote));
            });
            msgbus::subscribe_quotes(pattern, handler, None);

            let sim_deltas = self.sim.clone();
            let deltas_pattern =
                MStr::<Pattern>::from(format!("data.book.deltas.{}.*", self.venue));
            let deltas_handler = TypedHandler::from(move |deltas: &OrderBookDeltas| {
                // Read the cache in the same dispatch as the managed updater.
                // A later task can otherwise see the next compact frame, and
                // must never hold a cache borrow across exchange matching.
                let sim = &sim_deltas;
                let id = deltas.instrument_id;
                let (d, fallback) = {
                    let cache = sim.cache.borrow();
                    let quote = cache.quote(&id);
                    let d = Self::depth_update(
                        deltas,
                        cache.order_book(&id),
                        quote,
                        sim.exchange.borrow().get_book(id),
                        sim.quote_books.borrow().contains_key(&id),
                    );
                    // Withdraw all depth on a reset. Only an independent BBO
                    // at the same event time can stand in for the withdrawn
                    // image here (newer BBOs already supersede this event).
                    let fallback = quote.copied().filter(|q| {
                        deltas.deltas.len() == 1
                            && deltas.deltas[0].action == BookAction::Clear
                            && q.ts_event == deltas.ts_event
                            && q.bid_price < q.ask_price
                            && q.bid_size.is_positive()
                            && q.ask_size.is_positive()
                    });
                    (d, fallback)
                };
                if let Some(d) = d {
                    sim.enqueue(PaperEvent::Depth(d, fallback));
                }
            });
            msgbus::subscribe_book_deltas(deltas_pattern, deltas_handler, None);

            let sim_mp = self.sim.clone();
            let mp_pattern = MStr::<Pattern>::from(format!("data.mark_prices.{}.*", self.venue));
            let mp_handler = TypedHandler::from(move |mp: &MarkPriceUpdate| {
                sim_mp.enqueue(PaperEvent::Mark(*mp));
            });
            msgbus::subscribe_mark_prices(mp_pattern, mp_handler, None);
            let trades = self.sim.clone();
            let pattern = MStr::<Pattern>::from(format!("data.trades.{}.*", self.venue));
            let handler = TypedHandler::from(move |trade: &TradeTick| {
                trades.enqueue(PaperEvent::Trade(*trade));
            });
            msgbus::subscribe_trades(pattern, handler, None);
            self.quote_subscription_active = true;
        }
        let balances = self
            .starting_balances
            .iter()
            .map(|m| AccountBalance::new(*m, Money::new(0.0, m.currency), *m))
            .collect();
        self.generate_account_state(balances, vec![], true, now, None)?;
        self.sim.check()?;
        self.stop_funding_timer();
        self.sim.set_clock(now);
        if !feed::enabled() {
            self.start_funding_timer(now);
        }
        self.connected.store(true, Ordering::Release);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop_funding_timer();
        self.connected.store(false, Ordering::Release);
        Ok(())
    }
    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        self.pin_submission(cmd.instrument_id);
        self.sim
            .queue_command(TradingCommand::SubmitOrder(cmd), self.delays_ms[0])
    }
    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        self.pin_submission(cmd.instrument_id);
        self.sim
            .queue_command(TradingCommand::SubmitOrderList(cmd), self.delays_ms[0])
    }
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.sim
            .queue_command(TradingCommand::ModifyOrder(cmd), self.delays_ms[1])
    }
    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.sim
            .queue_command(TradingCommand::ModifyOrders(cmd), self.delays_ms[1])
    }
    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.sim
            .queue_command(TradingCommand::CancelOrder(cmd), self.delays_ms[2])
    }
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.sim
            .queue_command(TradingCommand::CancelAllOrders(cmd), self.delays_ms[2])
    }
    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.sim
            .queue_command(TradingCommand::CancelOrders(cmd), self.delays_ms[2])
    }
    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        self.sim.inner.query_account(cmd)
    }
    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        self.sim.inner.query_order(cmd)
    }
}

#[derive(Clone, Debug)]
pub struct FixtureDataClientConfig {
    pub venue: Venue,
    pub tick_interval: Duration,
    #[doc(hidden)]
    pub fail_connect_error: Option<String>,
}
impl ClientConfig for FixtureDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Debug)]
pub struct FixtureDataClientFactory;

impl DataClientFactory for FixtureDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let cfg = config
            .as_any()
            .downcast_ref::<FixtureDataClientConfig>()
            .ok_or_else(|| anyhow::anyhow!("Invalid config type for FixtureDataClientFactory"))?;
        Ok(Box::new(FixtureDataClient {
            client_id: ClientId::from(name),
            venue: cfg.venue,
            tick_interval: cfg.tick_interval,
            fail_connect_error: cfg.fail_connect_error.clone(),
            connected: AtomicBool::new(false),
            subscribed_quotes: Arc::new(std::sync::Mutex::new(HashSet::new())),
            subscribed_mark_funding: Arc::new(std::sync::Mutex::new(HashSet::new())),
            tasks: HashMap::new(),
        }))
    }
    fn name(&self) -> &'static str {
        "VELO-PAPER-FIXTURE"
    }
    fn config_type(&self) -> &'static str {
        "FixtureDataClientConfig"
    }
}

struct FixtureDataClient {
    client_id: ClientId,
    venue: Venue,
    tick_interval: Duration,
    fail_connect_error: Option<String>,
    connected: AtomicBool,
    subscribed_quotes: Arc<std::sync::Mutex<HashSet<InstrumentId>>>,
    subscribed_mark_funding: Arc<std::sync::Mutex<HashSet<InstrumentId>>>,
    tasks: HashMap<InstrumentId, JoinHandle<()>>,
}

impl FixtureDataClient {
    fn default_instruments(venue: Venue) -> Vec<InstrumentAny> {
        let perp = |sym: &str,
                    base: Currency,
                    px_p: u8,
                    sz_p: u8,
                    px_inc: &str,
                    sz_inc: &str,
                    margin: i64| {
            InstrumentAny::CryptoPerpetual(
                CryptoPerpetual::builder()
                    .instrument_id(InstrumentId::from(
                        format!("{sym}-USD-PERP.{venue}").as_str(),
                    ))
                    .raw_symbol(Symbol::from(sym))
                    .base_currency(base)
                    .quote_currency(Currency::USDC())
                    .settlement_currency(Currency::USDC())
                    .is_inverse(false)
                    .price_precision(px_p)
                    .size_precision(sz_p)
                    .price_increment(Price::from(px_inc))
                    .size_increment(Quantity::from(sz_inc))
                    .margin_init(Decimal::new(margin, 2))
                    .ts_event(0.into())
                    .ts_init(0.into())
                    .build()
                    .expect("valid fixture instrument"),
            )
        };
        vec![
            perp("BTC", Currency::BTC(), 1, 5, "0.1", "0.00001", 2),
            perp("ETH", Currency::ETH(), 2, 4, "0.01", "0.0001", 4),
        ]
    }

    fn fixture_quote(id: InstrumentId, offset: f64, now: UnixNanos) -> QuoteTick {
        let (bid, ask, sz) = if id.symbol.as_str().starts_with("ETH") {
            (
                Price::new(3000.0 + offset, 2),
                Price::new(3001.0 + offset, 2),
                Quantity::from("5.0000"),
            )
        } else {
            (
                Price::new(50000.0 + offset, 1),
                Price::new(50001.0 + offset, 1),
                Quantity::from("2.00000"),
            )
        };
        QuoteTick::new(id, bid, ask, sz, sz, now, now)
    }
}

#[async_trait(?Send)]
impl DataClient for FixtureDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }
    fn venue(&self) -> Option<Venue> {
        Some(self.venue)
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected.store(false, Ordering::Release);
        for (_, h) in self.tasks.drain() {
            h.abort();
        }
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }
    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if let Some(error) = &self.fail_connect_error {
            anyhow::bail!("{error}");
        }
        let (sender, now) = (
            get_data_event_sender(),
            get_atomic_clock_realtime().get_time_ns(),
        );
        if let Some(instruments) = feed::instruments() {
            for inst in instruments {
                sender
                    .send(DataEvent::Data(Data::Instrument(Box::new(inst))))
                    .map_err(|_| anyhow::anyhow!("Paper data engine stopped"))?;
            }
            self.connected.store(true, Ordering::Release);
            return Ok(());
        }
        for inst in Self::default_instruments(self.venue) {
            let id = inst.id();
            let _ = sender.send(DataEvent::Data(Data::Instrument(Box::new(inst))));
            let _ = sender.send(DataEvent::Data(Data::Quote(Self::fixture_quote(
                id, 0.0, now,
            ))));
        }
        self.connected.store(true, Ordering::Release);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        if self.tick_interval.is_zero() {
            return Ok(());
        }
        let sender = get_data_event_sender();
        for inst_id in cmd.instrument_ids {
            if !self.subscribed_quotes.lock().unwrap().insert(inst_id) {
                continue;
            }
            let (interval, tx, mf_set) = (
                self.tick_interval,
                sender.clone(),
                Arc::clone(&self.subscribed_mark_funding),
            );
            self.tasks.insert(
                inst_id,
                tokio::spawn(async move {
                    let mut tick = 0u64;
                    loop {
                        let now = get_atomic_clock_realtime().get_time_ns();
                        let q = Self::fixture_quote(inst_id, (tick % 5) as f64, now);
                        if tx.send(DataEvent::Data(Data::Quote(q))).is_err() {
                            break;
                        }
                        if mf_set.lock().unwrap().contains(&inst_id) {
                            let next_ns =
                                UnixNanos::from(now.as_u64().saturating_add(3_600_000_000_000));
                            let _ = tx.send(DataEvent::Data(Data::MarkPrice(
                                MarkPriceUpdate::new(inst_id, q.bid_price, now, now),
                            )));
                            let _ = tx.send(DataEvent::Data(Data::FundingRate(
                                FundingRateUpdate::new(
                                    inst_id,
                                    Decimal::new(1, 4),
                                    Some(60),
                                    Some(next_ns),
                                    now,
                                    now,
                                ),
                            )));
                        }
                        tick = tick.wrapping_add(1);
                        tokio::time::sleep(interval).await;
                    }
                }),
            );
        }
        Ok(())
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        let sender = get_data_event_sender();
        let now = get_atomic_clock_realtime().get_time_ns();
        let next_ns = UnixNanos::from(now.as_u64().saturating_add(3_600_000_000_000));
        let mut set = self.subscribed_mark_funding.lock().unwrap();
        for inst_id in cmd.instrument_ids {
            set.insert(inst_id);
            let q = Self::fixture_quote(inst_id, 0.0, now);
            let _ = sender.send(DataEvent::Data(Data::MarkPrice(MarkPriceUpdate::new(
                inst_id,
                q.bid_price,
                now,
                now,
            ))));
            let _ = sender.send(DataEvent::Data(Data::FundingRate(FundingRateUpdate::new(
                inst_id,
                Decimal::new(1, 4),
                Some(60),
                Some(next_ns),
                now,
                now,
            ))));
        }
        Ok(())
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        let mut set = self.subscribed_mark_funding.lock().unwrap();
        for id in &cmd.instrument_ids {
            set.remove(id);
        }
        Ok(())
    }

    fn subscribe_funding_rates(&mut self, cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        self.subscribed_mark_funding
            .lock()
            .unwrap()
            .extend(cmd.instrument_ids);
        Ok(())
    }

    fn unsubscribe_funding_rates(&mut self, cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        let mut set = self.subscribed_mark_funding.lock().unwrap();
        for id in &cmd.instrument_ids {
            set.remove(id);
        }
        Ok(())
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        for inst_id in &cmd.instrument_ids {
            self.subscribed_quotes.lock().unwrap().remove(inst_id);
            if let Some(h) = self.tasks.remove(inst_id) {
                h.abort();
            }
        }
        Ok(())
    }
}

/// Resolve the live candle interval using the default source selection.
pub fn parse_candle_bar_type(
    instrument_id: InstrumentId,
    interval: &str,
) -> Result<BarType, CommandError> {
    parse_candle_bar_type_with_source(instrument_id, interval, BarSource::Auto)
}

/// Hyperliquid publishes LAST candles. All other price types require the
/// DataEngine's quote aggregator. Internal LAST uses its trade aggregator.
pub fn parse_candle_bar_type_with_source(
    instrument_id: InstrumentId,
    candle: &str,
    source: BarSource,
) -> Result<BarType, CommandError> {
    use BarAggregation::{Day, Hour, Minute, Month, Week};
    let (interval, price) = candle.split_once(':').unwrap_or((candle, "last"));
    let price_type = match price {
        "last" => PriceType::Last,
        "mid" => PriceType::Mid,
        "bid" => PriceType::Bid,
        "ask" => PriceType::Ask,
        _ => {
            return Err(CommandError::new(
                "invalid_candle_price",
                "Candle price must be last, mid, bid or ask",
            ));
        }
    };
    let aggregation_source = match (source, price_type) {
        (BarSource::Internal, _) => AggregationSource::Internal,
        (_, PriceType::Last) => AggregationSource::External,
        (BarSource::Auto, _) => AggregationSource::Internal,
        (BarSource::External, _) => {
            return Err(CommandError::new(
                "invalid_bar_source",
                "Hyperliquid external candles require last price",
            ));
        }
    };
    let (step, agg) = match interval {
        "1m" => (1, Minute),
        "3m" => (3, Minute),
        "5m" => (5, Minute),
        "15m" => (15, Minute),
        "30m" => (30, Minute),
        "1h" => (1, Hour),
        "2h" => (2, Hour),
        "4h" => (4, Hour),
        "8h" => (8, Hour),
        "12h" => (12, Hour),
        "1d" => (1, Day),
        "3d" => (3, Day),
        "1w" => (1, Week),
        "1M" => (1, Month),
        other => {
            return Err(CommandError::new(
                "invalid_candle_interval",
                format!("Unsupported candle interval {other:?}"),
            ));
        }
    };
    Ok(BarType::new(
        instrument_id,
        BarSpecification::new(step, agg, price_type),
        aggregation_source,
    ))
}

/// Generates the deterministic 3-tick native Nautilus fixture stream for offline paper smoke tests.
#[must_use]
pub fn offline_paper_fixture_ticks(
    instrument_id: InstrumentId,
    bar_types: &[BarType],
) -> Vec<crate::bridge::BridgeMarketEvent> {
    use crate::bridge::BridgeMarketEvent;
    const FIRST_EVENT_NS: u64 = 1_700_000_000_000_000_000;
    const QUOTES: [(&str, &str); 3] = [
        ("50000.0", "50000.1"),
        ("50001.0", "50001.1"),
        ("50002.0", "50002.1"),
    ];

    let mut trace = Vec::with_capacity(QUOTES.len() * (3 + bar_types.len()));
    for (index, (bid, ask)) in QUOTES.into_iter().enumerate() {
        let ts = FIRST_EVENT_NS + index as u64 * 1_000_000_000;
        let quote = QuoteTick::new(
            instrument_id,
            Price::from(bid),
            Price::from(ask),
            Quantity::from("0.001"),
            Quantity::from("0.002"),
            ts.into(),
            (ts + 1_000).into(),
        );
        let trade = TradeTick::new(
            instrument_id,
            quote.ask_price,
            quote.ask_size,
            AggressorSide::Buy,
            TradeId::from(format!("paper-{}", index + 1).as_str()),
            (ts + 1).into(),
            (ts + 1_001).into(),
        );
        let (seq, bts, binit, snap) = (
            9_007_199_254_740_993 + index as u64,
            (ts + 2).into(),
            (quote.ts_init.as_u64() + 2).into(),
            RecordFlag::F_SNAPSHOT as u8,
        );
        let book = OrderBookDeltas::new(
            instrument_id,
            vec![
                OrderBookDelta::clear(instrument_id, seq, bts, binit),
                OrderBookDelta::new(
                    instrument_id,
                    BookAction::Add,
                    BookOrder::new(
                        OrderSide::Buy,
                        quote.bid_price,
                        quote.bid_size,
                        9_007_199_254_741_010,
                    ),
                    snap,
                    seq,
                    bts,
                    binit,
                ),
                OrderBookDelta::new(
                    instrument_id,
                    BookAction::Add,
                    BookOrder::new(
                        OrderSide::Sell,
                        quote.ask_price,
                        quote.ask_size,
                        9_007_199_254_741_011,
                    ),
                    snap | RecordFlag::F_LAST as u8,
                    seq,
                    bts,
                    binit,
                ),
            ],
        );
        trace.push(BridgeMarketEvent::Quote(quote));
        trace.push(BridgeMarketEvent::Trade(trade));
        trace.push(BridgeMarketEvent::BookDeltas(Box::new(book)));

        for &bar_type in bar_types {
            let spec = bar_type.spec();
            let unit_ns: u64 = match spec.aggregation {
                BarAggregation::Second => 1_000_000_000,
                BarAggregation::Hour => 3_600_000_000_000,
                BarAggregation::Day => 86_400_000_000_000,
                BarAggregation::Week => 7 * 86_400_000_000_000,
                BarAggregation::Month => 30 * 86_400_000_000_000,
                _ => 60_000_000_000,
            };
            let interval = (spec.step.get() as u64) * unit_ns;
            let open_time = (FIRST_EVENT_NS - FIRST_EVENT_NS % interval)
                - (QUOTES.len() - index) as u64 * interval;
            trace.push(BridgeMarketEvent::Bar(Bar::new(
                bar_type,
                quote.bid_price,
                quote.ask_price,
                quote.bid_price,
                quote.ask_price,
                Quantity::from("0.003"),
                open_time.into(),
                (quote.ts_init.as_u64() + 3).into(),
            )));
        }
    }
    trace
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::enums::BookType;

    use nautilus_backtest::{
        config::BacktestEngineConfig,
        engine::BacktestEngine,
        modules::{
            AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleHandle,
            SimulationModuleResult,
        },
    };
    use velo_venues_core::{
        InsertDelay, SimExecutionParams, SimulatedVenueOptions, build_hyperliquid_simulated_venue,
        build_simulated_venue_config,
    };

    fn create_paper_client(
        execution: SimExecutionParams,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = VeloPaperExecConfig {
            account_id: AccountId::from("HYPERLIQUID-001"),
            sim_venue: build_hyperliquid_simulated_venue(&SimulatedVenueOptions {
                execution,
                ..Default::default()
            })?,
            funding: None,
            risk_gate: LiveRiskSupervisor::in_memory(),
            failure: Rc::default(),
        };
        VeloPaperExecClientFactory.create(
            TraderId::from("PAPER-001"),
            "HYPERLIQUID",
            &config,
            Rc::default(),
        )
    }

    #[test]
    fn paper_factory_rejects_positive_insert_latency() {
        for delay in [1, u64::MAX] {
            let execution = SimExecutionParams::default().with_latencies(delay, Some(0), Some(0));
            let error = create_paper_client(execution)
                .err()
                .expect("positive insert latency must fail during construction")
                .to_string();
            assert!(
                error.contains("Paper currently requires latency_insert_ms == 0"),
                "{error}"
            );
            assert!(error.contains("InsertDelay::Buffered"), "{error}");
            assert!(error.contains("withdrawn before dispatch"), "{error}");
        }
    }

    #[test]
    fn paper_factory_accepts_delayed_cancel_with_immediate_insert() -> anyhow::Result<()> {
        let execution = SimExecutionParams::default().with_latencies(0, None, Some(5));
        let client = create_paper_client(execution)?;
        assert_eq!(client.account_id(), AccountId::from("HYPERLIQUID-001"));
        Ok(())
    }

    #[derive(Default)]
    struct Probe(RefCell<Vec<UnixNanos>>);
    impl SimulationModule for Probe {
        fn pre_process(&self, _: &Data) -> anyhow::Result<()> {
            Ok(())
        }
        fn process(
            &self,
            ts: UnixNanos,
            _: &ExchangeContext,
        ) -> anyhow::Result<SimulationModuleResult> {
            self.0.borrow_mut().push(ts);
            Ok(SimulationModuleResult::NotReady)
        }
        fn acknowledge(&self, _: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
            Ok(())
        }
        fn log_diagnostics(&self) -> anyhow::Result<()> {
            Ok(())
        }
        fn reset(&self) -> anyhow::Result<()> {
            self.0.borrow_mut().clear();
            Ok(())
        }
    }

    fn queued_sim(probe: Rc<Probe>) -> PaperSimState {
        let spec = build_hyperliquid_simulated_venue(&SimulatedVenueOptions::default()).unwrap();
        let sim = PaperSimState::new(
            TraderId::from("QUEUE-001"),
            AccountId::from("HYPERLIQUID-001"),
            Rc::default(),
            build_simulated_venue_config(
                &spec,
                InsertDelay::Exchange,
                vec![SimulationModuleHandle::from_rc(probe)],
            )
            .unwrap(),
            LiveRiskSupervisor::in_memory(),
        )
        .unwrap();
        for inst in FixtureDataClient::default_instruments(spec.venue) {
            sim.register_inst(&mut sim.exchange.borrow_mut(), inst);
        }
        sim
    }

    use nautilus_model::{
        enums::{OrderStatus, TimeInForce},
        identifiers::{ClientOrderId, StrategyId},
        orders::{LimitOrder, OrderAny},
    };
    use velo_engine_core::risk_guard::ProposedRiskOrder;

    fn proposal(cid: &str) -> ProposedRiskOrder {
        ProposedRiskOrder {
            client_order_id: ClientOrderId::from(cid),
            instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            strategy_id: Some(StrategyId::from("PROBE-001")),
            side: OrderSide::Buy,
            price: Price::from("105.0"),
            quantity: Decimal::new(1, 2),
            reduce_only: false,
            notional: None,
            is_resting_limit: true,
        }
    }

    fn limit(
        cache: &Rc<RefCell<Cache>>,
        trader: TraderId,
        cid: &str,
        now: UnixNanos,
    ) -> SubmitOrder {
        limit_plan(cache, trader, &proposal(cid), now)
    }

    fn limit_plan(
        cache: &Rc<RefCell<Cache>>,
        trader: TraderId,
        p: &ProposedRiskOrder,
        now: UnixNanos,
    ) -> SubmitOrder {
        let order = OrderAny::Limit(LimitOrder::new(
            trader,
            p.strategy_id.unwrap(),
            p.instrument_id,
            p.client_order_id,
            p.side,
            Quantity::from("0.01000"),
            p.price,
            TimeInForce::Gtc,
            None,
            false,
            p.reduce_only,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            now,
        ));
        let cmd = SubmitOrder::from_order(&order, trader, None, None, UUID4::new(), now);
        cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
        cmd
    }

    fn order_sim(latency: u64) -> PaperSimState {
        let spec = build_hyperliquid_simulated_venue(&SimulatedVenueOptions {
            execution: SimExecutionParams::default().with_latencies(latency, None, None),
            ..Default::default()
        })
        .unwrap();
        let sim = PaperSimState::new(
            TraderId::from("QUEUE-001"),
            AccountId::from("HYPERLIQUID-001"),
            Rc::default(),
            build_simulated_venue_config(&spec, InsertDelay::Exchange, vec![]).unwrap(),
            LiveRiskSupervisor::in_memory(),
        )
        .unwrap();
        // The consumer must register dynamically discovered instruments before sending.
        for inst in FixtureDataClient::default_instruments(spec.venue) {
            sim.cache.borrow_mut().add_instrument(inst).unwrap();
        }
        let cache = sim.cache.clone();
        msgbus::register_order_event_endpoint(
            msgbus::MessagingSwitchboard::exec_engine_process(),
            msgbus::TypedIntoHandler::from(move |event: OrderEventAny| {
                if !matches!(event, OrderEventAny::CancelRejected(_)) {
                    cache.borrow_mut().update_order(&event).unwrap();
                }
            }),
        );
        sim
    }

    fn ask(price: f64, now: UnixNanos) -> PaperEvent {
        PaperEvent::Quote(FixtureDataClient::fixture_quote(
            proposal("A").instrument_id,
            price - 50001.0,
            now,
        ))
    }

    async fn consumed(sim: &PaperSimState) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !sim.events.borrow().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        sim.check().unwrap();
    }

    #[tokio::test]
    async fn command_fifo_observes_the_latest_book_and_never_cancels_on_an_earlier_peer_tick() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let sim = order_sim(0);
                let consumer = sim.spawn_consumer();
                let t = get_atomic_clock_realtime().get_time_ns().as_u64();
                let ts = |n: u64| UnixNanos::from(t + n);
                let cmd = limit(&sim.cache, TraderId::from("QUEUE-001"), "A", ts(2));
                let cid = cmd.client_order_id;
                let cancel = CancelOrder::new(
                    cmd.trader_id,
                    None,
                    cmd.strategy_id,
                    cmd.instrument_id,
                    cid,
                    None,
                    UUID4::new(),
                    ts(5),
                    None,
                    None,
                );
                sim.enqueue(ask(100.0, ts(0)));
                sim.enqueue(ask(110.0, ts(1)));
                sim.queue_command(TradingCommand::SubmitOrder(cmd), 0)
                    .unwrap();
                consumed(&sim).await;
                assert_eq!(
                    sim.cache.borrow().order_ref(&cid).unwrap().status(),
                    OrderStatus::Accepted
                );
                assert_eq!(sim.exchange.borrow().get_open_orders(None).len(), 1);
                sim.enqueue(PaperEvent::Quote(FixtureDataClient::fixture_quote(
                    InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
                    0.0,
                    ts(3),
                )));
                sim.enqueue(ask(100.0, ts(4)));
                sim.queue_command(TradingCommand::CancelOrder(cancel), 0)
                    .unwrap();
                consumed(&sim).await;
                assert_eq!(
                    sim.cache.borrow().order_ref(&cid).unwrap().status(),
                    OrderStatus::Filled
                );
                sim.stopping.set(true);
                consumer.abort();
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_real_submit_wakes_with_or_without_another_market() {
        tokio::task::LocalSet::new()
            .run_until(async {
                for peer in [true, false] {
                    let sim = order_sim(100);
                    let consumer = sim.spawn_consumer();
                    let t = get_atomic_clock_realtime().get_time_ns();
                    let cmd = limit(&sim.cache, TraderId::from("QUEUE-001"), "A", t);
                    let cid = cmd.client_order_id;
                    sim.enqueue(ask(100.0, t));
                    sim.queue_command(TradingCommand::SubmitOrder(cmd), 100)
                        .unwrap();
                    consumed(&sim).await;
                    assert_eq!(
                        sim.cache.borrow().order_ref(&cid).unwrap().status(),
                        OrderStatus::Submitted
                    );
                    if peer {
                        sim.enqueue(PaperEvent::Quote(FixtureDataClient::fixture_quote(
                            InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
                            0.0,
                            UnixNanos::from(t.as_u64() + 101_000_000),
                        )));
                        consumed(&sim).await;
                    } else {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    assert_eq!(
                        sim.cache.borrow().order_ref(&cid).unwrap().status(),
                        OrderStatus::Filled
                    );
                    assert!(sim.arrivals.borrow().is_empty());
                    sim.stopping.set(true);
                    consumer.abort();
                }
            })
            .await;
    }

    fn funding_window() -> FundingWindow {
        let from_ms = get_atomic_clock_realtime().get_time_ms();
        let mut plan = velo_venues_core::funding::FundingPlan::default();
        plan.record_time(Venue::from("HYPERLIQUID"), from_ms)
            .unwrap();
        FundingWindow {
            from_ms,
            to_ms: from_ms + 120_000,
            plan,
        }
    }

    use crate::live_host::LiveNodeContext;

    fn paper_host_case<F>(case: impl FnOnce(LiveNodeContext) -> F + Send + 'static)
    where
        F: Future<Output = ()> + 'static,
    {
        use crate::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(tokio::task::LocalSet::new().run_until(async {
                let host = LiveNodeHost::build_paper(
                    TraderId::from("PAPER-QUEUE-001"),
                    Venue::from("HYPERLIQUID"),
                    Money::from("100000 USDC"),
                    true,
                    None,
                    None,
                    None,
                )
                .unwrap();
                host.run_hosted(move |ctx| async move {
                    ctx.wait_until_running(Duration::from_secs(5)).await?;
                    case(ctx).await;
                    Ok(())
                })
                .await
                .unwrap();
            }));
        })
        .join()
        .unwrap();
    }

    fn publish_quotes(q: QuoteTick, count: usize) {
        let topic = msgbus::switchboard::get_quotes_topic(q.instrument_id);
        for _ in 0..count {
            msgbus::publish_quote(topic, &q);
        }
    }

    async fn wait_for_order(ctx: &LiveNodeContext, cid: ClientOrderId, expected: OrderStatus) {
        let status = || ctx.node.cache.borrow().order_ref(&cid).unwrap().status();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let current = status();
                if current == expected || current.is_closed() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{cid} still {:?}, expected {expected:?}", status()));
        assert_eq!(status(), expected, "{cid}");
    }

    fn order_list(a: SubmitOrder, b: SubmitOrder, now: UnixNanos) -> SubmitOrderList {
        use nautilus_model::{identifiers::OrderListId, orders::OrderList};
        SubmitOrderList::new(
            a.trader_id,
            None,
            a.strategy_id,
            OrderList::new(
                OrderListId::from("LIST-001"),
                a.instrument_id,
                a.strategy_id,
                vec![a.client_order_id, b.client_order_id],
                now,
            ),
            vec![a.order_init, b.order_init],
            None,
            None,
            None,
            UUID4::new(),
            now,
            None,
        )
    }

    // Defer only the first risk dispatch. Child commands still go through
    // the standard runner, RiskEngine, ExecutionEngine and Paper FIFO.
    fn hold_risk_command(cmd: TradingCommand) -> impl FnOnce() {
        use nautilus_common::runner::{get_trading_cmd_sender, replace_exec_cmd_sender};
        use nautilus_live::runner::{AsyncRunner, AsyncTradingCommandSender};

        let sender = get_trading_cmd_sender();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        replace_exec_cmd_sender(Arc::new(AsyncTradingCommandSender::new(tx)));
        msgbus::send_trading_command(
            msgbus::MessagingSwitchboard::risk_engine_queue_execute(),
            cmd,
        );
        replace_exec_cmd_sender(sender);
        let held = rx.try_recv().unwrap();
        move || AsyncRunner::handle_trading_command(held)
    }

    #[test]
    fn risk_queue_list_without_its_run_denies_every_leg_once() {
        for rebind in [false, true] {
            paper_host_case(move |ctx| async move {
                let sid = StrategyId::from("VELO-STRAT-11-123456789");
                let epoch = Arc::new(AtomicU64::new(1));
                let run = PaperRun::bind(&ctx, sid, 1, epoch.clone()).unwrap();
                let now = get_atomic_clock_realtime().get_time_ns();
                let legs = ["A", "B"].map(|id| ProposedRiskOrder {
                    strategy_id: Some(sid),
                    price: Price::from("50002.0"),
                    ..proposal(id)
                });
                let events = observe_orders();
                let risk = ctx.risk_gate();
                risk.admit(&legs).unwrap();
                let [a, b] = legs
                    .each_ref()
                    .map(|p| limit_plan(&ctx.node.cache, ctx.trader_id, p, now));
                let ids = [a.client_order_id, b.client_order_id];
                let release =
                    hold_risk_command(TradingCommand::SubmitOrderList(order_list(a, b, now)));
                assert_eq!(risk.status().open_orders_count, 2);
                for cid in ids {
                    let cache = ctx.node.cache.borrow();
                    assert_eq!(
                        cache.order_ref(&cid).unwrap().status(),
                        OrderStatus::Initialized
                    );
                    assert!(!cache.is_order_dispatched(&cid));
                }
                epoch.store(2, Ordering::Release);
                assert_eq!(ctx.cancel_strategy_orders_on_fault(sid, 1), 2);
                drop(run);
                // A subsequent registration can never authorize an older command.
                let _next = rebind.then(|| PaperRun::bind(&ctx, sid, 2, epoch).unwrap());
                release();
                for cid in ids {
                    wait_for_order(&ctx, cid, OrderStatus::Denied).await;
                    let events = events.borrow();
                    let mut receipts = events.iter().filter(|e| e.client_order_id() == cid);
                    assert!(matches!(receipts.next(), Some(OrderEventAny::Denied(e))
                            if e.strategy_id == sid && e.reason.as_str().contains("Paper")));
                    assert!(receipts.next().is_none());
                }
                assert_eq!(risk.status().open_orders_count, 0);
                assert_eq!(risk.status().total_open_notional, Decimal::ZERO);
                assert_eq!(ctx.cancel_strategy_orders_on_fault(sid, 1), 0);
                assert_eq!(
                    ctx.node
                        .cache
                        .borrow()
                        .positions_open_count(None, None, None, None, None),
                    0
                );
            });
        }
    }

    async fn freeze_queued_openings(ctx: LiveNodeContext, resume: bool, nuke: bool) {
        use velo_command::protocol::NukeTaskState;
        let gate = ctx.risk_gate();
        let now = get_atomic_clock_realtime().get_time_ns();
        let ids = ["SINGLE", "LIST-A", "LIST-B"];
        let events = observe_orders();
        let [single, a, b] = ids.map(|id| limit(&ctx.node.cache, ctx.trader_id, id, now));
        let list = order_list(a, b, now);
        gate.admit(&ids.map(proposal)).unwrap();
        let PaperEvent::Quote(q) = ask(100.0, now) else {
            unreachable!()
        };
        publish_quotes(q, 1);
        ctx.node
            .exec_engine
            .borrow()
            .execute(TradingCommand::SubmitOrder(single));
        ctx.node
            .exec_engine
            .borrow()
            .execute(TradingCommand::SubmitOrderList(list));
        assert_eq!(gate.status().open_orders_count, 3);
        for cid in ids.map(ClientOrderId::from) {
            let cache = ctx.node.cache.borrow();
            assert!(cache.is_order_dispatched(&cid));
            assert_eq!(
                cache.order_ref(&cid).unwrap().status(),
                OrderStatus::Initialized
            );
        }
        if nuke {
            let report = crate::nuke_manager::execute_kill_switch(&ctx, None, false)
                .await
                .unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched);
            assert!(gate.is_paused());
            assert!(events.borrow().is_empty());
            if resume {
                // An emergency latch can only be cleared by the host's resume protocol.
                ctx.execute_manual_command(&velo_command::command::Command::Resume, None)
                    .await
                    .unwrap();
                assert!(!gate.is_paused());
            }
        } else {
            // No yield: the consumer sees an open gate with a different generation.
            gate.set_paused_in_memory(true, Some(&ctx.node.risk_engine));
            gate.set_paused_in_memory(false, Some(&ctx.node.risk_engine));
            assert!(!gate.is_paused());
            assert!(events.borrow().is_empty());
        }
        for cid in ids.map(ClientOrderId::from) {
            wait_for_order(&ctx, cid, OrderStatus::Denied).await;
            let cache = ctx.node.cache.borrow();
            let order = cache.order_ref(&cid).unwrap();
            assert!(order.filled_qty().is_zero());
            let events = events.borrow();
            let mut receipts = events.iter().filter(|e| e.client_order_id() == cid);
            assert!(matches!(receipts.next(), Some(OrderEventAny::Denied(_))));
            assert!(receipts.next().is_none());
        }
        assert_eq!(gate.status().open_orders_count, 0);
        assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
        assert_eq!(
            ctx.node
                .cache
                .borrow()
                .positions_open_count(None, None, None, None, None),
            0
        );
        if resume {
            // The hosted fixture can publish its own quotes while we await the denials.
            let now = get_atomic_clock_realtime().get_time_ns();
            let PaperEvent::Quote(q) = ask(100.0, now) else {
                unreachable!()
            };
            publish_quotes(q, 1);
            let cmd = limit(&ctx.node.cache, ctx.trader_id, "FRESH", now);
            let cid = cmd.client_order_id;
            gate.admit(&[proposal("FRESH")]).unwrap();
            ctx.node
                .exec_engine
                .borrow()
                .execute(TradingCommand::SubmitOrder(cmd));
            wait_for_order(&ctx, cid, OrderStatus::Filled).await;
        }
    }

    #[test]
    fn paper_nuke_denies_queued_single_and_list_before_submitted() {
        paper_host_case(|ctx| freeze_queued_openings(ctx, false, true));
    }

    #[test]
    fn paper_nuke_immediate_resume_only_permits_new_openings() {
        paper_host_case(|ctx| freeze_queued_openings(ctx, true, true));
    }

    #[test]
    fn paper_same_turn_pause_and_reopen_invalidates_single_and_list() {
        paper_host_case(|ctx| freeze_queued_openings(ctx, true, false));
    }

    #[test]
    fn paper_strategy_freeze_retires_only_its_generation_and_releases_once() {
        let sim = order_sim(0);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::replace_exec_event_sender(tx);
        let risk = &sim.risk_gate;
        // A future timestamp cannot substitute for the captured generation.
        let t =
            UnixNanos::from(get_atomic_clock_realtime().get_time_ns().as_u64() + 60_000_000_000);
        let cmd = limit(&sim.cache, TraderId::from("QUEUE-001"), "STALE", t);
        let cid = cmd.client_order_id;
        let sid = cmd.strategy_id;
        let mut peer = cmd.clone();
        peer.strategy_id = StrategyId::from("PEER-002");
        peer.order_init.strategy_id = peer.strategy_id;
        let peer = TradingCommand::SubmitOrder(peer);
        let peer_stamp = sim.openings.generations(&peer).unwrap();
        let cancel = TradingCommand::CancelOrder(CancelOrder::new(
            cmd.trader_id,
            None,
            sid,
            cmd.instrument_id,
            cid,
            None,
            UUID4::new(),
            t,
            None,
            None,
        ));
        let mut reduce = cmd.clone();
        reduce.order_init.reduce_only = true;
        let reduce = TradingCommand::SubmitOrder(reduce);
        let reduction = sim.openings.generations(&reduce).unwrap();
        let cancellation = sim.openings.generations(&cancel).unwrap();
        risk.admit(&[proposal("STALE")]).unwrap();
        sim.queue_command(TradingCommand::SubmitOrder(cmd), 0)
            .unwrap();
        risk.set_strategy_paused(sid.as_str(), true).unwrap();
        assert_eq!(sim.openings.generations(&peer), Some(peer_stamp));
        risk.set_strategy_paused(sid.as_str(), false).unwrap();
        let revision = risk.state_version();
        let before = revision.load(Ordering::Acquire);
        let event = sim.events.borrow_mut().pop_front().unwrap();
        sim.process_event(event).unwrap();
        assert_eq!(revision.load(Ordering::Acquire), before + 1);
        assert_eq!(risk.status().open_orders_count, 0);
        assert!(
            matches!(rx.try_recv(),Ok(ExecutionEvent::Order(OrderEventAny::Denied(e))) if e.client_order_id == cid)
        );
        assert!(rx.try_recv().is_err());
        risk.on_order_denied(&cid);
        assert_eq!(revision.load(Ordering::Acquire), before + 1);
        risk.set_paused_in_memory(true, None);
        assert!(sim.openings.generations(&peer).is_none());
        assert_eq!(sim.openings.generations(&reduce), Some(reduction));
        assert_eq!(sim.openings.generations(&cancel), Some(cancellation));
    }

    async fn resting_at(ctx: &LiveNodeContext, id: &str, owner: StrategyId) -> SubmitOrder {
        let now = get_atomic_clock_realtime().get_time_ns();
        let p = ProposedRiskOrder {
            price: Price::from("49999.0"),
            strategy_id: Some(owner),
            ..proposal(id)
        };
        let order = limit_plan(&ctx.node.cache, ctx.trader_id, &p, now);
        let q = FixtureDataClient::fixture_quote(order.instrument_id, 0.0, now);
        ctx.node.cache.borrow_mut().add_quote(q).unwrap();
        publish_quotes(q, 1);
        ctx.risk_gate().admit(&[p]).unwrap();
        ctx.node
            .exec_engine
            .borrow()
            .execute(TradingCommand::SubmitOrder(order.clone()));
        wait_for_order(ctx, order.client_order_id, OrderStatus::Accepted).await;
        order
    }

    fn observe_orders() -> Rc<RefCell<Vec<OrderEventAny>>> {
        let events = Rc::new(RefCell::new(Vec::new()));
        let observed = events.clone();
        msgbus::subscribe_order_events(
            "events.order.*".into(),
            TypedHandler::from(move |ev: &OrderEventAny| observed.borrow_mut().push(ev.clone())),
            None,
        );
        events
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Freeze {
        None,
        Halt,
        Reopen,
        Strategy,
        Nuke,
    }

    async fn queued_amend(ctx: LiveNodeContext, freeze: Freeze) {
        use velo_command::command::Command;
        let order = resting_at(&ctx, "REST", StrategyId::from("PROBE-001")).await;
        let cid = order.client_order_id;
        let risk = ctx.risk_gate();
        assert_eq!(risk.status().total_open_notional, Decimal::new(49999, 2));
        let events = observe_orders();
        let id = Rc::new(Cell::new(None));
        let captured = id.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let queued = RefCell::new(Some(tx));
        let host = ctx.clone();
        msgbus::register_trading_command_endpoint(
            msgbus::MessagingSwitchboard::exec_engine_execute(),
            msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                if let TradingCommand::ModifyOrder(m) = &cmd {
                    captured.set(Some(m.command_id));
                    let q = FixtureDataClient::fixture_quote(m.instrument_id, 0.0, m.ts_init);
                    publish_quotes(q, 1024);
                    host.node.exec_engine.borrow().execute(cmd);
                    let gate = host.risk_gate();
                    assert_eq!(gate.status().total_open_notional, Decimal::new(50002, 2));
                    match freeze {
                        Freeze::Halt => {
                            // The operator's persistence thread can complete before Paper
                            // gets another turn on the LocalSet.
                            futures::executor::block_on(
                                host.execute_manual_command(&Command::Halt, None),
                            )
                            .unwrap();
                            assert!(gate.is_paused());
                        }
                        Freeze::Reopen => {
                            gate.set_paused_in_memory(true, None);
                            gate.set_paused_in_memory(false, None);
                        }
                        Freeze::Strategy => {
                            gate.set_strategy_paused(order.strategy_id.as_str(), true)
                                .unwrap();
                            gate.set_strategy_paused(order.strategy_id.as_str(), false)
                                .unwrap();
                        }
                        _ => {}
                    }
                    queued.borrow_mut().take().unwrap().send(()).unwrap();
                } else {
                    host.node.exec_engine.borrow().execute(cmd);
                }
            }),
        );
        let amend = Command::Amend {
            order_id: cid.to_string(),
            price: Some(Decimal::from(50002)),
            amount: None,
            symbol: None,
        };
        let (receipt, ()) = tokio::time::timeout(Duration::from_secs(4), async {
            tokio::join!(ctx.execute_manual_command(&amend, None), async {
                rx.await.unwrap();
                if freeze == Freeze::Nuke {
                    let report = crate::nuke_manager::execute_kill_switch(&ctx, None, false)
                        .await
                        .unwrap();
                    assert_eq!(
                        report.state,
                        velo_command::protocol::NukeTaskState::CompletedLatched
                    );
                }
            })
        })
        .await
        .unwrap();
        if freeze == Freeze::None {
            receipt.unwrap();
            wait_for_order(&ctx, cid, OrderStatus::Filled).await;
            assert!(
                events
                    .borrow()
                    .iter()
                    .any(|e| matches!(e, OrderEventAny::Updated(_)))
            );
            return;
        }
        assert_eq!(receipt.unwrap_err().code, "amend_rejected", "{freeze:?}");
        let events = events.borrow();
        let denials = events
            .iter()
            .filter_map(|e| match e {
                OrderEventAny::ModifyDenied(d) => Some((d.client_order_id, d.causation_id)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(denials, [(cid, Some(id.get().unwrap()))]);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, OrderEventAny::Updated(_) | OrderEventAny::Filled(_)))
        );
        let cache = ctx.node.cache.borrow();
        let original = cache.order_ref(&cid).unwrap();
        assert!(original.filled_qty().is_zero());
        assert_eq!(original.price(), Some(Price::from("49999.0")));
        if freeze == Freeze::Nuke {
            assert_eq!(original.status(), OrderStatus::Canceled);
            assert_eq!(risk.status().total_open_notional, Decimal::ZERO);
        } else {
            assert_eq!(original.status(), OrderStatus::Accepted);
            assert_eq!(risk.status().total_open_notional, Decimal::new(49999, 2));
        }
    }

    #[test]
    fn paper_amend_halt_blocks_queued_risk_increase() {
        paper_host_case(|ctx| queued_amend(ctx, Freeze::Halt));
    }

    #[test]
    fn paper_amend_permitted_update_crosses_the_book() {
        paper_host_case(|ctx| queued_amend(ctx, Freeze::None));
    }

    #[test]
    fn paper_amend_cannot_survive_reopen_strategy_freeze_or_nuke() {
        for freeze in [Freeze::Reopen, Freeze::Strategy, Freeze::Nuke] {
            paper_host_case(move |ctx| queued_amend(ctx, freeze));
        }
    }

    fn amend_to(order: &SubmitOrder, price: &str) -> ModifyOrder {
        ModifyOrder::new(
            order.trader_id,
            None,
            order.strategy_id,
            order.instrument_id,
            order.client_order_id,
            None,
            None,
            Some(Price::from(price)),
            None,
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
            None,
            None,
        )
    }

    #[test]
    fn risk_queue_orphaned_amend_preserves_the_resting_order_until_cancel() {
        paper_host_case(|ctx| async move {
            let owner = StrategyId::from("VELO-STRAT-33-123456789");
            let epoch = Arc::new(AtomicU64::new(1));
            let run = PaperRun::bind(&ctx, owner, 1, epoch.clone()).unwrap();
            let order = resting_at(&ctx, "REST", owner).await;
            let cid = order.client_order_id;
            let cmd = amend_to(&order, "50002.0");
            let id = cmd.command_id;
            let risk = ctx.risk_gate();
            let events = observe_orders();
            risk.admit_amend(&cid, cmd.price, None, None).unwrap();
            risk.bind_amend(&cid, id);
            let release = hold_risk_command(TradingCommand::ModifyOrder(cmd));
            assert_eq!(risk.status().total_open_notional, Decimal::new(50002, 2));
            epoch.store(2, Ordering::Release);
            drop(run);
            release();
            tokio::time::timeout(Duration::from_secs(2), async {
                while events.borrow().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(
                matches!(events.borrow().as_slice(), [OrderEventAny::ModifyDenied(e)]
                if e.client_order_id == cid && e.strategy_id == owner
                    && e.causation_id == Some(id) && e.reason.as_str().contains("Paper"))
            );
            assert_eq!(risk.status().total_open_notional, Decimal::new(49999, 2));
            let venue_id = {
                let cache = ctx.node.cache.borrow();
                let original = cache.order_ref(&cid).unwrap();
                assert_eq!(original.status(), OrderStatus::Accepted);
                assert_eq!(original.price(), Some(Price::from("49999.0")));
                original.venue_order_id()
            };
            // As in the live host, cancels go directly to the execution queue.
            msgbus::send_trading_command(
                msgbus::MessagingSwitchboard::exec_engine_queue_execute(),
                TradingCommand::CancelOrder(CancelOrder::new(
                    ctx.trader_id,
                    None,
                    owner,
                    order.instrument_id,
                    cid,
                    venue_id,
                    UUID4::new(),
                    get_atomic_clock_realtime().get_time_ns(),
                    None,
                    None,
                )),
            );
            wait_for_order(&ctx, cid, OrderStatus::Canceled).await;
            assert_eq!(risk.status().total_open_notional, Decimal::ZERO);
            assert_eq!(risk.status().open_orders_count, 0);
        });
    }

    #[test]
    fn paper_amend_mixed_batch_fences_only_stale_increases_by_child_owner_and_uuid() {
        mixed_amendments(false);
    }

    #[test]
    fn risk_queue_batch_denies_only_the_orphaned_increase_and_keeps_manual_orders() {
        mixed_amendments(true);
    }

    fn mixed_amendments(before_client: bool) {
        paper_host_case(move |ctx| async move {
            let owner = StrategyId::from("VELO-STRAT-22-123456789");
            let epoch = Arc::new(AtomicU64::new(1));
            let run = PaperRun::bind(&ctx, owner, 1, epoch.clone()).unwrap();
            let stale = resting_at(&ctx, "STALE", owner).await;
            let shrink = resting_at(&ctx, "SHRINK", owner).await;
            let peer = resting_at(
                &ctx,
                "PEER",
                StrategyId::from(if before_client {
                    crate::manual_desk::MANUAL_DESK_STRATEGY_ID
                } else {
                    "PEER-002"
                }),
            )
            .await;
            let risk = ctx.risk_gate();
            let previous = UUID4::new();
            risk.admit_amend(
                &stale.client_order_id,
                Some(Price::from("49999.5")),
                None,
                None,
            )
            .unwrap();
            risk.bind_amend(&stale.client_order_id, previous);
            let changes = [
                amend_to(&stale, "50002.0"),
                amend_to(&shrink, "49998.0"),
                amend_to(&peer, "50000.0"),
            ];
            let legs = changes
                .each_ref()
                .map(|c| (c.client_order_id, c.price, None));
            risk.admit_batch_amend(&legs, None).unwrap();
            for c in &changes {
                risk.bind_amend(&c.client_order_id, c.command_id);
            }
            assert_eq!(risk.status().total_open_notional, Decimal::new(150001, 2));
            let ids = changes.each_ref().map(|c| c.command_id);
            let events = observe_orders();
            let now = get_atomic_clock_realtime().get_time_ns();
            publish_quotes(
                FixtureDataClient::fixture_quote(peer.instrument_id, 0.0, now),
                128,
            );
            let batch = BatchModifyOrders::new(
                ctx.trader_id,
                None,
                peer.strategy_id,
                peer.instrument_id,
                changes.into(),
                UUID4::new(),
                now,
                None,
                None,
            );
            let command = TradingCommand::ModifyOrders(batch);
            if before_client {
                let release = hold_risk_command(command);
                epoch.store(2, Ordering::Release);
                drop(run);
                assert!(events.borrow().is_empty());
                release();
            } else {
                ctx.node.exec_engine.borrow().execute(command);
                risk.set_strategy_paused(owner.as_str(), true).unwrap();
                risk.set_strategy_paused(owner.as_str(), false).unwrap();
            }
            tokio::time::timeout(Duration::from_secs(2), async {
                while events.borrow().len() < 3 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let events = events.borrow();
            assert_eq!(events.len(), 3, "{events:?}");
            for (i, o) in [&stale, &shrink, &peer].into_iter().enumerate() {
                let event = events
                    .iter()
                    .find(|e| e.client_order_id() == o.client_order_id)
                    .unwrap();
                assert_eq!(event.strategy_id(), o.strategy_id);
                match event {
                    OrderEventAny::ModifyDenied(e) if i == 0 => {
                        assert_eq!(e.causation_id, Some(ids[i]));
                        assert!(e.reason.as_str().contains("Paper"));
                    }
                    OrderEventAny::Updated(e) if i != 0 => assert_eq!(e.causation_id, Some(ids[i])),
                    other => panic!("unexpected child receipt {other:?}"),
                }
                let cache = ctx.node.cache.borrow();
                let order = cache.order_ref(&o.client_order_id).unwrap();
                assert_eq!(
                    order.price(),
                    Some(Price::from(["49999.0", "49998.0", "50000.0"][i]))
                );
                assert_eq!(order.status(), OrderStatus::Accepted);
            }
            // The unrelated earlier pending version still reserves 499.995.
            assert_eq!(risk.status().total_open_notional, Decimal::new(1499975, 3));
            risk.reject_amend(&stale.client_order_id, Some(previous));
            assert_eq!(risk.status().total_open_notional, Decimal::new(149997, 2));
        });
    }

    #[test]
    fn paper_amend_reduce_only_is_not_an_opening() {
        let sim = order_sim(0);
        let p = ProposedRiskOrder {
            strategy_id: Some(StrategyId::from("VELO-STRAT-22-123456789")),
            reduce_only: true,
            ..proposal("EXIT")
        };
        let order = limit_plan(
            &sim.cache,
            TraderId::from("QUEUE-001"),
            &p,
            get_atomic_clock_realtime().get_time_ns(),
        );
        let cmd = amend_to(&order, "1010.0");
        let stamp = sim.stamp_amend(&cmd);
        sim.risk_gate.set_paused_in_memory(true, None);
        assert!(sim.valid_amend(&cmd, &stamp));
    }

    #[test]
    fn paper_fault_withdraws_dispatched_opening_before_venue_id() {
        paper_host_case(|ctx| async move {
            let generation = 7;
            let epoch = Arc::new(AtomicU64::new(generation));
            let run = PaperRun::bind(
                &ctx,
                StrategyId::from("PROBE-001"),
                generation,
                epoch.clone(),
            )
            .unwrap();
            let now = get_atomic_clock_realtime().get_time_ns();
            let cmd = limit(&ctx.node.cache, ctx.trader_id, "RUN", now);
            let (sid, cid) = (cmd.strategy_id, cmd.client_order_id);
            let events = observe_orders();
            ctx.risk_gate().admit(&[proposal("RUN")]).unwrap();
            let PaperEvent::Quote(q) = ask(100.0, now) else {
                unreachable!()
            };
            publish_quotes(q, 256);
            ctx.node
                .exec_engine
                .borrow()
                .execute(TradingCommand::SubmitOrder(cmd));
            assert!(ctx.node.cache.borrow().is_order_dispatched(&cid));
            // Same revocation and sweep as the callback error in live_loop.
            epoch
                .compare_exchange(
                    generation,
                    generation + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .unwrap();
            ctx.cancel_strategy_orders_on_fault(sid, generation);
            drop(run);
            wait_for_order(&ctx, cid, OrderStatus::Denied).await;
            assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
            assert!(
                matches!(events.borrow().as_slice(),[OrderEventAny::Denied(d)] if d.client_order_id==cid)
            );
        });
    }

    async fn resting_gtc(ctx: &LiveNodeContext) -> SubmitOrder {
        let now = get_atomic_clock_realtime().get_time_ns();
        let cmd = limit(&ctx.node.cache, ctx.trader_id, "REST", now);
        let cid = cmd.client_order_id;
        ctx.risk_gate().admit(&[proposal("REST")]).unwrap();
        publish_quotes(
            FixtureDataClient::fixture_quote(cmd.instrument_id, 0.0, now),
            1,
        );
        ctx.node
            .exec_engine
            .borrow()
            .execute(TradingCommand::SubmitOrder(cmd.clone()));
        wait_for_order(ctx, cid, OrderStatus::Accepted).await;
        cmd
    }

    #[test]
    fn paper_batch_cancel_overflow_reports_not_sent_to_manual_waiter() {
        use velo_command::{command::Command, protocol::ExchangeResult};
        paper_host_case(|ctx| async move {
            let order = resting_gtc(&ctx).await;
            let cid = order.client_order_id;
            let now = get_atomic_clock_realtime().get_time_ns();
            let q = FixtureDataClient::fixture_quote(order.instrument_id, 0.0, now);
            let engine = Rc::downgrade(&ctx.node.exec_engine);
            let gate = ctx.risk_gate();
            let guard = gate.clone();
            // Surround the real engine dispatch with a synchronous market burst,
            // leaving no yield point for Paper to consume the final queue slot.
            msgbus::register_trading_command_endpoint(
                msgbus::MessagingSwitchboard::exec_engine_execute(),
                msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                    let TradingCommand::CancelOrders(batch) = &cmd else {
                        panic!("expected batch cancel")
                    };
                    assert_eq!(batch.cancels.len(), 1);
                    assert_ne!(batch.cancels[0].command_id, batch.command_id);
                    publish_quotes(q, PAPER_QUEUE_CAPACITY - 1);
                    engine.upgrade().unwrap().borrow().execute(cmd);
                    assert!(!guard.is_paused());
                    publish_quotes(q, 1);
                    assert!(guard.is_paused());
                }),
            );
            let outcome = tokio::time::timeout(
                Duration::from_secs(2),
                ctx.execute_manual_command(&Command::CancelAll { symbol: None }, None),
            )
            .await
            .expect("local cancellation did not resolve promptly")
            .unwrap();
            let Some(ExchangeResult::CancelBatch(result)) = outcome.exchange else {
                panic!("no batch result")
            };
            assert_eq!(
                (
                    result.not_sent,
                    result.unknown,
                    result.rejected,
                    result.canceled
                ),
                (1, 0, 0, 0)
            );
            assert_eq!(
                ctx.node.cache.borrow().order_ref(&cid).unwrap().status(),
                OrderStatus::Accepted
            );
            assert_eq!(gate.status().open_orders_count, 1);
            assert_eq!(gate.status().total_open_notional, Decimal::new(105, 2));
        });
    }

    #[test]
    fn paper_batch_modify_denial_only_rolls_back_the_matching_version() {
        paper_host_case(|ctx| async move {
            let order = resting_gtc(&ctx).await;
            let cid = order.client_order_id;
            let gate = ctx.risk_gate();
            let first = UUID4::new();
            let second = UUID4::new();
            for (id, qty) in [(first, 2), (second, 3)] {
                gate.admit_amend(&cid, None, Some(Decimal::new(qty, 2)), None)
                    .unwrap();
                gate.bind_amend(&cid, id);
            }
            assert_eq!(gate.status().total_open_notional, Decimal::new(315, 2));
            let denied = Rc::new(RefCell::new(Vec::new()));
            let receipts = denied.clone();
            msgbus::subscribe_order_events(
                "events.order.*".into(),
                TypedHandler::from(move |ev: &OrderEventAny| {
                    if let OrderEventAny::ModifyDenied(e) = ev {
                        receipts
                            .borrow_mut()
                            .push((e.client_order_id, e.causation_id));
                    }
                }),
                None,
            );
            let now = get_atomic_clock_realtime().get_time_ns();
            let change = ModifyOrder::new(
                ctx.trader_id,
                None,
                order.strategy_id,
                order.instrument_id,
                cid,
                None,
                Some(Quantity::from("0.03000")),
                None,
                None,
                second,
                now,
                None,
                None,
            );
            let batch = BatchModifyOrders::new(
                ctx.trader_id,
                None,
                order.strategy_id,
                order.instrument_id,
                vec![change],
                UUID4::new(),
                now,
                None,
                None,
            );
            let q = FixtureDataClient::fixture_quote(order.instrument_id, 0.0, now);
            publish_quotes(q, PAPER_QUEUE_CAPACITY - 1);
            ctx.node
                .exec_engine
                .borrow()
                .execute(TradingCommand::ModifyOrders(batch));
            publish_quotes(q, 1);
            tokio::time::timeout(Duration::from_secs(2), async {
                while denied.borrow().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("missing correlated local modification denial");
            assert_eq!(*denied.borrow(), [(cid, Some(second))]);
            assert_eq!(
                ctx.node.cache.borrow().order_ref(&cid).unwrap().status(),
                OrderStatus::Accepted
            );
            assert_eq!(gate.status().total_open_notional, Decimal::new(210, 2));
            gate.reject_amend(&cid, Some(first));
            assert_eq!(gate.status().total_open_notional, Decimal::new(105, 2));
        });
    }

    #[test]
    fn paper_host_reports_overflow_and_closes_actual_opening_gate_with_or_without_funding() {
        use crate::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};
        use velo_command::protocol::RecoveryState;
        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for funded in [true, false] {
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(tokio::task::LocalSet::new().run_until(async {
                    let trader = TraderId::from("PAPER-HEALTH-001");
                    let host = LiveNodeHost::build_paper_with_settlement(
                        trader,
                        Venue::from("HYPERLIQUID"),
                        Money::from("100000 USDC"),
                        true,
                        None,
                        None,
                        None,
                        None,
                        None,
                        funded.then(funding_window),
                    )
                    .unwrap();
                    host.run_hosted(move |ctx| async move {
                        ctx.wait_until_running(Duration::from_secs(5)).await?;
                        assert_eq!(ctx.recovery_status().state, RecoveryState::Ready);
                        let gate = ctx.risk_gate();
                        let now = get_atomic_clock_realtime().get_time_ns();
                        let cmd = limit(&ctx.node.cache, trader, "HOST", now);
                        let cid = cmd.client_order_id;
                        gate.admit(&[proposal("HOST")]).unwrap();
                        let q = FixtureDataClient::fixture_quote(cmd.instrument_id, 0.0, now);
                        let topic = msgbus::switchboard::get_quotes_topic(q.instrument_id);
                        for _ in 1..PAPER_QUEUE_CAPACITY {
                            msgbus::publish_quote(topic, &q);
                        }
                        ctx.node
                            .exec_engine
                            .borrow()
                            .execute(TradingCommand::SubmitOrder(cmd));
                        assert_eq!(gate.status().open_orders_count, 1);
                        msgbus::publish_quote(topic, &q);
                        let status = ctx.recovery_status();
                        assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
                        assert!(status.last_error.unwrap().contains("queue overflow"));
                        assert!(gate.admit(&[proposal("BLOCKED")]).is_err());
                        assert_eq!(gate.status().open_orders_count, 0);
                        tokio::time::timeout(Duration::from_secs(2), async {
                            while ctx.node.cache.borrow().order_ref(&cid).unwrap().status()
                                != OrderStatus::Denied
                            {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await?;
                        // Clearing an unrelated account recovery flag cannot revive this instance.
                        gate.set_reconcile_blocking(false);
                        assert_ne!(ctx.recovery_status().state, RecoveryState::Ready);
                        assert!(gate.admit(&[proposal("AFTER")]).is_err());
                        Ok(())
                    })
                    .await
                    .unwrap();
                }));
            })
            .join()
            .unwrap();
        }
    }

    #[tokio::test]
    async fn running_consumer_faults_preserve_unknown_orders_and_deny_only_unsent_submits() {
        tokio::task::LocalSet::new().run_until(async {
            for funded in [false,true] {
                for fault in ["queue overflow","arrival table overflow","consumer exited"] {
                    let mut sim = order_sim(60_000);
                    let (tx,mut rx) = tokio::sync::mpsc::unbounded_channel();
                    nautilus_common::live::runner::replace_exec_event_sender(tx);
                    if funded {
                        sim.funding = Some((Rc::new(FundingClock::paper(sim.cache.clone(),
                            Venue::from("HYPERLIQUID"),sim.inner.account_id(),funding_window()).unwrap()),Arc::default()));
                    }
                    let consumer = sim.spawn_consumer();
                    let now = get_atomic_clock_realtime().get_time_ns();
                    let trader = TraderId::from("QUEUE-001");
                    let prior = limit(&sim.cache,trader,"PRIOR",now);
                    let prior_id = prior.client_order_id;
                    sim.risk_gate.admit(&[proposal("PRIOR")]).unwrap();
                    sim.enqueue(ask(100.0,now));
                    sim.queue_command(TradingCommand::SubmitOrder(prior),60_000).unwrap();
                    consumed(&sim).await;
                    let later = limit(&sim.cache,trader,"LATER",now);
                    let later_id = later.client_order_id;
                    sim.risk_gate.admit(&[proposal("LATER")]).unwrap();
                    assert_eq!(sim.risk_gate.status().open_orders_count,2);
                    let cancel = CancelOrder::new(trader,None,later.strategy_id,later.instrument_id,prior_id,None,UUID4::new(),now,None,None);
                    let modify = ModifyOrder::new(trader,None,later.strategy_id,later.instrument_id,prior_id,None,None,Some(Price::from("102.0")),None,UUID4::new(),now,None,None);
                    let (modify_id,cancel_id) = (modify.command_id,cancel.command_id);
                    sim.queue_command(TradingCommand::ModifyOrder(modify),0).unwrap();
                    sim.queue_command(TradingCommand::CancelOrder(cancel),0).unwrap();
                    if fault == "queue overflow" {
                        for _ in 2..PAPER_QUEUE_CAPACITY-1 { sim.enqueue(ask(110.0,now)); }
                    }
                    sim.queue_command(TradingCommand::SubmitOrder(later),60_000).unwrap();
                    match fault {
                        "queue overflow" => {
                            assert_eq!(sim.events.borrow().len(),PAPER_QUEUE_CAPACITY);
                            sim.enqueue(ask(100.0,now));
                        }
                        "arrival table overflow" => {
                            for i in 1..PAPER_QUEUE_CAPACITY { sim.schedule_arrival(now,i as u64); }
                            let extra = limit(&sim.cache,trader,"EXTRA",now);
                            assert!(sim.queue_command(TradingCommand::SubmitOrder(extra),60_000).is_err());
                        }
                        _ => { consumer.abort(); }
                    }
                    let _ = consumer.await;
                    assert!(sim.host_error.borrow().as_ref().unwrap().contains(fault));
                    assert_eq!(sim.overflows.get(),u64::from(fault != "consumer exited"));
                    assert!(sim.risk_gate.reconcile_blocking());
                    assert!(sim.risk_gate.admit(&[proposal("NEW")]).is_err());
                    assert_eq!(sim.risk_gate.status().open_orders_count,1);
                    assert!(sim.events.borrow().is_empty());
                    if let Some((_,unsettled)) = &sim.funding { assert!(unsettled.load(Ordering::Acquire)); }
                    assert!(matches!(rx.try_recv(),Ok(ExecutionEvent::Order(OrderEventAny::ModifyDenied(e))) if e.client_order_id == prior_id && e.causation_id == Some(modify_id)));
                    assert!(matches!(rx.try_recv(),Ok(ExecutionEvent::Order(OrderEventAny::CancelDenied(e))) if e.client_order_id == prior_id && e.causation_id == Some(cancel_id)));
                    let ExecutionEvent::Order(event @ OrderEventAny::Denied(_)) = rx.try_recv().unwrap() else {panic!("missing denial")};
                    sim.cache.borrow_mut().update_order(&event).unwrap();
                    assert_eq!(sim.cache.borrow().order_ref(&later_id).unwrap().status(),OrderStatus::Denied);
                    assert_eq!(sim.cache.borrow().order_ref(&prior_id).unwrap().status(),OrderStatus::Submitted);
                    sim.risk_gate.release(&prior_id);
                    assert_eq!(sim.risk_gate.status().open_orders_count,0);
                }
            }
        }).await;
    }

    #[tokio::test]
    async fn paper_consumer_preserves_fifo_across_event_types_and_arrivals() {
        let probe = Rc::new(Probe::default());
        let sim = queued_sim(probe.clone());
        let a = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let b = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let start = get_atomic_clock_realtime().get_time_ns().as_u64() + 60_000_000_000;
        let [t0, t1, t2, t3, t4, t5] =
            [0u64, 1, 2, 3, 4, 5].map(|i| UnixNanos::from(start + i * 1_000_000));
        let quote = FixtureDataClient::fixture_quote(a, 0.0, t0);
        sim.enqueue(PaperEvent::Quote(quote));
        sim.enqueue(PaperEvent::Mark(MarkPriceUpdate::new(
            a,
            quote.ask_price,
            t1,
            t1,
        )));
        sim.enqueue(PaperEvent::Trade(TradeTick::new(
            a,
            quote.ask_price,
            quote.ask_size,
            AggressorSide::Buy,
            TradeId::from("paper-1"),
            t2,
            t2,
        )));
        let flush = FixtureDataClient::fixture_quote(a, 1.0, t3);
        assert_eq!(sim.schedule_arrival(t3, 1), Some(t4));
        sim.enqueue(PaperEvent::Quote(flush));
        let mut clear = OrderBookDelta::clear(b, 1, t5, t5);
        clear.flags |= RecordFlag::F_LAST as u8;
        sim.enqueue(PaperEvent::Depth(
            OrderBookDeltas::new(b, vec![clear]),
            None,
        ));
        tokio::select! {
            _ = sim.consume() => panic!("consumer stopped"),
            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
        sim.check().unwrap();
        assert_eq!(probe.0.take(), [t0, t1, t2, t3, t4, t5]);
        assert_eq!(sim.quote_books.borrow()[&a].bid_price, flush.bid_price);
        assert!(sim.live_mark_instruments.borrow().contains(&a));
        assert!(sim.arrivals.borrow().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn paper_consumer_wakes_without_a_followup_tick() {
        let probe = Rc::new(Probe::default());
        let sim = queued_sim(probe.clone());
        let due = sim
            .schedule_arrival(get_atomic_clock_realtime().get_time_ns(), 1000)
            .unwrap();
        tokio::select! {
            _ = sim.consume() => panic!("consumer exited before the deadline"),
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
        }
        assert!(sim.arrivals.borrow().is_empty());
        assert_eq!(probe.0.borrow().last(), Some(&due));
    }

    #[test]
    fn cross_market_arrival_settles_before_only_the_other_market_ticks() {
        let spec = build_hyperliquid_simulated_venue(&SimulatedVenueOptions {
            execution: SimExecutionParams::default().with_latencies(0, None, Some(5)),
            ..Default::default()
        })
        .unwrap();
        let instruments = FixtureDataClient::default_instruments(spec.venue);
        let (a, b) = (instruments[0].id(), instruments[1].id());
        let trader = TraderId::from("ARRIVAL-001");
        let (t0, t5, t6) = (
            UnixNanos::from_millis(1000),
            UnixNanos::from_millis(1005),
            UnixNanos::from_millis(1006),
        );
        let command = || {
            CancelAllOrders::new(
                trader,
                None,
                nautilus_model::identifiers::StrategyId::from("PROBE-001"),
                a,
                None,
                UUID4::new(),
                t0,
                None,
                None,
            )
        };
        let probe = Rc::new(Probe::default());
        let modules = || vec![SimulationModuleHandle::from_rc(probe.clone())];
        let mut engine = BacktestEngine::new(
            BacktestEngineConfig::builder()
                .trader_id(trader)
                .load_state(false)
                .save_state(false)
                .bypass_logging(true)
                .build(),
        )
        .unwrap();
        engine
            .add_venue(
                velo_backtest::execution::host::build_backtest_venue_config(
                    &spec,
                    engine.kernel().clock.clone(),
                    modules(),
                )
                .unwrap(),
            )
            .unwrap();
        for inst in &instruments {
            engine.add_instrument(inst).unwrap();
        }
        let market = |id, ts| {
            let q = FixtureDataClient::fixture_quote(id, 0.0, ts);
            OrderBookDeltas::new(
                id,
                vec![
                    OrderBookDelta::clear(id, 1, ts, ts),
                    OrderBookDelta::new(
                        id,
                        BookAction::Add,
                        BookOrder::new(OrderSide::Buy, q.bid_price, q.bid_size, 0),
                        RecordFlag::F_SNAPSHOT as u8,
                        1,
                        ts,
                        ts,
                    ),
                    OrderBookDelta::new(
                        id,
                        BookAction::Add,
                        BookOrder::new(OrderSide::Sell, q.ask_price, q.ask_size, 0),
                        RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8,
                        1,
                        ts,
                        ts,
                    ),
                ],
            )
        };
        for (id, ts) in [(a, t0), (b, t6)] {
            engine
                .add_data(
                    vec![Data::BookDeltas(Box::new(market(id, ts)))],
                    None,
                    false,
                    true,
                )
                .unwrap();
            engine.run(None, None, None, true).unwrap();
            engine.clear_data();
            if ts == t0 {
                engine
                    .kernel()
                    .exec_engine
                    .borrow()
                    .execute(TradingCommand::CancelAllOrders(command()));
            }
        }
        // Check before end(): its unconditional final drain must not mask a missed wake.
        let backtest = probe.0.take();
        assert_eq!(backtest, [t0, t5, t6]);
        engine.end().unwrap();
        engine.dispose();

        for timer_wins in [true, false] {
            let sim = PaperSimState::new(
                trader,
                AccountId::from("HYPERLIQUID-001"),
                Rc::new(RefCell::new(Cache::default())),
                build_simulated_venue_config(&spec, InsertDelay::Exchange, modules()).unwrap(),
                LiveRiskSupervisor::in_memory(),
            )
            .unwrap();
            for inst in &instruments {
                sim.register_inst(&mut sim.exchange.borrow_mut(), inst.clone());
            }
            let tick = |id, ts| {
                sim.advance_clock(ts);
                sim.exchange
                    .borrow_mut()
                    .process_order_book_deltas(&market(id, ts))
                    .unwrap();
                sim.settle(ts);
            };
            tick(a, t0);
            sim.inner.cancel_all_orders(command()).unwrap();
            assert_eq!(sim.schedule_arrival(t0, 5), Some(t5));
            assert_eq!(sim.schedule_arrival(t0, 5), None);
            assert!(sim.exchange.borrow().has_pending_commands(t5));
            if timer_wins {
                sim.advance_clock(t5);
                sim.settle(t5);
            }
            tick(b, t6);
            sim.check().unwrap();
            assert!(!sim.exchange.borrow().has_pending_commands(t6));
            assert_eq!(probe.0.take(), backtest);
        }
    }

    fn test_exchange() -> SimulatedExchange {
        let venue = Venue::from("HYPERLIQUID");
        let config = NautilusSimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Hedging)
            .account_type(AccountType::Margin)
            .book_type(BookType::L2_MBP)
            .liquidity_consumption(true)
            .starting_balances(vec![Money::from("100000 USDC")])
            .fee_model(FeeModelHandle::new(MakerTakerFeeModel::new(
                Decimal::ZERO,
                Decimal::ZERO,
            )))
            .build()
            .unwrap();
        let mut exchange = SimulatedExchange::new(
            config,
            Rc::new(RefCell::new(Cache::default())),
            Rc::new(RefCell::new(VirtualClock::new())),
        )
        .unwrap();
        for instrument in FixtureDataClient::default_instruments(venue) {
            exchange.add_instrument(instrument).unwrap();
        }
        exchange
    }

    #[test]
    fn stale_depth_cannot_restore_phantom_levels_and_compact_updates_resync() {
        let mut exchange = test_exchange();
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut quotes = HashMap::new();
        let mut managed = OrderBook::new(id, BookType::L2_MBP);
        let level = |side, px, t: u64| {
            OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(side, Price::from(px), Quantity::from("2.00000"), 0),
                0,
                t,
                t.into(),
                t.into(),
            )
        };
        let snapshot = OrderBookDeltas::new(
            id,
            vec![
                OrderBookDelta::clear(id, 1, 1.into(), 1.into()),
                level(OrderSide::Buy, "50000.0", 1),
                level(OrderSide::Sell, "50001.0", 1),
                level(OrderSide::Sell, "50002.0", 1),
            ],
        );
        managed.apply_deltas(&snapshot).unwrap();
        exchange.process_order_book_deltas(&snapshot).unwrap();
        let q = FixtureDataClient::fixture_quote(id, 22.0, 2.into());
        LiveSimulatedPaperClient::update_quote(&mut exchange, &mut quotes, q).unwrap();
        let current = exchange.get_book(id).unwrap();
        assert_eq!(current.best_ask_price(), Some(q.ask_price));
        assert_eq!(current.asks(None).count(), 1);
        assert!(
            LiveSimulatedPaperClient::depth_update(
                &snapshot,
                Some(&managed),
                Some(&q),
                Some(current),
                true,
            )
            .is_none()
        );
        let compact = OrderBookDeltas::new(id, vec![level(OrderSide::Sell, "50003.0", 3)]);
        managed.apply_deltas(&compact).unwrap();
        let fresh = LiveSimulatedPaperClient::depth_update(
            &compact,
            Some(&managed),
            Some(&q),
            Some(current),
            true,
        )
        .unwrap();
        assert_eq!(fresh.deltas[0].action, BookAction::Clear);
        exchange.process_order_book_deltas(&fresh).unwrap();
        let current = exchange.get_book(id).unwrap();
        assert_eq!(current.asks(None).count(), 3);
        assert_eq!(current.best_ask_price(), Some(Price::from("50001.0")));

        let gap = OrderBookDeltas::new(id, vec![OrderBookDelta::clear(id, 4, 4.into(), 4.into())]);
        managed.apply_deltas(&gap).unwrap();
        // A clear can share a millisecond with the last BBO. The active
        // multi-level book must still be invalidated.
        let same_time = FixtureDataClient::fixture_quote(id, 0.0, 4.into());
        let clear = LiveSimulatedPaperClient::depth_update(
            &gap,
            Some(&managed),
            Some(&same_time),
            Some(current),
            false,
        )
        .unwrap();
        exchange.process_order_book_deltas(&clear).unwrap();
        assert_eq!(exchange.get_book(id).unwrap().best_ask_price(), None);
    }

    #[test]
    fn only_a_fresh_quote_for_the_instrument_replaces_its_liquidity() {
        let mut exchange = test_exchange();
        let eth = QuoteTick::new(
            InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
            Price::from("3000.00"),
            Price::from("3001.00"),
            Quantity::from("5.0000"),
            Quantity::from("5.0000"),
            2.into(),
            2.into(),
        );
        let btc = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("50000.0"),
            Price::from("50001.0"),
            Quantity::from("2.00000"),
            Quantity::from("2.00000"),
            3.into(),
            3.into(),
        );
        let mut quotes = HashMap::new();
        LiveSimulatedPaperClient::update_quote(&mut exchange, &mut quotes, eth).unwrap();
        let updates = exchange.get_book(eth.instrument_id).unwrap().update_count;
        for ignored in [
            eth,
            QuoteTick {
                ts_init: 4.into(),
                ..eth
            },
            QuoteTick {
                ts_event: 1.into(),
                ts_init: 3.into(),
                ..eth
            },
            btc,
        ] {
            LiveSimulatedPaperClient::update_quote(&mut exchange, &mut quotes, ignored).unwrap();
            assert_eq!(
                exchange.get_book(eth.instrument_id).unwrap().update_count,
                updates
            );
        }
        assert!(exchange.get_book(btc.instrument_id).unwrap().update_count > 0);
        let repriced = QuoteTick {
            ask_price: Price::from("3001.01"),
            ts_init: 5.into(),
            ..eth
        };
        let resized = QuoteTick {
            ask_size: Quantity::from("4.0000"),
            ts_init: 6.into(),
            ..repriced
        };
        let fresh = QuoteTick {
            ts_event: 3.into(),
            ts_init: 7.into(),
            ..resized
        };
        let mut updates = updates;
        for accepted in [repriced, resized, fresh] {
            LiveSimulatedPaperClient::update_quote(&mut exchange, &mut quotes, accepted).unwrap();
            let count = exchange.get_book(eth.instrument_id).unwrap().update_count;
            assert!(count > updates, "{accepted:?}");
            updates = count;
        }
    }
}
