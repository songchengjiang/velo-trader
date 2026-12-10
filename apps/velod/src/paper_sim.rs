//! Paper trading simulation clients for `--environment paper` hosted inside Nautilus `LiveNode`
//! via `LiveNodeBuilder::add_simulated_exec_client` (Architecture Decision D5).
//!
//! Provides:
//! 1. [`VeloPaperExecClientFactory`]: implements Nautilus [`SimulatedExecutionClientFactory`]
//!    backed by Nautilus's own [`SimulatedExchange`] + [`BacktestExecutionClient`], matching
//!    against live (or offline fixture) quotes in `Cache` and emitting native Nautilus
//!    `OrderAccepted`, `OrderFilled`, `OrderCanceled`, `PositionOpened`, and `AccountState` events.
//! 2. [`FixtureDataClientFactory`]: lightweight offline [`DataClientFactory`] for
//!    `--environment paper --offline` and deterministic CI tests without external network access.

use std::{
    any::Any,
    cell::RefCell,
    collections::{HashMap, HashSet},
    fmt,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use nautilus_backtest::{
    config::SimulatedVenueConfig as NautilusSimulatedVenueConfig,
    exchange::SimulatedExchange,
    execution_client::BacktestExecutionClient,
};
use nautilus_common::{
    cache::{Cache, CacheView},
    clients::{DataClient, ExecutionClient},
    clock::{Clock, VirtualClock},
    factories::{ClientConfig, DataClientFactory, SimulatedExecutionClientFactory},
    live::runner::{get_data_event_sender, get_exec_event_sender},
    messages::{
        DataEvent, ExecutionEvent,
        data::{SubscribeQuotes, UnsubscribeQuotes},
        execution::{
            BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, ModifyOrder,
            QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
    msgbus::{self, MStr, Pattern, TypedHandler},
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_execution::models::fee::{FeeModelHandle, MakerTakerFeeModel};
use nautilus_model::{
    accounts::AccountAny,
    data::{Data, QuoteTick},
    enums::{AccountType, BookType, OmsType},
    events::AccountState,
    identifiers::{AccountId, ClientId, InstrumentId, Symbol, TraderId, Venue},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::task::JoinHandle;
use velo_venues::SimulatedVenueConfig as VeloSimulatedVenueConfig;

/// Configuration passed into [`VeloPaperExecClientFactory`].
#[derive(Clone, Debug)]
pub struct VeloPaperExecConfig {
    pub account_id: AccountId,
    pub sim_venue: VeloSimulatedVenueConfig,
}

impl ClientConfig for VeloPaperExecConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Nautilus [`SimulatedExecutionClientFactory`] creating a `LiveNode`-hosted simulated venue.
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

        let virtual_clock = Rc::new(RefCell::new(VirtualClock::new()));
        let clock: Rc<RefCell<dyn Clock>> = virtual_clock.clone();
        let fee_model = FeeModelHandle::new(MakerTakerFeeModel::new(
            cfg.sim_venue.maker_fee,
            cfg.sim_venue.taker_fee,
        ));
        let nautilus_cfg = NautilusSimulatedVenueConfig::builder()
            .venue(cfg.sim_venue.venue)
            .oms_type(cfg.sim_venue.oms_type)
            .account_type(cfg.sim_venue.account_type)
            .book_type(BookType::L1_MBP)
            .starting_balances(cfg.sim_venue.starting_balances.clone())
            .maybe_base_currency(cfg.sim_venue.base_currency)
            .default_leverage(cfg.sim_venue.default_leverage)
            .fee_model(fee_model)
            .build()?;

        let exchange = Rc::new(RefCell::new(SimulatedExchange::new(
            nautilus_cfg,
            cache.clone(),
            clock.clone(),
        )?));

        let inner = BacktestExecutionClient::new(
            trader_id,
            cfg.account_id,
            &exchange,
            cache.clone(),
            clock,
            Some(false),
            Some(false),
        );
        exchange
            .borrow_mut()
            .register_client(Rc::new(inner.clone()));

        Ok(Box::new(LiveSimulatedPaperClient {
            venue: cfg.sim_venue.venue,
            account_id: cfg.account_id,
            account_type: cfg.sim_venue.account_type,
            base_currency: cfg.sim_venue.base_currency,
            starting_balances: cfg.sim_venue.starting_balances.clone(),
            cache,
            virtual_clock,
            exchange,
            inner,
            registered_instruments: Rc::new(RefCell::new(HashSet::new())),
            connected: AtomicBool::new(false),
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

/// Execution client bridging `LiveNode` commands into Nautilus [`SimulatedExchange`].
struct LiveSimulatedPaperClient {
    venue: Venue,
    account_id: AccountId,
    account_type: AccountType,
    base_currency: Option<Currency>,
    starting_balances: Vec<Money>,
    cache: Rc<RefCell<Cache>>,
    virtual_clock: Rc<RefCell<VirtualClock>>,
    exchange: Rc<RefCell<SimulatedExchange>>,
    inner: BacktestExecutionClient,
    registered_instruments: Rc<RefCell<HashSet<InstrumentId>>>,
    connected: AtomicBool,
    quote_subscription_active: bool,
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
    fn advance_clock(clock: &Rc<RefCell<VirtualClock>>, target: UnixNanos) -> UnixNanos {
        let mut c = clock.borrow_mut();
        let next = target.max(c.timestamp_ns());
        let _ = c.advance_time(next, true);
        next
    }

    fn schedule_flush(&self, instrument_id: Option<InstrumentId>) {
        let cache = self.cache.clone();
        let virtual_clock = self.virtual_clock.clone();
        let exchange = self.exchange.clone();
        let inner = self.inner.clone();
        let registered = self.registered_instruments.clone();
        tokio::task::spawn_local(async move {
            let now = get_atomic_clock_realtime().get_time_ns();
            if let Some(inst_id) = instrument_id {
                let (inst, quote) = {
                    let c = cache.borrow();
                    (c.instrument(&inst_id).cloned(), c.quote(&inst_id).copied())
                };
                if let Some(inst) = inst {
                    let ts = Self::advance_clock(
                        &virtual_clock,
                        quote.map_or(now, |q| q.ts_init.max(now)),
                    );
                    let mut ex = exchange.borrow_mut();
                    if registered.borrow_mut().insert(inst.id()) {
                        let _ = ex.add_instrument(inst);
                    }
                    if let Some(q) = quote {
                        let _ = ex.process_quote_tick(&q);
                    }
                    let _ = ts;
                }
            }
            // Drain queued OrderSubmitted events BEFORE exchange.process() emits OrderAccepted/OrderFilled!
            inner.drain_queued_events();
            let ts = Self::advance_clock(&virtual_clock, get_atomic_clock_realtime().get_time_ns());
            exchange.borrow_mut().process(ts);
            inner.drain_queued_events();
        });
    }
}

#[async_trait(?Send)]
impl ExecutionClient for LiveSimulatedPaperClient {
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    fn client_id(&self) -> ClientId {
        self.inner.client_id()
    }

    fn account_id(&self) -> AccountId {
        self.account_id
    }

    fn venue(&self) -> Venue {
        self.venue
    }

    fn oms_type(&self) -> OmsType {
        self.inner.oms_type()
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.cache
            .borrow()
            .account(&self.account_id)
            .map(|a| (*a).clone())
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<nautilus_model::types::MarginBalance>,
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
        self.inner.start()
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected.store(false, Ordering::Release);
        self.inner.stop()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        let now = Self::advance_clock(&self.virtual_clock, get_atomic_clock_realtime().get_time_ns());
        // Sync all venue instruments currently in Cache into SimulatedExchange
        let insts: Vec<InstrumentAny> = {
            let cache = self.cache.borrow();
            cache
                .instruments(&self.venue, None)
                .into_iter()
                .cloned()
                .collect()
        };
        {
            let mut ex = self.exchange.borrow_mut();
            for inst in insts {
                if self.registered_instruments.borrow_mut().insert(inst.id()) {
                    let _ = ex.add_instrument(inst);
                }
            }
            ex.initialize_account();
        }

        // Subscribe to all live/fixture quotes for this venue so resting orders match on every tick
        if !self.quote_subscription_active {
            let cache = self.cache.clone();
            let virtual_clock = self.virtual_clock.clone();
            let exchange = self.exchange.clone();
            let inner = self.inner.clone();
            let registered = self.registered_instruments.clone();
            let pattern = MStr::<Pattern>::from(format!("data.quotes.{}.*", self.venue));
            let handler = TypedHandler::from(move |quote: &QuoteTick| {
                let q = *quote;
                let cache = cache.clone();
                let virtual_clock = virtual_clock.clone();
                let exchange = exchange.clone();
                let inner = inner.clone();
                let registered = registered.clone();
                tokio::task::spawn_local(async move {
                    let inst_opt = if !registered.borrow().contains(&q.instrument_id) {
                        cache.borrow().instrument(&q.instrument_id).cloned()
                    } else {
                        None
                    };
                    let ts = Self::advance_clock(
                        &virtual_clock,
                        q.ts_init.max(get_atomic_clock_realtime().get_time_ns()),
                    );
                    inner.drain_queued_events();
                    {
                        let mut ex = exchange.borrow_mut();
                        if let Some(inst) = inst_opt {
                            if registered.borrow_mut().insert(inst.id()) {
                                let _ = ex.add_instrument(inst);
                            }
                        }
                        let _ = ex.process_quote_tick(&q);
                        ex.process(ts);
                    }
                    inner.drain_queued_events();
                });
            });
            msgbus::subscribe_quotes(pattern, handler, None);
            self.quote_subscription_active = true;
        }

        // Publish initial AccountState to LiveNode ExecutionEngine / Portfolio
        let balances = self
            .starting_balances
            .iter()
            .map(|m| AccountBalance::new(*m, Money::new(0.0, m.currency), *m))
            .collect();
        self.generate_account_state(balances, vec![], true, now, None)?;
        self.connected.store(true, Ordering::Release);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected.store(false, Ordering::Release);
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let inst = cmd.instrument_id;
        self.inner.submit_order(cmd)?;
        self.schedule_flush(Some(inst));
        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let inst = cmd.instrument_id;
        self.inner.submit_order_list(cmd)?;
        self.schedule_flush(Some(inst));
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let inst = cmd.instrument_id;
        self.inner.modify_order(cmd)?;
        self.schedule_flush(Some(inst));
        Ok(())
    }

    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.inner.batch_modify_orders(cmd)?;
        self.schedule_flush(None);
        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let inst = cmd.instrument_id;
        self.inner.cancel_order(cmd)?;
        self.schedule_flush(Some(inst));
        Ok(())
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let inst = cmd.instrument_id;
        self.inner.cancel_all_orders(cmd)?;
        self.schedule_flush(Some(inst));
        Ok(())
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.inner.batch_cancel_orders(cmd)?;
        self.schedule_flush(None);
        Ok(())
    }

    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        self.inner.query_account(cmd)
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        self.inner.query_order(cmd)
    }
}

/// Configuration for [`FixtureDataClientFactory`] (`--environment paper --offline`).
#[derive(Clone, Debug)]
pub struct FixtureDataClientConfig {
    pub venue: Venue,
    pub tick_interval: Duration,
}

impl ClientConfig for FixtureDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Offline fixture [`DataClientFactory`] publishing deterministic BTC & ETH quotes into `LiveNode`.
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
            connected: AtomicBool::new(false),
            subscribed_quotes: Arc::new(std::sync::Mutex::new(HashSet::new())),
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
    connected: AtomicBool,
    subscribed_quotes: Arc<std::sync::Mutex<HashSet<InstrumentId>>>,
    tasks: HashMap<InstrumentId, JoinHandle<()>>,
}

impl FixtureDataClient {
    fn default_instruments(&self) -> Vec<InstrumentAny> {
        let btc = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from(
                    format!("BTC-USD-PERP.{}", self.venue).as_str(),
                ))
                .raw_symbol(Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(1)
                .size_precision(5)
                .price_increment(Price::from("0.1"))
                .size_increment(Quantity::from("0.00001"))
                .margin_init(Decimal::new(2, 2))
                .ts_event(0.into())
                .ts_init(0.into())
                .build()
                .expect("valid BTC fixture instrument"),
        );
        let eth = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from(
                    format!("ETH-USD-PERP.{}", self.venue).as_str(),
                ))
                .raw_symbol(Symbol::from("ETH"))
                .base_currency(Currency::ETH())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.01"))
                .size_increment(Quantity::from("0.0001"))
                .margin_init(Decimal::new(4, 2))
                .ts_event(0.into())
                .ts_init(0.into())
                .build()
                .expect("valid ETH fixture instrument"),
        );
        vec![btc, eth]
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
        let sender = get_data_event_sender();
        let now = get_atomic_clock_realtime().get_time_ns();
        for inst in self.default_instruments() {
            let id = inst.id();
            let _ = sender.send(DataEvent::Data(Data::Instrument(Box::new(inst))));
            // Publish an initial fresh quote so manual market orders work immediately in offline paper
            let (bid, ask, sz) = if id.symbol.as_str().starts_with("ETH") {
                (Price::from("3000.00"), Price::from("3001.00"), Quantity::from("5.0000"))
            } else {
                (Price::from("50000.0"), Price::from("50001.0"), Quantity::from("2.00000"))
            };
            let _ = sender.send(DataEvent::Data(Data::Quote(QuoteTick::new(
                id, bid, ask, sz, sz, now, now,
            ))));
        }
        self.connected.store(true, Ordering::Release);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        let sender = get_data_event_sender();
        for inst_id in cmd.instrument_ids {
            if !self.subscribed_quotes.lock().unwrap().insert(inst_id) {
                continue;
            }
            let interval = self.tick_interval;
            let tx = sender.clone();
            let handle = tokio::spawn(async move {
                let mut tick = 0u64;
                let is_eth = inst_id.symbol.as_str().starts_with("ETH");
                loop {
                    let now = get_atomic_clock_realtime().get_time_ns();
                    let offset = (tick % 5) as f64;
                    let quote = if is_eth {
                        QuoteTick::new(
                            inst_id,
                            Price::new(3000.0 + offset, 2),
                            Price::new(3001.0 + offset, 2),
                            Quantity::from("5.0000"),
                            Quantity::from("5.0000"),
                            now,
                            now,
                        )
                    } else {
                        QuoteTick::new(
                            inst_id,
                            Price::new(50000.0 + offset, 1),
                            Price::new(50001.0 + offset, 1),
                            Quantity::from("2.00000"),
                            Quantity::from("2.00000"),
                            now,
                            now,
                        )
                    };
                    if tx.send(DataEvent::Data(Data::Quote(quote))).is_err() {
                        break;
                    }
                    tick = tick.wrapping_add(1);
                    tokio::time::sleep(interval).await;
                }
            });
            self.tasks.insert(inst_id, handle);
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
