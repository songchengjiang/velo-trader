//! Paper trading simulation clients for `--environment paper` hosted inside Nautilus `LiveNode`.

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

use crate::manual_desk::{MANUAL_DESK_STRATEGY_ID, VeloManualDesk};
use async_trait::async_trait;
use nautilus_backtest::{
    config::SimulatedVenueConfig as NautilusSimulatedVenueConfig, exchange::SimulatedExchange,
    execution_client::BacktestExecutionClient,
};
use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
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
            QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
    msgbus::{self, MStr, Pattern, TypedHandler},
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_execution::models::fee::{FeeModelHandle, MakerTakerFeeModel};
use nautilus_model::{
    accounts::AccountAny,
    data::{
        Bar, BarSpecification, BarType, BookOrder, Data, FundingRateUpdate, MarkPriceUpdate,
        OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{
        AccountType, AggregationSource, AggressorSide, BarAggregation, BookAction, BookType,
        OmsType, OrderSide, PriceType, RecordFlag,
    },
    events::AccountState,
    identifiers::{AccountId, ClientId, InstrumentId, Symbol, TradeId, TraderId, Venue},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::task::JoinHandle;
use ustr::Ustr;
use velo_venues::SimulatedVenueConfig as VeloSimulatedVenueConfig;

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
        let nautilus_cfg = NautilusSimulatedVenueConfig::builder()
            .venue(cfg.sim_venue.venue)
            .oms_type(cfg.sim_venue.oms_type)
            .account_type(cfg.sim_venue.account_type)
            .book_type(BookType::L2_MBP)
            .liquidity_consumption(true)
            .starting_balances(cfg.sim_venue.starting_balances.clone())
            .maybe_base_currency(cfg.sim_venue.base_currency)
            .default_leverage(cfg.sim_venue.default_leverage)
            .fee_model(FeeModelHandle::new(MakerTakerFeeModel::new(
                cfg.sim_venue.maker_fee,
                cfg.sim_venue.taker_fee,
            )))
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
            sim: PaperSimState {
                cache,
                virtual_clock,
                exchange,
                inner,
                registered: Rc::new(RefCell::new(HashSet::new())),
                last_quotes: Rc::new(RefCell::new(HashMap::new())),
                live_mark_instruments: Rc::new(RefCell::new(HashSet::new())),
                live_book_instruments: Rc::new(RefCell::new(HashSet::new())),
            },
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

#[derive(Clone)]
struct PaperSimState {
    cache: Rc<RefCell<Cache>>,
    virtual_clock: Rc<RefCell<VirtualClock>>,
    exchange: Rc<RefCell<SimulatedExchange>>,
    inner: BacktestExecutionClient,
    registered: Rc<RefCell<HashSet<InstrumentId>>>,
    last_quotes: Rc<RefCell<HashMap<InstrumentId, QuoteTick>>>,
    live_mark_instruments: Rc<RefCell<HashSet<InstrumentId>>>,
    live_book_instruments: Rc<RefCell<HashSet<InstrumentId>>>,
}

impl PaperSimState {
    fn advance_clock(&self, target: UnixNanos) -> UnixNanos {
        let mut c = self.virtual_clock.borrow_mut();
        let next = target.max(c.timestamp_ns());
        let _ = c.advance_time(next, true);
        next
    }

    fn register_inst(&self, ex: &mut SimulatedExchange, inst: InstrumentAny) {
        if self.registered.borrow_mut().insert(inst.id()) {
            let _ = ex.add_instrument(inst);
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
    fn update_quote(
        exchange: &mut SimulatedExchange,
        last_quotes: &mut HashMap<InstrumentId, QuoteTick>,
        quote: QuoteTick,
    ) -> anyhow::Result<()> {
        let previous = last_quotes.get(&quote.instrument_id);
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
            last.flags = RecordFlag::F_LAST as u8;
            exchange
                .process_order_book_deltas(&OrderBookDeltas::new(quote.instrument_id, deltas))?;
        }
        last_quotes.insert(quote.instrument_id, quote);
        Ok(())
    }

    fn push_mid_mark_price(exchange: &mut SimulatedExchange, quote: QuoteTick) {
        let mid = (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO;
        if let Ok(value) = Price::from_decimal_dp(mid, quote.bid_price.precision) {
            let _ = exchange.process_mark_price(&MarkPriceUpdate::new(
                quote.instrument_id,
                value,
                quote.ts_event,
                quote.ts_init,
            ));
        }
    }

    fn schedule_submission_flush(&self, instrument_id: InstrumentId) {
        if let Some(mut desk) =
            try_get_actor_unchecked::<VeloManualDesk>(&Ustr::from(MANUAL_DESK_STRATEGY_ID))
            && desk.is_running()
        {
            desk.pin_paper_quotes(instrument_id);
        }
        self.schedule_flush(Some(instrument_id));
    }

    fn schedule_flush(&self, instrument_id: Option<InstrumentId>) {
        let sim = self.sim.clone();
        tokio::task::spawn_local(async move {
            let now = get_atomic_clock_realtime().get_time_ns();
            if let Some(inst_id) = instrument_id {
                let (inst, quote) = {
                    let c = sim.cache.borrow();
                    (c.instrument(&inst_id).cloned(), c.quote(&inst_id).copied())
                };
                if let Some(inst) = inst {
                    sim.advance_clock(quote.map_or(now, |q| q.ts_init.max(now)));
                    let mut ex = sim.exchange.borrow_mut();
                    sim.register_inst(&mut ex, inst);
                    if let Some(q) = quote {
                        let _ = Self::update_quote(&mut ex, &mut sim.last_quotes.borrow_mut(), q);
                        if !sim
                            .live_mark_instruments
                            .borrow()
                            .contains(&q.instrument_id)
                        {
                            Self::push_mid_mark_price(&mut ex, q);
                        }
                    }
                }
            }
            sim.inner.drain_queued_events();
            let ts = sim.advance_clock(get_atomic_clock_realtime().get_time_ns());
            sim.exchange.borrow_mut().process(ts);
            sim.inner.drain_queued_events();
        });
    }
}

#[async_trait(?Send)]
impl ExecutionClient for LiveSimulatedPaperClient {
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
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
        if !self.quote_subscription_active {
            let sim = self.sim.clone();
            let pattern = MStr::<Pattern>::from(format!("data.quotes.{}.*", self.venue));
            let handler = TypedHandler::from(move |quote: &QuoteTick| {
                let (q, sim) = (*quote, sim.clone());
                tokio::task::spawn_local(async move {
                    let inst_opt = (!sim.registered.borrow().contains(&q.instrument_id))
                        .then(|| sim.cache.borrow().instrument(&q.instrument_id).cloned())
                        .flatten();
                    let ts =
                        sim.advance_clock(q.ts_init.max(get_atomic_clock_realtime().get_time_ns()));
                    sim.inner.drain_queued_events();
                    {
                        let mut ex = sim.exchange.borrow_mut();
                        if let Some(inst) = inst_opt {
                            sim.register_inst(&mut ex, inst);
                        }
                        if !sim
                            .live_book_instruments
                            .borrow()
                            .contains(&q.instrument_id)
                        {
                            let _ =
                                Self::update_quote(&mut ex, &mut sim.last_quotes.borrow_mut(), q);
                        }
                        if !sim
                            .live_mark_instruments
                            .borrow()
                            .contains(&q.instrument_id)
                        {
                            Self::push_mid_mark_price(&mut ex, q);
                        }
                        ex.process(ts);
                    }
                    sim.inner.drain_queued_events();
                });
            });
            msgbus::subscribe_quotes(pattern, handler, None);

            let sim_deltas = self.sim.clone();
            let deltas_pattern =
                MStr::<Pattern>::from(format!("data.book.deltas.{}.*", self.venue));
            let deltas_handler = TypedHandler::from(move |deltas: &OrderBookDeltas| {
                let (d, sim) = (deltas.clone(), sim_deltas.clone());
                tokio::task::spawn_local(async move {
                    sim.live_book_instruments
                        .borrow_mut()
                        .insert(d.instrument_id);
                    let inst_opt = (!sim.registered.borrow().contains(&d.instrument_id))
                        .then(|| sim.cache.borrow().instrument(&d.instrument_id).cloned())
                        .flatten();
                    let ts =
                        sim.advance_clock(d.ts_init.max(get_atomic_clock_realtime().get_time_ns()));
                    sim.inner.drain_queued_events();
                    {
                        let mut ex = sim.exchange.borrow_mut();
                        if let Some(inst) = inst_opt {
                            sim.register_inst(&mut ex, inst);
                        }
                        let _ = ex.process_order_book_deltas(&d);
                        ex.process(ts);
                    }
                    sim.inner.drain_queued_events();
                });
            });
            msgbus::subscribe_book_deltas(deltas_pattern, deltas_handler, None);

            let sim_mp = self.sim.clone();
            let mp_pattern = MStr::<Pattern>::from(format!("data.mark_prices.{}.*", self.venue));
            let mp_handler = TypedHandler::from(move |mp: &MarkPriceUpdate| {
                let (update, sim) = (*mp, sim_mp.clone());
                tokio::task::spawn_local(async move {
                    sim.live_mark_instruments
                        .borrow_mut()
                        .insert(update.instrument_id);
                    let inst_opt = (!sim.registered.borrow().contains(&update.instrument_id))
                        .then(|| {
                            sim.cache
                                .borrow()
                                .instrument(&update.instrument_id)
                                .cloned()
                        })
                        .flatten();
                    let ts = sim.advance_clock(
                        update
                            .ts_init
                            .max(get_atomic_clock_realtime().get_time_ns()),
                    );
                    sim.inner.drain_queued_events();
                    {
                        let mut ex = sim.exchange.borrow_mut();
                        if let Some(inst) = inst_opt {
                            sim.register_inst(&mut ex, inst);
                        }
                        let _ = ex.process_mark_price(&update);
                        ex.process(ts);
                    }
                    sim.inner.drain_queued_events();
                });
            });
            msgbus::subscribe_mark_prices(mp_pattern, mp_handler, None);
            self.quote_subscription_active = true;
        }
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
        let id = cmd.instrument_id;
        self.sim.inner.submit_order(cmd)?;
        self.schedule_submission_flush(id);
        Ok(())
    }
    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let id = cmd.instrument_id;
        self.sim.inner.submit_order_list(cmd)?;
        self.schedule_submission_flush(id);
        Ok(())
    }
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.sim.inner.modify_order(cmd)?;
        self.schedule_flush(None);
        Ok(())
    }
    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.sim.inner.batch_modify_orders(cmd)?;
        self.schedule_flush(None);
        Ok(())
    }
    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let id = cmd.instrument_id;
        self.sim.inner.cancel_order(cmd)?;
        self.schedule_flush(Some(id));
        Ok(())
    }
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let id = cmd.instrument_id;
        self.sim.inner.cancel_all_orders(cmd)?;
        self.schedule_flush(Some(id));
        Ok(())
    }
    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.sim.inner.batch_cancel_orders(cmd)?;
        self.schedule_flush(None);
        Ok(())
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

/// Venue-agnostic candle timeframe parser (`1m`..`1M`).
pub fn parse_candle_bar_type(
    instrument_id: InstrumentId,
    interval: &str,
) -> Result<BarType, velo_command::protocol::CommandError> {
    use BarAggregation::{Day, Hour, Minute, Month, Week};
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
            return Err(velo_command::protocol::CommandError::new(
                "invalid_candle_interval",
                format!("Unsupported candle interval {other:?}"),
            ));
        }
    };
    Ok(BarType::new(
        instrument_id,
        BarSpecification::new(step, agg, PriceType::Last),
        AggregationSource::External,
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

    #[test]
    fn only_a_fresh_quote_for_the_instrument_replaces_its_liquidity() {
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
