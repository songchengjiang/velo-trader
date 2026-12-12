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
    data::{BookOrder, Data, OrderBookDelta, OrderBookDeltas, QuoteTick},
    enums::{AccountType, BookAction, BookType, OmsType, OrderSide, RecordFlag},
    events::AccountState,
    identifiers::{AccountId, ClientId, InstrumentId, Symbol, TraderId, Venue},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::task::JoinHandle;
use ustr::Ustr;
use velo_venues::SimulatedVenueConfig as VeloSimulatedVenueConfig;

use crate::manual_desk::{MANUAL_DESK_STRATEGY_ID, VeloManualDesk};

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
            .book_type(BookType::L2_MBP)
            .liquidity_consumption(true)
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
            last_quotes: Rc::new(RefCell::new(HashMap::new())),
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
    last_quotes: Rc<RefCell<HashMap<InstrumentId, QuoteTick>>>,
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

    fn update_quote(
        exchange: &mut SimulatedExchange,
        last_quotes: &mut HashMap<InstrumentId, QuoteTick>,
        quote: QuoteTick,
    ) -> anyhow::Result<()> {
        let previous = last_quotes.get(&quote.instrument_id);
        if previous.is_some_and(|previous| {
            // A venue update may be delivered again with a different receive timestamp.
            let same_venue_quote = quote.ts_event == previous.ts_event
                && quote.bid_price == previous.bid_price
                && quote.ask_price == previous.ask_price
                && quote.bid_size == previous.bid_size
                && quote.ask_size == previous.ask_size;
            same_venue_quote
                || (quote.ts_event, quote.ts_init) < (previous.ts_event, previous.ts_init)
        }) {
            return Ok(());
        }

        // Model each quote as one level per side. Deleting the previous levels clears
        // Nautilus's consumption records even when a fresh quote has the same price and size.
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
        if let Some(previous) = previous {
            push_levels(BookAction::Delete, previous);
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

    fn schedule_submission_flush(&self, instrument_id: InstrumentId) {
        // Paper orders can outlive their originating strategy. Keep the routed
        // quote stream with the permanent desk for both manual and strategy orders.
        let desk_id = Ustr::from(MANUAL_DESK_STRATEGY_ID);
        if let Some(mut desk) = try_get_actor_unchecked::<VeloManualDesk>(&desk_id)
            && desk.is_running()
        {
            desk.pin_paper_quotes(instrument_id);
        }
        self.schedule_flush(Some(instrument_id));
    }

    fn schedule_flush(&self, instrument_id: Option<InstrumentId>) {
        let cache = self.cache.clone();
        let virtual_clock = self.virtual_clock.clone();
        let exchange = self.exchange.clone();
        let inner = self.inner.clone();
        let registered = self.registered_instruments.clone();
        let last_quotes = self.last_quotes.clone();
        tokio::task::spawn_local(async move {
            let now = get_atomic_clock_realtime().get_time_ns();
            if let Some(inst_id) = instrument_id {
                let (inst, quote) = {
                    let c = cache.borrow();
                    (c.instrument(&inst_id).cloned(), c.quote(&inst_id).copied())
                };
                if let Some(inst) = inst {
                    Self::advance_clock(&virtual_clock, quote.map_or(now, |q| q.ts_init.max(now)));
                    let mut ex = exchange.borrow_mut();
                    if registered.borrow_mut().insert(inst.id()) {
                        let _ = ex.add_instrument(inst);
                    }
                    if let Some(q) = quote {
                        let _ = Self::update_quote(&mut ex, &mut last_quotes.borrow_mut(), q);
                    }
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
        let now = Self::advance_clock(
            &self.virtual_clock,
            get_atomic_clock_realtime().get_time_ns(),
        );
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
            let last_quotes = self.last_quotes.clone();
            let pattern = MStr::<Pattern>::from(format!("data.quotes.{}.*", self.venue));
            let handler = TypedHandler::from(move |quote: &QuoteTick| {
                let q = *quote;
                let cache = cache.clone();
                let virtual_clock = virtual_clock.clone();
                let exchange = exchange.clone();
                let inner = inner.clone();
                let registered = registered.clone();
                let last_quotes = last_quotes.clone();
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
                        let _ = Self::update_quote(&mut ex, &mut last_quotes.borrow_mut(), q);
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
        self.schedule_submission_flush(inst);
        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let inst = cmd.instrument_id;
        self.inner.submit_order_list(cmd)?;
        self.schedule_submission_flush(inst);
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.inner.modify_order(cmd)?;
        // Apply the amendment against the current book without matching the old order again
        // on a cached quote. The quote subscription continues to deliver new ticks.
        self.schedule_flush(None);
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
    /// Optional error injected into `DataClient::connect()` for hermetic early-exit tests.
    #[doc(hidden)]
    pub fail_connect_error: Option<String>,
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
            fail_connect_error: cfg.fail_connect_error.clone(),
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
    fail_connect_error: Option<String>,
    connected: AtomicBool,
    subscribed_quotes: Arc<std::sync::Mutex<HashSet<InstrumentId>>>,
    tasks: HashMap<InstrumentId, JoinHandle<()>>,
}

impl FixtureDataClient {
    fn default_instruments(venue: Venue) -> Vec<InstrumentAny> {
        let btc = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from(format!("BTC-USD-PERP.{venue}").as_str()))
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
                .instrument_id(InstrumentId::from(format!("ETH-USD-PERP.{venue}").as_str()))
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
        if let Some(error) = &self.fail_connect_error {
            anyhow::bail!("{error}");
        }
        let sender = get_data_event_sender();
        let now = get_atomic_clock_realtime().get_time_ns();
        for inst in Self::default_instruments(self.venue) {
            let id = inst.id();
            let _ = sender.send(DataEvent::Data(Data::Instrument(Box::new(inst))));
            // Publish an initial fresh quote so manual market orders work immediately in offline paper
            let (bid, ask, sz) = if id.symbol.as_str().starts_with("ETH") {
                (
                    Price::from("3000.00"),
                    Price::from("3001.00"),
                    Quantity::from("5.0000"),
                )
            } else {
                (
                    Price::from("50000.0"),
                    Price::from("50001.0"),
                    Quantity::from("2.00000"),
                )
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
        // Snapshot-only fixtures keep the startup quote without streaming replacements.
        if self.tick_interval.is_zero() {
            return Ok(());
        }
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

/// Venue-agnostic candle timeframe parser (`1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M`).
pub fn parse_candle_bar_type(
    instrument_id: InstrumentId,
    interval: &str,
) -> Result<nautilus_model::data::BarType, velo_command::protocol::CommandError> {
    use nautilus_model::{
        data::{BarSpecification, BarType},
        enums::{AggregationSource, BarAggregation, PriceType},
    };
    let (step, aggregation) = match interval {
        "1m" => (1, BarAggregation::Minute),
        "3m" => (3, BarAggregation::Minute),
        "5m" => (5, BarAggregation::Minute),
        "15m" => (15, BarAggregation::Minute),
        "30m" => (30, BarAggregation::Minute),
        "1h" => (1, BarAggregation::Hour),
        "2h" => (2, BarAggregation::Hour),
        "4h" => (4, BarAggregation::Hour),
        "8h" => (8, BarAggregation::Hour),
        "12h" => (12, BarAggregation::Hour),
        "1d" => (1, BarAggregation::Day),
        "3d" => (3, BarAggregation::Day),
        "1w" => (1, BarAggregation::Week),
        "1M" => (1, BarAggregation::Month),
        other => {
            return Err(velo_command::protocol::CommandError::new(
                "invalid_candle_interval",
                format!("Unsupported candle interval {other:?}"),
            ));
        }
    };
    Ok(BarType::new(
        instrument_id,
        BarSpecification::new(step, aggregation, PriceType::Last),
        AggregationSource::External,
    ))
}

/// Generates the deterministic 3-tick native Nautilus fixture stream for offline `--environment paper --offline`
/// strategy smoke tests without requiring `OfflineKernel` or `LiveMarketRelay`.
#[must_use]
pub fn offline_paper_fixture_ticks(
    instrument_id: InstrumentId,
    bar_types: &[nautilus_model::data::BarType],
) -> Vec<crate::bridge::BridgeMarketEvent> {
    use nautilus_model::{
        data::{Bar, BookOrder, OrderBookDelta, OrderBookDeltas, TradeTick},
        enums::{AggressorSide, BarAggregation, BookAction, OrderSide, RecordFlag},
        identifiers::TradeId,
    };

    const FIRST_EVENT_NS: u64 = 1_700_000_000_000_000_000;
    const QUOTE_PRICES: [(&str, &str); 3] = [
        ("50000.0", "50000.1"),
        ("50001.0", "50001.1"),
        ("50002.0", "50002.1"),
    ];

    let mut trace = Vec::with_capacity(QUOTE_PRICES.len() * (3 + bar_types.len()));
    for (index, (bid, ask)) in QUOTE_PRICES.into_iter().enumerate() {
        let ts_event = FIRST_EVENT_NS + index as u64 * 1_000_000_000;
        let quote = QuoteTick::new(
            instrument_id,
            Price::from(bid),
            Price::from(ask),
            Quantity::from("0.001"),
            Quantity::from("0.002"),
            ts_event.into(),
            (ts_event + 1_000).into(),
        );
        let trade = TradeTick::new(
            instrument_id,
            quote.ask_price,
            quote.ask_size,
            AggressorSide::Buy,
            TradeId::from(format!("paper-{}", index + 1).as_str()),
            (ts_event + 1).into(),
            (ts_event + 1_001).into(),
        );
        let sequence = 9_007_199_254_740_993 + index as u64;
        let book_ts = (ts_event + 2).into();
        let book_init = (quote.ts_init.as_u64() + 2).into();
        let snapshot = RecordFlag::F_SNAPSHOT as u8;
        let book = OrderBookDeltas::new(
            instrument_id,
            vec![
                OrderBookDelta::clear(instrument_id, sequence, book_ts, book_init),
                OrderBookDelta::new(
                    instrument_id,
                    BookAction::Add,
                    BookOrder::new(
                        OrderSide::Buy,
                        quote.bid_price,
                        quote.bid_size,
                        9_007_199_254_741_010,
                    ),
                    snapshot,
                    sequence,
                    book_ts,
                    book_init,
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
                    snapshot | RecordFlag::F_LAST as u8,
                    sequence,
                    book_ts,
                    book_init,
                ),
            ],
        );

        trace.push(crate::bridge::BridgeMarketEvent::Quote(quote));
        trace.push(crate::bridge::BridgeMarketEvent::Trade(trade));
        trace.push(crate::bridge::BridgeMarketEvent::BookDeltas(Box::new(book)));

        for &bar_type in bar_types {
            let spec = bar_type.spec();
            let unit_ns: u64 = match spec.aggregation {
                BarAggregation::Second => 1_000_000_000,
                BarAggregation::Minute => 60_000_000_000,
                BarAggregation::Hour => 3_600_000_000_000,
                BarAggregation::Day => 86_400_000_000_000,
                BarAggregation::Week => 7 * 86_400_000_000_000,
                BarAggregation::Month => 30 * 86_400_000_000_000,
                _ => 60_000_000_000,
            };
            let interval = (spec.step.get() as u64) * unit_ns;
            let boundary = FIRST_EVENT_NS - FIRST_EVENT_NS % interval;
            let open_time = boundary - (QUOTE_PRICES.len() - index) as u64 * interval;
            let bar = Bar::new(
                bar_type,
                quote.bid_price,
                quote.ask_price,
                quote.bid_price,
                quote.ask_price,
                Quantity::from("0.003"),
                open_time.into(),
                (quote.ts_init.as_u64() + 3).into(),
            );
            trace.push(crate::bridge::BridgeMarketEvent::Bar(bar));
        }
    }
    trace
}
