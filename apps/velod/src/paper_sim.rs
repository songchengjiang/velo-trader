//! Paper trading simulation clients for `--environment paper` hosted inside Nautilus `LiveNode`.

use std::{
    any::Any,
    cell::{Cell, RefCell},
    collections::{BTreeSet, HashMap, HashSet},
    fmt,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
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
            QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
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
    events::AccountState,
    identifiers::{AccountId, ClientId, InstrumentId, Symbol, TradeId, TraderId, Venue},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    orderbook::OrderBook,
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::{sync::mpsc, task::JoinHandle};
use velo_command::{manifest::BarSource, protocol::CommandError};
use velo_venues::SimulatedVenueConfig as VeloSimulatedVenueConfig;
use velo_venues_core::funding::{FundingClock, FundingWindow};

#[derive(Clone, Debug)]
pub struct VeloPaperExecConfig {
    pub account_id: AccountId,
    pub sim_venue: VeloSimulatedVenueConfig,
    pub funding: Option<(FundingWindow, Arc<AtomicBool>)>,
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
        let (mut sim, inbox) = PaperSimState::new(trader_id, cfg.account_id, cache, nautilus_cfg)?;
        sim.funding = funding;
        Ok(Box::new(LiveSimulatedPaperClient {
            venue: cfg.sim_venue.venue,
            account_id: cfg.account_id,
            account_type: cfg.sim_venue.account_type,
            base_currency: cfg.sim_venue.base_currency,
            starting_balances: cfg.sim_venue.starting_balances.clone(),
            sim,
            inbox: Some(inbox),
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

enum PaperEvent {
    Quote(QuoteTick),
    Depth(OrderBookDeltas, Option<QuoteTick>),
    Mark(MarkPriceUpdate),
    Trade(TradeTick),
    Flush(Option<InstrumentId>, Option<QuoteTick>),
    Funding(UnixNanos),
}

#[derive(Clone)]
struct PaperSimState {
    events: mpsc::Sender<PaperEvent>,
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
    ) -> anyhow::Result<(Self, mpsc::Receiver<PaperEvent>)> {
        let (events, inbox) = mpsc::channel(PAPER_QUEUE_CAPACITY);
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
        Ok((
            Self {
                events,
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
            },
            inbox,
        ))
    }

    fn overflow(&self) {
        let count = self.overflows.get().saturating_add(1);
        self.overflows.set(count);
        if count == 1 {
            let reason = format!(
                "Paper simulation queue overflow (capacity {PAPER_QUEUE_CAPACITY}), stopping matching"
            );
            eprintln!("velod: {reason}");
            *self.failure.borrow_mut() = Some(reason);
            if let Some((_, unsettled)) = &self.funding {
                unsettled.store(true, Ordering::Release);
            }
        }
    }

    fn enqueue(&self, event: PaperEvent) {
        if self.failure.borrow().is_none() && self.events.try_send(event).is_err() {
            self.overflow();
        }
    }

    // Check both bounds before passing a command to the native client.
    // No await separates admission and the corresponding flush on this LocalSet.
    fn check_command(&self, delay_ms: u64) -> anyhow::Result<()> {
        self.check()?;
        if self.events.capacity() == 0
            || self.events.is_closed()
            || (delay_ms != 0 && self.arrivals.borrow().len() >= PAPER_QUEUE_CAPACITY)
        {
            self.overflow();
        }
        self.check()
    }

    // A single sleeper tracks the earliest outstanding exchange arrival.
    // An incoming event may move this deadline earlier, even for another market.
    async fn consume(self, mut inbox: mpsc::Receiver<PaperEvent>) {
        while self.failure.borrow().is_none() {
            let next = self.arrivals.borrow().first().copied();
            let event = if let Some(due) = next {
                let delay = due
                    .as_u64()
                    .saturating_sub(get_atomic_clock_realtime().get_time_ns().as_u64());
                tokio::select! {
                    biased;
                    event = inbox.recv() => event,
                    _ = tokio::time::sleep(Duration::from_nanos(delay)) => {
                        let ts = self.advance_clock(due);
                        self.settle(ts);
                        continue;
                    }
                }
            } else {
                inbox.recv().await
            };
            let Some(event) = event else { break };
            if self.failure.borrow().is_some() {
                break;
            }
            if let Err(err) = self.process_event(event) {
                *self.failure.borrow_mut() = Some(err.to_string());
                break;
            }
        }
    }

    fn process_event(&self, event: PaperEvent) -> anyhow::Result<()> {
        let (id, time) = match &event {
            PaperEvent::Quote(q) => (Some(q.instrument_id), q.ts_init),
            PaperEvent::Depth(d, _) => (Some(d.instrument_id), d.ts_init),
            PaperEvent::Mark(m) => (Some(m.instrument_id), m.ts_init),
            PaperEvent::Trade(t) => (Some(t.instrument_id), t.ts_init),
            PaperEvent::Flush(id, quote) => {
                (*id, quote.map_or(UnixNanos::default(), |q| q.ts_init))
            }
            PaperEvent::Funding(due) => {
                let ts = self.advance_clock(*due);
                self.settle(ts);
                return Ok(());
            }
        };
        let inst = id
            .filter(|id| !self.registered.borrow().contains(id))
            .and_then(|id| self.cache.borrow().instrument(&id).cloned());
        let ts = self.advance_clock(time.max(get_atomic_clock_realtime().get_time_ns()));
        self.inner.drain_queued_events();
        {
            let mut ex = self.exchange.borrow_mut();
            if let Some(inst) = inst {
                self.register_inst(&mut ex, inst);
            }
            match event {
                PaperEvent::Quote(q) | PaperEvent::Flush(_, Some(q)) => {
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
                PaperEvent::Flush(_, None) => {}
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
                    *self.failure.borrow_mut() = Some(err.to_string());
                }
            }
        }
        next
    }

    fn check(&self) -> anyhow::Result<()> {
        if let Some(reason) = self.failure.borrow().as_ref() {
            anyhow::bail!("Paper simulation failed: {reason}");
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
                        *self.failure.borrow_mut() = Some(err.to_string());
                        return;
                    }
                    self.last_settlement.set(Some(ts));
                    self.inner.drain_queued_events();
                }
                return;
            }
        }
        *self.failure.borrow_mut() = Some("Paper command loop did not settle".into());
    }

    fn register_inst(&self, ex: &mut SimulatedExchange, inst: InstrumentAny) {
        if self.registered.borrow_mut().insert(inst.id())
            && let Err(err) = ex.add_instrument(inst)
        {
            *self.failure.borrow_mut() = Some(err.to_string());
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
    inbox: Option<mpsc::Receiver<PaperEvent>>,
    consumer: Option<JoinHandle<()>>,
    funding_timer: Option<JoinHandle<()>>,
}

impl Drop for LiveSimulatedPaperClient {
    fn drop(&mut self) {
        self.stop_funding_timer();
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

    fn schedule_submission_flush(&self, instrument_id: InstrumentId, ts: UnixNanos) {
        let _ = crate::live_host::with_manual_desk(|desk| {
            if desk.is_running() {
                desk.pin_paper_quotes(instrument_id);
            }
            Ok(())
        });
        self.schedule_flush(Some(instrument_id), ts, self.delays_ms[0]);
    }

    fn schedule_flush(&self, instrument_id: Option<InstrumentId>, sent: UnixNanos, delay_ms: u64) {
        self.sim.schedule_arrival(sent, delay_ms);
        // Capture this dispatch's quote, never a newer one from the queue tail.
        let quote = instrument_id.and_then(|id| self.sim.cache.borrow().quote(&id).copied());
        self.sim.enqueue(PaperEvent::Flush(instrument_id, quote));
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
        if let Some(inbox) = self.inbox.take() {
            self.consumer = Some(tokio::task::spawn_local(self.sim.clone().consume(inbox)));
        }
        if !self.quote_subscription_active {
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
        self.start_funding_timer(now);
        self.connected.store(true, Ordering::Release);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop_funding_timer();
        self.connected.store(false, Ordering::Release);
        Ok(())
    }
    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let id = cmd.instrument_id;
        self.sim.check_command(self.delays_ms[0])?;
        let sent = cmd.ts_init;
        self.sim.inner.submit_order(cmd)?;
        self.schedule_submission_flush(id, sent);
        Ok(())
    }
    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let id = cmd.instrument_id;
        self.sim.check_command(self.delays_ms[0])?;
        let sent = cmd.ts_init;
        self.sim.inner.submit_order_list(cmd)?;
        self.schedule_submission_flush(id, sent);
        Ok(())
    }
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.sim.check_command(self.delays_ms[1])?;
        let sent = cmd.ts_init;
        self.sim.inner.modify_order(cmd)?;
        self.schedule_flush(None, sent, self.delays_ms[1]);
        Ok(())
    }
    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.sim.check_command(self.delays_ms[1])?;
        let sent = cmd.ts_init;
        self.sim.inner.batch_modify_orders(cmd)?;
        self.schedule_flush(None, sent, self.delays_ms[1]);
        Ok(())
    }
    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let id = cmd.instrument_id;
        self.sim.check_command(self.delays_ms[2])?;
        let sent = cmd.ts_init;
        self.sim.inner.cancel_order(cmd)?;
        self.schedule_flush(Some(id), sent, self.delays_ms[2]);
        Ok(())
    }
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let id = cmd.instrument_id;
        self.sim.check_command(self.delays_ms[2])?;
        let sent = cmd.ts_init;
        self.sim.inner.cancel_all_orders(cmd)?;
        self.schedule_flush(Some(id), sent, self.delays_ms[2]);
        Ok(())
    }
    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.sim.check_command(self.delays_ms[2])?;
        let sent = cmd.ts_init;
        self.sim.inner.batch_cancel_orders(cmd)?;
        self.schedule_flush(None, sent, self.delays_ms[2]);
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
    use nautilus_common::messages::execution::TradingCommand;
    use velo_venues_core::{
        InsertDelay, SimExecutionParams, SimulatedVenueOptions, build_hyperliquid_simulated_venue,
        build_simulated_venue_config,
    };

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

    fn queued_sim(probe: Rc<Probe>) -> (PaperSimState, mpsc::Receiver<PaperEvent>) {
        let spec = build_hyperliquid_simulated_venue(&SimulatedVenueOptions::default()).unwrap();
        let (sim, inbox) = PaperSimState::new(
            TraderId::from("QUEUE-001"),
            AccountId::from("HYPERLIQUID-001"),
            Rc::default(),
            build_simulated_venue_config(
                &spec,
                InsertDelay::Exchange,
                vec![SimulationModuleHandle::from_rc(probe)],
            )
            .unwrap(),
        )
        .unwrap();
        for inst in FixtureDataClient::default_instruments(spec.venue) {
            sim.register_inst(&mut sim.exchange.borrow_mut(), inst);
        }
        (sim, inbox)
    }

    #[test]
    fn paper_queue_overflow_fails_closed_without_evicting_the_head() {
        let (sim, mut inbox) = queued_sim(Rc::default());
        for i in 1..=PAPER_QUEUE_CAPACITY {
            sim.enqueue(PaperEvent::Funding((i as u64).into()));
        }
        sim.check().unwrap();
        assert_eq!(sim.events.capacity(), 0);
        sim.enqueue(PaperEvent::Flush(None, None));
        assert_eq!(sim.overflows.get(), 1);
        assert!(
            sim.check_command(0)
                .unwrap_err()
                .to_string()
                .contains("queue overflow")
        );
        assert_eq!(inbox.len(), PAPER_QUEUE_CAPACITY);
        assert!(matches!(inbox.try_recv(), Ok(PaperEvent::Funding(ts)) if ts.as_u64() == 1));
    }

    #[tokio::test]
    async fn paper_consumer_preserves_fifo_across_event_types_and_arrivals() {
        let probe = Rc::new(Probe::default());
        let (sim, mut inbox) = queued_sim(probe.clone());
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
        sim.enqueue(PaperEvent::Flush(Some(a), Some(flush)));
        let mut clear = OrderBookDelta::clear(b, 1, t5, t5);
        clear.flags |= RecordFlag::F_LAST as u8;
        sim.enqueue(PaperEvent::Depth(
            OrderBookDeltas::new(b, vec![clear]),
            None,
        ));
        inbox.close();
        sim.clone().consume(inbox).await;
        sim.check().unwrap();
        assert_eq!(probe.0.take(), [t0, t1, t2, t3, t4, t5]);
        assert_eq!(sim.quote_books.borrow()[&a].bid_price, flush.bid_price);
        assert!(sim.live_mark_instruments.borrow().contains(&a));
        assert!(sim.arrivals.borrow().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn paper_consumer_wakes_without_a_followup_tick() {
        let probe = Rc::new(Probe::default());
        let (sim, inbox) = queued_sim(probe.clone());
        let due = sim
            .schedule_arrival(get_atomic_clock_realtime().get_time_ns(), 1000)
            .unwrap();
        sim.enqueue(PaperEvent::Flush(None, None));
        tokio::select! {
            _ = sim.clone().consume(inbox) => panic!("consumer exited before the deadline"),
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
            let (sim, _inbox) = PaperSimState::new(
                trader,
                AccountId::from("HYPERLIQUID-001"),
                Rc::new(RefCell::new(Cache::default())),
                build_simulated_venue_config(&spec, InsertDelay::Exchange, modules()).unwrap(),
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
