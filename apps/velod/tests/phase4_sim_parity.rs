//! Phase 1 (`P1-SimReplay`) Backtest-vs-Paper simulation & funding equivalence differential tests.
//!
//! Verifies:
//! 1. Mandatory cross-instrument scheduling equivalence (`A(t0->t5)/B(t6)`): Instrument A submits an
//!    order at `t0` maturing/expiring at `t5`, while ONLY Instrument B receives a market update at
//!    `t6` (zero market updates on A after `t0`). Both `BacktestEngine` and `PaperSimDriver` produce
//!    identical order events, fill timestamps (`ts_event == t5`), prices, fees, and balances.
//! 2. Full `SimExecutionParams` / `build_simulated_venue_config` parity across Backtest and Paper:
//!    `use_message_queue = true`, negative maker rebate, taker fee, RNG seed, `FillModel`,
//!    `TradeTick` execution, `liquidity_consumption`, `queue_position`, and single-owner funding
//!    settlement across no-market-data hour crossings.
//! 3. Paper timer-expiry wakeup during no-market-data intervals & explicit `FailClosed` vs
//!    `MarkUnsettled` missing-funding policies.

use std::{
    cell::RefCell,
    rc::Rc,
    sync::{Arc, Mutex},
};

use nautilus_backtest::{
    config::BacktestEngineConfig, engine::BacktestEngine, modules::SimulationModuleHandle,
};
use nautilus_common::{
    actor::{DataActor, DataActorNative},
    cache::Cache,
    messages::execution::SubmitOrder,
    msgbus::{self, MessageBus, switchboard::MessagingSwitchboard},
    timer::TimeEventCallback,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_execution::engine::{ExecutionEngine, config::ExecutionEngineConfig};
use nautilus_model::{
    accounts::Account,
    data::{BookOrder, Data, FundingRateUpdate, OrderBookDelta, OrderBookDeltas, TradeTick},
    enums::{AggressorSide, BookAction, BookType, OrderSide, OrderStatus, RecordFlag, TimeInForce},
    events::{AccountState, OrderEventAny, OrderFilled},
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, Symbol, TradeId, TraderId, Venue,
    },
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    orders::{LimitOrder, MarketOrder, Order, OrderAny},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_portfolio::portfolio::Portfolio;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use rust_decimal::Decimal;
use velo_engine_core::backtest_host::funding::{
    FundingPlan, FundingSettlementModule, HOUR_MS, MissingFundingPolicy, Settlement,
};
use velo_venues::{HyperliquidAdapter, SimExecutionParams, SimulatedVenueOptions};
use velo_venues_core::{
    InsertLatencyMode, NoopModuleFactory, StaticModuleFactory, build_simulated_venue_config,
};
use velod::paper_sim::{PaperSimDriver, VeloPaperExecConfig};

fn perp(sym: &str, base: Currency, px_prec: u8, sz_prec: u8) -> InstrumentAny {
    InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from(
                format!("{sym}-USD-PERP.HYPERLIQUID").as_str(),
            ))
            .raw_symbol(Symbol::from(sym))
            .base_currency(base)
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(px_prec)
            .size_precision(sz_prec)
            .price_increment(Price::new(10f64.powi(-(px_prec as i32)), px_prec))
            .size_increment(Quantity::new(10f64.powi(-(sz_prec as i32)), sz_prec))
            .margin_init(Decimal::new(5, 2))
            .ts_event(UnixNanos::from(1u64))
            .ts_init(UnixNanos::from(1u64))
            .build()
            .expect("valid perp instrument"),
    )
}

fn l2_snapshot(
    id: InstrumentId,
    bid: &str,
    ask: &str,
    size: &str,
    seq: u64,
    ts: UnixNanos,
) -> OrderBookDeltas {
    let bid_px = Price::from(bid);
    let ask_px = Price::from(ask);
    let qty = Quantity::from(size);
    OrderBookDeltas::new(
        id,
        vec![
            OrderBookDelta::clear(id, seq, ts, ts),
            OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(OrderSide::Buy, bid_px, qty, 1),
                RecordFlag::F_SNAPSHOT as u8,
                seq,
                ts,
                ts,
            ),
            OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, ask_px, qty, 2),
                (RecordFlag::F_SNAPSHOT as u8) | (RecordFlag::F_LAST as u8),
                seq,
                ts,
                ts,
            ),
        ],
    )
}

/// Minimal isolated single-thread Paper harness wiring `PaperSimDriver` to Nautilus `Cache`,
/// `Portfolio`, and `ExecutionEngine` on a fresh `MessageBus` (no global state leaks).
struct PaperKernelHarness {
    driver: PaperSimDriver,
    cache: Rc<RefCell<Cache>>,
    _portfolio: Rc<RefCell<Portfolio>>,
    _exec_engine: Rc<RefCell<ExecutionEngine>>,
    bus: Rc<RefCell<MessageBus>>,
}

impl PaperKernelHarness {
    fn new(
        trader_id: TraderId,
        cfg: &VeloPaperExecConfig,
        start_ts: UnixNanos,
        instruments: &[InstrumentAny],
    ) -> anyhow::Result<Self> {
        let bus = Rc::new(RefCell::new(MessageBus::new(
            trader_id,
            UUID4::new(),
            None,
            None,
        )));
        msgbus::set_message_bus(bus.clone());

        let cache = Rc::new(RefCell::new(Cache::default()));
        for inst in instruments {
            cache.borrow_mut().add_instrument(inst.clone())?;
        }
        let clock: Rc<RefCell<dyn nautilus_common::clock::Clock>> =
            Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new()));
        clock
            .borrow_mut()
            .as_any_mut()
            .downcast_mut::<nautilus_common::clock::VirtualClock>()
            .unwrap()
            .advance_time(start_ts, true);
        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock.clone(),
            cache.clone(),
            None,
        )));
        let exec_engine = Rc::new(RefCell::new(ExecutionEngine::new(
            clock,
            cache.clone(),
            Some(ExecutionEngineConfig::default()),
        )));

        // Wire `Portfolio.update_account` and `ExecEngine.process` endpoints just like LiveNode/BacktestEngine.
        {
            let p = portfolio.clone();
            msgbus::register_account_state_endpoint(
                MessagingSwitchboard::portfolio_update_account(),
                msgbus::TypedHandler::from(move |state: &AccountState| {
                    p.borrow_mut().update_account(state);
                }),
            );
        }
        {
            let e = exec_engine.clone();
            msgbus::register_order_event_endpoint(
                MessagingSwitchboard::exec_engine_process(),
                msgbus::TypedIntoHandler::from(move |event: OrderEventAny| {
                    e.borrow_mut().process(&event);
                }),
            );
        }

        let driver = PaperSimDriver::new(trader_id, cfg, cache.clone())?;
        driver.initialize(start_ts, instruments)?;
        Ok(Self {
            driver,
            cache,
            _portfolio: portfolio,
            _exec_engine: exec_engine,
            bus,
        })
    }

    fn submit_order(&self, order: OrderAny, ts: UnixNanos) -> anyhow::Result<()> {
        let cid = order.client_order_id();
        let trader_id = order.trader_id();
        let strategy_id = order.strategy_id();
        let instrument_id = order.instrument_id();
        let client_id = nautilus_model::identifiers::ClientId::from(instrument_id.venue.as_str());
        self.cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client_id), false)?;
        let cmd = SubmitOrder::new(
            trader_id,
            Some(client_id),
            strategy_id,
            instrument_id,
            cid,
            order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            ts,
            None,
        );
        self.driver.submit_order(cmd)
    }
}

impl Drop for PaperKernelHarness {
    fn drop(&mut self) {
        self.bus.borrow_mut().dispose();
    }
}

/// Strategy used on the BacktestEngine side of the differential test: submits orders on A at `t0`
/// and schedules non-snapshot wakeup alerts at exact maturity/expiry timestamps (`t5`).
struct DiffTestStrategy {
    core: StrategyCore,
    instrument_a: InstrumentId,
    instrument_b: InstrumentId,
    t0: UnixNanos,
    t5: UnixNanos,
    submitted: bool,
    orders_to_submit: Vec<OrderAny>,
    wakeup_times: Vec<UnixNanos>,
    fills: Arc<Mutex<Vec<OrderFilled>>>,
}

impl std::fmt::Debug for DiffTestStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiffTestStrategy")
            .field("instrument_a", &self.instrument_a)
            .finish()
    }
}

impl DataActor for DiffTestStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_book_deltas(self.instrument_a, BookType::L2_MBP, None, None, false, None);
        self.subscribe_quotes(self.instrument_a, None, None);
        self.subscribe_book_deltas(self.instrument_b, BookType::L2_MBP, None, None, false, None);
        self.subscribe_quotes(self.instrument_b, None, None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &nautilus_model::data::QuoteTick) -> anyhow::Result<()> {
        if !self.submitted && quote.instrument_id == self.instrument_a && quote.ts_init == self.t0 {
            self.submitted = true;
            let orders = std::mem::take(&mut self.orders_to_submit);
            for order in orders {
                Strategy::submit_order(self, order, None, None, None)?;
            }
            for (idx, wake_ts) in self.wakeup_times.iter().copied().enumerate() {
                self.core.clock_rc().borrow_mut().set_time_alert_ns(
                    &format!("velo-diff-wakeup-{idx}"),
                    wake_ts,
                    Some(TimeEventCallback::from(|_| {})),
                    Some(true),
                )?;
            }
            let _ = self.t5;
        }
        Ok(())
    }
}

nautilus_strategy!(DiffTestStrategy, {
    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.fills.lock().unwrap().push(event.clone());
    }
});

#[derive(Debug, PartialEq)]
struct DiffOutcome {
    order_statuses: Vec<(ClientOrderId, OrderStatus)>,
    fills: Vec<(ClientOrderId, u64, Price, Quantity, Option<Money>)>,
    final_balance: Decimal,
}

fn collect_outcome(cache: &Cache, venue: Venue, order_ids: &[ClientOrderId]) -> DiffOutcome {
    let mut order_statuses = Vec::new();
    let mut fills = Vec::new();
    for &cid in order_ids {
        let order = cache
            .order(&cid)
            .unwrap_or_else(|| panic!("missing order {cid} in cache"));
        order_statuses.push((cid, order.status()));
        for ev in order.events() {
            if let OrderEventAny::Filled(f) = ev {
                fills.push((
                    f.client_order_id,
                    f.ts_event.as_u64(),
                    f.last_px,
                    f.last_qty,
                    f.commission,
                ));
            }
        }
    }
    fills.sort_by_key(|f| (f.1, f.0));
    let final_balance = cache
        .account_for_venue(&venue)
        .expect("venue account")
        .balance_total(Some(Currency::USDC()))
        .expect("USDC balance")
        .as_decimal()
        .normalize();
    DiffOutcome {
        order_statuses,
        fills,
        final_balance,
    }
}

/// Mandatory §3.4 #1 cross-instrument scheduling equivalence differential test:
/// Instrument A submits an order at `t0` maturing at `t5` (and a resting GTD order expiring at
/// `t5`), while ONLY Instrument B receives a market update at `t6` (zero market updates on A
/// after `t0`). Proves 100% Backtest == Paper equivalence.
#[test]
fn backtest_vs_paper_cross_instrument_a_t0_to_t5_b_t6_equivalence() {
    let inst_a = perp("BTC", Currency::BTC(), 1, 5);
    let inst_b = perp("ETH", Currency::ETH(), 2, 4);
    let (id_a, id_b) = (inst_a.id(), inst_b.id());
    let venue = Venue::new("HYPERLIQUID");
    let trader_id = TraderId::from("TRADER-DIFF");
    let strategy_id = StrategyId::from("DIFF-STRAT-1");
    let account_id = AccountId::from("HYPERLIQUID-001");

    let t0 = UnixNanos::from(1_000_000_000u64); // 1000 ms
    let t5 = UnixNanos::from(1_005_000_000u64); // 1005 ms (t0 + 5 ms latency)
    let t6 = UnixNanos::from(1_006_000_000u64); // 1006 ms (only B ticks!)

    let sim_cfg = HyperliquidAdapter::build_simulated_venue(&SimulatedVenueOptions {
        starting_balances: vec![Money::new(100_000.0, Currency::USDC())],
        default_leverage: Decimal::ONE,
        book_type: BookType::L2_MBP,
        execution: SimExecutionParams {
            maker_fee: Decimal::new(-2, 5), // -0.2 bps negative maker rebate
            taker_fee: Decimal::new(5, 4),  // 5.0 bps taker fee
            prob_fill_on_limit: 1.0,
            prob_slippage: 0.0,
            random_seed: Some(42),
            latency_insert_ms: 5,
            latency_update_ms: 5,
            latency_cancel_ms: 5,
            use_message_queue: true,
            bar_execution: false,
            trade_execution: true,
            liquidity_consumption: true,
            queue_position: true,
            ..SimExecutionParams::default()
        },
    })
    .unwrap();

    let cid_market = ClientOrderId::from("A-MKT-T0-TO-T5");
    let cid_gtd = ClientOrderId::from("A-GTD-EXP-T5");
    let make_orders = || {
        let mkt = OrderAny::Market(MarketOrder::new(
            trader_id,
            strategy_id,
            id_a,
            cid_market,
            OrderSide::Buy,
            Quantity::from("0.10000"),
            TimeInForce::Ioc,
            UUID4::new(),
            t0,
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
        let gtd = OrderAny::Limit(LimitOrder::new(
            trader_id,
            strategy_id,
            id_a,
            cid_gtd,
            OrderSide::Buy,
            Quantity::from("0.10000"),
            Price::from("49000.0"),
            TimeInForce::Gtd,
            Some(t5), // expires at t5 with zero market updates on A!
            true,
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
            None,
            None,
            None,
            UUID4::new(),
            t0,
        ));
        vec![mkt, gtd]
    };

    let book_a_t0 = l2_snapshot(id_a, "50000.0", "50001.0", "2.00000", 1, t0);
    let quote_a_t0 = nautilus_model::data::QuoteTick::new(
        id_a,
        Price::from("50000.0"),
        Price::from("50001.0"),
        Quantity::from("2.00000"),
        Quantity::from("2.00000"),
        t0,
        t0,
    );
    let book_b_t0 = l2_snapshot(id_b, "3000.00", "3001.00", "5.0000", 1, t0);
    let quote_b_t0 = nautilus_model::data::QuoteTick::new(
        id_b,
        Price::from("3000.00"),
        Price::from("3001.00"),
        Quantity::from("5.0000"),
        Quantity::from("5.0000"),
        t0,
        t0,
    );
    let book_b_t6 = l2_snapshot(id_b, "3002.00", "3003.00", "5.0000", 2, t6);
    let quote_b_t6 = nautilus_model::data::QuoteTick::new(
        id_b,
        Price::from("3002.00"),
        Price::from("3003.00"),
        Quantity::from("5.0000"),
        Quantity::from("5.0000"),
        t6,
        t6,
    );

    // 1. Run BacktestEngine on isolated OS thread (clean thread-local MessageBus).
    let bt_cfg = sim_cfg.clone();
    let bt_inst_a = inst_a.clone();
    let bt_inst_b = inst_b.clone();
    let bt_orders = make_orders();
    let bt_book_a_t0 = book_a_t0.clone();
    let bt_book_b_t0 = book_b_t0.clone();
    let bt_book_b_t6 = book_b_t6.clone();
    let bt_outcome = std::thread::spawn(move || {
        let mut engine = BacktestEngine::new(
            BacktestEngineConfig::builder()
                .trader_id(trader_id)
                .load_state(false)
                .save_state(false)
                .bypass_logging(true)
                .build(),
        )
        .unwrap();
        let nautilus_cfg = build_simulated_venue_config(
            &bt_cfg,
            InsertLatencyMode::ExchangeDirect,
            &NoopModuleFactory,
        )
        .unwrap();
        engine.add_venue(nautilus_cfg).unwrap();
        engine.add_instrument(&bt_inst_a).unwrap();
        engine.add_instrument(&bt_inst_b).unwrap();
        let fills = Arc::new(Mutex::new(Vec::new()));
        engine
            .add_strategy(DiffTestStrategy {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(strategy_id),
                    order_id_tag: None,
                    ..StrategyConfig::default()
                }),
                instrument_a: id_a,
                instrument_b: id_b,
                t0,
                t5,
                submitted: false,
                orders_to_submit: bt_orders,
                wakeup_times: vec![t5],
                fills,
            })
            .unwrap();
        engine
            .add_data(
                vec![
                    Data::BookDeltas(Box::new(bt_book_a_t0)),
                    Data::Quote(quote_a_t0),
                    Data::BookDeltas(Box::new(bt_book_b_t0)),
                    Data::Quote(quote_b_t0),
                    Data::BookDeltas(Box::new(bt_book_b_t6)),
                    Data::Quote(quote_b_t6),
                ],
                None,
                false,
                true,
            )
            .unwrap();
        engine.run(None, None, None, false).unwrap();
        let outcome = collect_outcome(
            &engine.kernel().cache.borrow(),
            venue,
            &[cid_market, cid_gtd],
        );
        engine.dispose();
        outcome
    })
    .join()
    .unwrap();

    // 2. Run PaperSimDriver on isolated OS thread (exact production Paper driver).
    let paper_cfg = VeloPaperExecConfig::new(account_id, sim_cfg);
    let paper_orders = make_orders();
    let paper_outcome = std::thread::spawn(move || {
        let harness =
            PaperKernelHarness::new(trader_id, &paper_cfg, t0, &[inst_a, inst_b]).unwrap();
        harness
            .driver
            .process_book_deltas_at(&book_a_t0, t0)
            .unwrap();
        harness.driver.process_quote_at(quote_a_t0, t0).unwrap();
        harness
            .driver
            .process_book_deltas_at(&book_b_t0, t0)
            .unwrap();
        harness.driver.process_quote_at(quote_b_t0, t0).unwrap();
        for order in paper_orders {
            harness.submit_order(order, t0).unwrap();
        }
        // Only Instrument B receives a market update at t6 (zero updates on A after t0!).
        harness
            .driver
            .process_book_deltas_at(&book_b_t6, t6)
            .unwrap();
        harness.driver.process_quote_at(quote_b_t6, t6).unwrap();
        collect_outcome(&harness.cache.borrow(), venue, &[cid_market, cid_gtd])
    })
    .join()
    .unwrap();

    assert_eq!(
        bt_outcome.fills.len(),
        1,
        "Instrument A order must fill at t5: {bt_outcome:?}"
    );
    assert_eq!(
        bt_outcome.fills[0].1,
        t5.as_u64(),
        "Fill must occur at exact maturity timestamp t5={t5}, not deferred to t6={t6}"
    );
    assert_eq!(
        bt_outcome.order_statuses,
        vec![
            (cid_market, OrderStatus::Filled),
            (cid_gtd, OrderStatus::Expired),
        ]
    );
    assert_eq!(
        paper_outcome, bt_outcome,
        "Backtest and Paper MUST produce bit-identical cross-instrument scheduling outcomes"
    );
}

/// Proves Backtest == Paper parity for `TradeTick` fills, negative maker rebates,
/// no-market-data hourly funding settlement, zero double-charging when `FundingRateUpdate`
/// notifications arrive, and explicit Paper `FailClosed` vs `MarkUnsettled` policies.
#[test]
fn backtest_vs_paper_trade_tick_maker_rebate_and_single_owner_funding_parity() {
    let inst_a = perp("BTC", Currency::BTC(), 1, 5);
    let id_a = inst_a.id();
    let venue = Venue::new("HYPERLIQUID");
    let trader_id = TraderId::from("TRADER-FUNDING-DIFF");
    let strategy_id = StrategyId::from("DIFF-FUNDING-1");
    let account_id = AccountId::from("HYPERLIQUID-001");

    let t0 = UnixNanos::from((HOUR_MS - 2_000) * 1_000_000);
    let t_trade = UnixNanos::from((HOUR_MS - 1_000) * 1_000_000);
    let event_ms = HOUR_MS + 6;
    let t_after_funding = UnixNanos::from((event_ms + 500) * 1_000_000);

    let mut plan = FundingPlan::default();
    plan.insert(
        id_a,
        Settlement {
            event_ms,
            hourly_rate: Some(Decimal::new(1, 3)), // 0.001
            oracle_price: Some(Decimal::from(51_000)),
            evidence: serde_json::json!({"synthetic": true}),
        },
    )
    .unwrap();

    let sim_cfg = HyperliquidAdapter::build_simulated_venue(&SimulatedVenueOptions {
        starting_balances: vec![Money::new(100_000.0, Currency::USDC())],
        default_leverage: Decimal::ONE,
        book_type: BookType::L2_MBP,
        execution: SimExecutionParams {
            maker_fee: Decimal::new(-2, 4), // -2 bps maker rebate!
            taker_fee: Decimal::new(5, 4),
            prob_fill_on_limit: 1.0,
            prob_slippage: 0.0,
            random_seed: Some(777),
            latency_insert_ms: 0,
            latency_update_ms: 0,
            latency_cancel_ms: 0,
            use_message_queue: true,
            bar_execution: false,
            trade_execution: true,
            liquidity_consumption: true,
            queue_position: false,
            ..SimExecutionParams::default()
        },
    })
    .unwrap();

    let cid_maker = ClientOrderId::from("A-MAKER-REBATE-1");
    let make_maker_limit = || {
        OrderAny::Limit(LimitOrder::new(
            trader_id,
            strategy_id,
            id_a,
            cid_maker,
            OrderSide::Buy,
            Quantity::from("0.10000"),
            Price::from("50000.0"),
            TimeInForce::Gtc,
            None,
            true, // post_only maker order!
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
            None,
            None,
            None,
            UUID4::new(),
            t0,
        ))
    };

    let book_t0 = l2_snapshot(id_a, "50000.0", "50001.0", "2.00000", 1, t0);
    let quote_t0 = nautilus_model::data::QuoteTick::new(
        id_a,
        Price::from("50000.0"),
        Price::from("50001.0"),
        Quantity::from("2.00000"),
        Quantity::from("2.00000"),
        t0,
        t0,
    );
    // Trade at 50000.0 crosses our resting post-only bid -> Maker fill!
    let trade_t1 = TradeTick::new(
        id_a,
        Price::from("50000.0"),
        Quantity::from("0.50000"),
        AggressorSide::Sell,
        TradeId::from("TRD-1"),
        t_trade,
        t_trade,
    );

    // 1. BacktestEngine run with shared FundingSettlementModule
    let bt_cfg = sim_cfg.clone();
    let bt_inst = inst_a.clone();
    let bt_plan = plan.clone();
    let bt_order = make_maker_limit();
    let bt_book_t0 = book_t0.clone();
    let bt_outcome = std::thread::spawn(move || {
        let mut engine = BacktestEngine::new(
            BacktestEngineConfig::builder()
                .trader_id(trader_id)
                .load_state(false)
                .save_state(false)
                .bypass_logging(true)
                .build(),
        )
        .unwrap();
        let funding_mod = Rc::new(FundingSettlementModule::new(
            venue,
            Some(bt_plan),
            vec![id_a],
            HOUR_MS - 3_000,
            event_ms + 1_000,
            MissingFundingPolicy::FailClosed,
        ));
        let factory =
            StaticModuleFactory::new(vec![SimulationModuleHandle::from_rc(funding_mod.clone())]);
        let nautilus_cfg =
            build_simulated_venue_config(&bt_cfg, InsertLatencyMode::ExchangeDirect, &factory)
                .unwrap();
        engine.add_venue(nautilus_cfg).unwrap();
        engine.add_instrument(&bt_inst).unwrap();
        // Arm funding timer 1ns before event_ms (no market data crosses the hour!)
        engine
            .kernel()
            .clock
            .borrow_mut()
            .set_time_alert_ns(
                "velo-diff-funding",
                UnixNanos::from(event_ms * 1_000_000 - 1),
                Some(TimeEventCallback::from(|_| {})),
                Some(true),
            )
            .unwrap();
        engine
            .add_strategy(DiffTestStrategy {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(strategy_id),
                    order_id_tag: None,
                    ..StrategyConfig::default()
                }),
                instrument_a: id_a,
                instrument_b: id_a,
                t0,
                t5: t0,
                submitted: false,
                orders_to_submit: vec![bt_order],
                wakeup_times: vec![],
                fills: Arc::new(Mutex::new(Vec::new())),
            })
            .unwrap();
        engine
            .add_data(
                vec![
                    Data::BookDeltas(Box::new(bt_book_t0)),
                    Data::Quote(quote_t0),
                    Data::Trade(trade_t1),
                ],
                None,
                false,
                true,
            )
            .unwrap();
        engine
            .run(Some(t0), Some(t_after_funding), None, false)
            .unwrap();
        assert_eq!(
            funding_mod.settlement_state().total_cashflow,
            Decimal::new(-51, 1) // -0.1 * 51000 * 0.001 = -5.1 USDC
        );
        let outcome = collect_outcome(&engine.kernel().cache.borrow(), venue, &[cid_maker]);
        engine.dispose();
        outcome
    })
    .join()
    .unwrap();

    // 2. PaperSimDriver run with the EXACT same config & FundingPlan + no-market-data advance_to
    let paper_cfg = VeloPaperExecConfig::new(account_id, sim_cfg.clone()).with_funding(
        Some(plan),
        MissingFundingPolicy::FailClosed,
        HOUR_MS - 3_000,
        event_ms + 1_000,
    );
    let paper_order = make_maker_limit();
    let paper_inst = inst_a.clone();
    let paper_book_t0 = book_t0.clone();
    let paper_outcome = std::thread::spawn(move || {
        let harness = PaperKernelHarness::new(trader_id, &paper_cfg, t0, &[paper_inst]).unwrap();
        harness
            .driver
            .process_book_deltas_at(&paper_book_t0, t0)
            .unwrap();
        harness.submit_order(paper_order, t0).unwrap();
        harness.driver.advance_to(t0).unwrap();
        // TradeTick triggers resting maker fill with negative maker rebate!
        harness
            .driver
            .process_trade_tick_at(&trade_t1, t_trade)
            .unwrap();
        // Publish a market-data FundingRateUpdate notification on msgbus: must NEVER double-charge!
        let topic = msgbus::switchboard::get_funding_rate_topic(id_a);
        msgbus::publish_funding_rate(
            topic,
            &FundingRateUpdate::new(
                id_a,
                Decimal::new(1, 3),
                Some(60),
                None,
                UnixNanos::from(event_ms * 1_000_000),
                UnixNanos::from(event_ms * 1_000_000),
            ),
        );
        // Advance time across funding settlement with ZERO market data!
        harness.driver.advance_to(t_after_funding).unwrap();
        assert_eq!(
            harness.driver.funding_settlement_state().total_cashflow,
            Decimal::new(-51, 1)
        );
        assert!(harness.driver.funding_settlement_state().settled);
        assert_eq!(harness.driver.last_module_error(), None);
        collect_outcome(&harness.cache.borrow(), venue, &[cid_maker])
    })
    .join()
    .unwrap();

    assert_eq!(bt_outcome.fills.len(), 1);
    // Maker rebate: 0.1 * 50000 * (-0.0002) = -1.0 USDC (rebate credits +1.0 USDC!)
    let expected_commission = Money::from("-1.00 USDC");
    assert_eq!(bt_outcome.fills[0].4, Some(expected_commission));
    // Balance: 100000 + 1.0 (maker rebate) - 5.1 (funding) = 99995.9 USDC!
    assert_eq!(bt_outcome.final_balance, Decimal::new(999959, 1));
    assert_eq!(
        paper_outcome, bt_outcome,
        "Backtest and Paper must match identically on TradeTick maker rebate and funding settlement"
    );

    // 3. Verify Paper missing funding source policies: FailClosed vs MarkUnsettled
    for policy in [
        MissingFundingPolicy::FailClosed,
        MissingFundingPolicy::MarkUnsettled,
    ] {
        let strict_cfg = VeloPaperExecConfig::new(account_id, sim_cfg.clone()).with_funding(
            None,
            policy,
            HOUR_MS - 3_000,
            event_ms + 1_000,
        );
        let inst_c = inst_a.clone();
        let book_c = book_t0.clone();
        let order_c = make_maker_limit();
        std::thread::spawn(move || {
            let harness = PaperKernelHarness::new(trader_id, &strict_cfg, t0, &[inst_c]).unwrap();
            harness.driver.process_book_deltas_at(&book_c, t0).unwrap();
            harness.submit_order(order_c, t0).unwrap();
            harness.driver.advance_to(t0).unwrap();
            harness
                .driver
                .process_trade_tick_at(&trade_t1, t_trade)
                .unwrap();
            let res = harness.driver.advance_to(t_after_funding);
            match policy {
                MissingFundingPolicy::FailClosed => {
                    // Funding plan is None + FailClosed => disabled flag set explicitly (not settled!).
                    let st = harness.driver.funding_settlement_state();
                    assert!(st.funding_disabled);
                    assert!(!st.settled);
                    assert!(res.is_ok());
                }
                MissingFundingPolicy::MarkUnsettled => {
                    assert!(res.is_ok());
                    let st = harness.driver.funding_settlement_state();
                    assert!(!st.settled);
                    assert!(st.unsettled_reason.is_some());
                    assert_eq!(st.unsettled_exposures, vec![(HOUR_MS, id_a)]);
                }
            }
        })
        .join()
        .unwrap();
    }

    // 4. Verify Paper FailClosed fails with an error when FundingPlan is empty (missing period proof)
    let empty_plan_cfg = VeloPaperExecConfig::new(account_id, sim_cfg).with_funding(
        Some(FundingPlan::default()),
        MissingFundingPolicy::FailClosed,
        HOUR_MS - 3_000,
        event_ms + 1_000,
    );
    let inst_d = inst_a;
    let book_d = book_t0;
    let order_d = make_maker_limit();
    std::thread::spawn(move || {
        let harness = PaperKernelHarness::new(trader_id, &empty_plan_cfg, t0, &[inst_d]).unwrap();
        harness.driver.process_book_deltas_at(&book_d, t0).unwrap();
        harness.submit_order(order_d, t0).unwrap();
        harness.driver.advance_to(t0).unwrap();
        harness
            .driver
            .process_trade_tick_at(&trade_t1, t_trade)
            .unwrap();
        let err = harness.driver.advance_to(t_after_funding).expect_err(
            "Paper FailClosed must error when crossing unproven hour with open exposure",
        );
        assert!(
            err.to_string().contains("missing funding event time"),
            "unexpected error: {err:#}"
        );
        assert!(harness.driver.last_module_error().is_some());
    })
    .join()
    .unwrap();
}
