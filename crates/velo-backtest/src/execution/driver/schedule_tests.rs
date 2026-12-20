use super::*;
use crate::execution::strategy::plan_backtest_trade;
use nautilus_core::UUID4;
use nautilus_model::{
    enums::OrderSide,
    events::{OrderEventAny, OrderSubmitted},
    identifiers::{AccountId, ClientOrderId, StrategyId, TraderId},
    types::{Currency, Price, Quantity},
};
use velo_command::strategy::StrategyTrade;
use velo_engine_core::bridge::{
    BridgeSubscriptions, BridgeTelemetry, MarketInputs, VeloStrategyBridge,
};
use velo_engine_core::test_support::test_perp_instrument;

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";
const OWNER: &str = "VELO-DELAY-1";

fn emit(commands: Vec<BufferedStrategyCommand>) -> BacktestStepOutput {
    BacktestStepOutput {
        commands,
        faulted: None,
    }
}

fn cancel(id: InstrumentId) -> BufferedStrategyCommand {
    BufferedStrategyCommand::CancelAllOrders { instrument_id: id }
}

fn single(id: InstrumentId, n: usize) -> BufferedStrategyCommand {
    BufferedStrategyCommand::CancelOrder {
        instrument_id: id,
        client_order_id: ClientOrderId::from(format!("ORDER-{n}").as_str()),
        receipt: Default::default(),
    }
}

fn buy(market: &str, cid: &str) -> BufferedStrategyCommand {
    let inst = test_perp_instrument(market, Currency::USDC());
    plan_backtest_trade(
        StrategyId::from(OWNER),
        &inst,
        StrategyTrade::Limit {
            instrument_id: inst.id(),
            side: OrderSide::Buy,
            amount: "0.0100".into(),
            price: "99.00".into(),
            tif: None,
            reduce_only: false,
            sl: None,
            tp: None,
            ttl_ms: None,
            client_order_id: Some(cid.into()),
        },
        None,
        10,
    )
    .unwrap()
}

fn pending(ctx: &DriverContext<'_>) -> u64 {
    ctx.telemetry
        .pending_unsubmitted_commands
        .load(Ordering::Relaxed)
}

struct Startup(Vec<BufferedStrategyCommand>);
impl BacktestStepHandler for Startup {
    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        std::mem::take(&mut self.0)
    }

    fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
        panic!("unexpected strategy step");
    }
}

fn setup(
    delays: DispatchDelays,
    startup: Vec<BufferedStrategyCommand>,
) -> (VeloStrategyBridge, Rc<RefCell<ReplayDriver>>) {
    let mut subs =
        BridgeSubscriptions::single(InstrumentId::from(BTC), false, false, false, vec![]);
    subs.extra_instruments.push(InstrumentId::from(ETH));
    let (binding, session) = ReplayDriver::new(Box::new(Startup(startup)), delays).bind();
    let mut bridge = VeloStrategyBridge::new(
        StrategyId::from(OWNER),
        subs.plan(|_, _| MarketInputs::default()),
        binding,
        VeloRiskGuard::in_memory(),
        BridgeTelemetry::default(),
    );
    let mut cache = Cache::default();
    for market in [BTC, ETH] {
        cache
            .add_instrument(test_perp_instrument(market, Currency::USDC()))
            .unwrap();
    }
    DataActorNative::core_mut(&mut bridge)
        .register(
            TraderId::from("TRADER-BT"),
            Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new())),
            Rc::new(RefCell::new(cache)),
        )
        .unwrap();
    (bridge, session.upgrade().unwrap())
}

fn price(ctx: &DriverContext<'_>, id: InstrumentId) {
    ctx.core
        .cache_rc()
        .borrow_mut()
        .add_quote(QuoteTick::new(
            id,
            Price::from("99.50"),
            Price::from("100.00"),
            Quantity::from("1.0000"),
            Quantity::from("1.0000"),
            10.into(),
            10.into(),
        ))
        .unwrap();
}

// Keep an actual in-flight order in the cache so both cancel scopes must
// dispatch even when they also withdraw a pending submit.
fn native(ctx: &DriverContext<'_>, market: &str, cid: &str) {
    let BufferedStrategyCommand::SubmitOrder { order, .. } = buy(market, cid) else {
        unreachable!()
    };
    let submitted = OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        AccountId::from("HYPERLIQUID-001"),
        UUID4::new(),
        10.into(),
        10.into(),
    );
    let cache = ctx.core.cache_rc();
    let mut cache = cache.borrow_mut();
    cache.add_order(order, None, None, false).unwrap();
    cache
        .update_order(&OrderEventAny::Submitted(submitted))
        .unwrap();
}

#[test]
fn quiet_market_cancel_backlog_stays_bounded() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let (mut bridge, driver) = setup(DispatchDelays::new(5, 1), vec![]);
    let ctx = bridge.driver_context();
    let mut driver = driver.borrow_mut();
    let mut peak = 0;
    let started = std::time::Instant::now();
    for step in 1u64..=4096 {
        let ns = step * 2_000_000;
        assert!(driver.due(&ctx, eth, ns, ns, None).is_empty());
        driver.reserve(&ctx, ns, emit(vec![cancel(btc)]));
        let len = driver.pending_by_instrument[&btc].len();
        assert!(len <= 2, "BTC queue length {len} on step {step}");
        assert_eq!(pending(&ctx), len as u64);
        assert_eq!(driver.pending_total, len);
        assert!(!driver.faulted);
        peak = peak.max(len);
        if step >= 512 && step.is_power_of_two() {
            eprintln!(
                "steps={step} queue={len} telemetry={} elapsed={:?}",
                pending(&ctx),
                started.elapsed()
            );
        }
    }
    let now = 4097 * 2_000_000;
    assert_eq!(
        driver.pending_by_instrument[&btc][0].eligible_ts_ns,
        3_000_000
    );
    let due = driver.due(&ctx, btc, now, now, None);
    eprintln!("peak={peak}, first BTC due={}", due.len());
    assert!(peak <= 2, "peak={peak}, first BTC due={}", due.len());
    assert_eq!(due.len(), 1);
    assert!(driver.pending_by_instrument.is_empty());
    assert_eq!(pending(&ctx), 0);
}

#[test]
fn equal_deadlines_keep_submit_order_and_withdrawn_boundaries() {
    let btc = InstrumentId::from(BTC);
    let (mut bridge, driver) = setup(DispatchDelays::default(), vec![]);
    let ctx = bridge.driver_context();
    let mut driver = driver.borrow_mut();
    price(&ctx, btc);
    driver.reserve(&ctx, 10, emit(vec![cancel(btc), buy(BTC, "FIRST")]));
    let queue = &driver.pending_by_instrument[&btc];
    assert_eq!(queue.len(), 2);
    assert!(queue[0].cancel_run.is_some() && queue[1].owned_submit);
    assert_eq!(queue[0].eligible_ts_ns, queue[1].eligible_ts_ns);
    assert_eq!(ctx.risk_gate.status().open_orders_count, 1);
    // The submit is withdrawn before dispatch. Without a native order the
    // second cancel needs no slot, and the first cancel stays in place.
    driver.reserve(&ctx, 10, emit(vec![cancel(btc)]));
    assert_eq!(ctx.risk_gate.status().open_orders_count, 0);
    assert_eq!(pending(&ctx), 1);
    assert_eq!(driver.due(&ctx, btc, 11, 11, None).len(), 1);
    driver.reserve(&ctx, 12, emit(vec![buy(BTC, "BEFORE"), cancel(btc)]));
    assert_eq!(pending(&ctx), 0);
    assert_eq!(ctx.risk_gate.status().open_orders_count, 0);

    native(&ctx, BTC, "LIVE");
    driver.reserve(
        &ctx,
        13,
        emit(vec![
            cancel(btc),
            buy(BTC, "MIDDLE"),
            cancel(btc),
            buy(BTC, "AFTER"),
        ]),
    );
    let queue = &driver.pending_by_instrument[&btc];
    assert_eq!(queue.len(), 3);
    assert!(queue[0].cancel_run.is_some() && queue[1].cancel_run.is_some());
    assert!(queue[2].owned_submit);
    assert_eq!(ctx.risk_gate.status().open_orders_count, 1);
    assert_eq!(driver.due(&ctx, btc, 14, 14, None).len(), 3);
    assert!(driver.owned_submits.is_empty());
    ctx.risk_gate.release(&ClientOrderId::from("AFTER"));
    assert_eq!(ctx.risk_gate.status().open_orders_count, 0);
}

fn modify_live(instrument_id: InstrumentId) -> BufferedStrategyCommand {
    BufferedStrategyCommand::ModifyOrder {
        instrument_id,
        client_order_id: ClientOrderId::from("LIVE"),
        quantity: None,
        price: Some(Price::from("99.50")),
        trigger_price: None,
        receipt: Default::default(),
    }
}

#[test]
fn different_scopes_and_single_order_actions_break_cancel_runs() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let (mut bridge, driver) = setup(DispatchDelays::default(), vec![]);
    let ctx = bridge.driver_context();
    let mut driver = driver.borrow_mut();
    price(&ctx, btc);
    native(&ctx, BTC, "LIVE");
    native(&ctx, ETH, "PEER");
    let live = ctx
        .admit(buy(BTC, "LIVE"), |cache, id| {
            OrderBookFreshness::healthy(cache.quote(&id).copied(), 10)
        })
        .unwrap();
    driver.reserve(
        &ctx,
        10,
        emit(vec![
            cancel(btc),
            cancel(btc),
            single(btc, 1),
            cancel(btc),
            modify_live(btc),
            cancel(btc),
            BufferedStrategyCommand::CancelAllOwnedOrders,
            cancel(btc),
            cancel(eth),
        ]),
    );
    assert!(driver.pending_command_rejections.is_empty());
    assert_eq!(pending(&ctx), 9);
    let queue = &driver.pending_by_instrument[&btc];
    let targets: Vec<_> = queue
        .iter()
        .map(|c| c.cancel_run.map(|run| run.target))
        .collect();
    let local = Some(Some(btc));
    assert_eq!(
        targets,
        [local, None, local, None, local, Some(None), local]
    );
    assert_eq!(driver.due(&ctx, btc, 11, 11, None).len(), 7);
    assert_eq!(pending(&ctx), 2);
    assert_eq!(driver.due(&ctx, eth, 11, 11, None).len(), 2);
    assert_eq!(pending(&ctx), 0);
    live.withdraw(ctx.risk_gate);
}

#[test]
fn global_release_uses_eligibility_then_insertion_across_markets() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let (mut bridge, driver) = setup(DispatchDelays::new(5, 1), vec![]);
    let ctx = bridge.driver_context();
    price(&ctx, btc);
    price(&ctx, eth);
    let mut driver = driver.borrow_mut();
    driver.reserve(
        &ctx,
        10,
        emit(vec![
            buy(ETH, "FIRST"),
            single(btc, 1),
            buy(BTC, "SECOND"),
            single(eth, 2),
            buy(ETH, "THIRD"),
        ]),
    );
    assert_eq!(ctx.risk_gate.status().open_orders_count, 3);
    let mut pending = Vec::new();
    for id in [btc, eth] {
        pending.extend(driver.pending_by_instrument.remove(&id).unwrap());
    }
    let ordered = in_release_order(pending);
    let sequences: Vec<_> = ordered.iter().map(|c| c.sequence).collect();
    assert_eq!(sequences, [1, 3, 0, 2, 4]);
    for command in ordered {
        command.admission.withdraw(ctx.risk_gate);
    }
    assert_eq!(ctx.risk_gate.status().open_orders_count, 0);
}

#[test]
fn middle_insert_and_in_flight_cancels_keep_their_execution_deadlines() {
    let btc = InstrumentId::from(BTC);
    let (mut bridge, driver) = setup(DispatchDelays::new(5, 1), vec![]);
    let ctx = bridge.driver_context();
    let mut driver = driver.borrow_mut();
    for ns in [10, 30, 20, 40] {
        driver.reserve(&ctx, ns, emit(vec![cancel(btc)]));
    }
    assert_eq!(pending(&ctx), 4);
    let now = 9_000_000;
    for ts in [10, 20, 30, 40] {
        let deadline = ts + 1_000_000;
        assert!(driver.due(&ctx, btc, now, deadline - 1, None).is_empty());
        assert_eq!(driver.due(&ctx, btc, now, deadline, None).len(), 1);
    }
    for ms in [1, 3, 5] {
        driver.reserve(&ctx, ms * 1_000_000, emit(vec![cancel(btc)]));
    }
    assert_eq!(pending(&ctx), 2);
    assert_eq!(driver.due(&ctx, btc, now, 2_000_000, None).len(), 1);
    assert!(driver.due(&ctx, btc, now, 5_999_999, None).is_empty());
    assert_eq!(driver.due(&ctx, btc, now, 6_000_000, None).len(), 1);
}

fn assert_overflow(driver: &ReplayDriver, ctx: &DriverContext<'_>) {
    assert!(driver.faulted);
    let fault = ctx.telemetry.fault.lock().unwrap().clone().unwrap();
    assert!(
        fault.contains("limit exceeded") && fault.contains("4096"),
        "{fault}"
    );
    assert_eq!(pending(ctx), 0);
    assert_eq!((driver.pending_total, driver.cold_total), (0, 0));
    assert!(driver.startup_orders.is_empty() && driver.startup_receipts.is_empty());
    assert!(driver.pending_by_instrument.is_empty() && driver.owned_submits.is_empty());
    assert_eq!(ctx.risk_gate.status().open_orders_count, 0);
    assert!(ctx.risk_gate.status().total_open_notional.is_zero());
}

#[test]
fn quiet_market_allows_4096_distinct_orders_then_releases_even_the_overflowing_submit() {
    let btc = InstrumentId::from(BTC);
    let (mut bridge, driver) = setup(DispatchDelays::default(), vec![]);
    let ctx = bridge.driver_context();
    price(&ctx, btc);
    let mut driver = driver.borrow_mut();
    for n in 1..=4096 {
        driver.reserve(&ctx, 10, emit(vec![buy(BTC, &format!("BUY-{n}"))]));
    }
    assert!(!driver.faulted);
    assert_eq!(pending(&ctx), 4096);
    assert_eq!(ctx.risk_gate.status().open_orders_count, 4096);
    assert!(!ctx.risk_gate.status().total_open_notional.is_zero());
    driver.reserve(&ctx, 10, emit(vec![buy(BTC, "OVER"), single(btc, 4098)]));
    assert_overflow(&driver, &ctx);
    driver.reserve(&ctx, 11, emit(vec![buy(BTC, "LATER")]));
    assert!(driver.due(&ctx, btc, 12, 12, None).is_empty());
    assert_overflow(&driver, &ctx);
}

#[test]
fn full_schedule_accepts_coalescing_but_faults_during_global_fanout() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let (mut bridge, driver) = setup(DispatchDelays::default(), vec![]);
    let ctx = bridge.driver_context();
    native(&ctx, BTC, "BTC-LIVE");
    native(&ctx, ETH, "ETH-LIVE");
    let mut driver = driver.borrow_mut();
    driver.reserve(&ctx, 10, emit((0..4094).map(|n| single(eth, n)).collect()));
    for ns in [10, 11, 11, 12] {
        driver.reserve(&ctx, ns, emit(vec![cancel(btc)]));
    }
    assert!(!driver.faulted);
    assert_eq!(pending(&ctx), 4096);
    assert_eq!(driver.due(&ctx, btc, 13, 11, None).len(), 1);
    assert_eq!(pending(&ctx), 4095);
    driver.reserve(
        &ctx,
        13,
        emit(vec![BufferedStrategyCommand::CancelAllOwnedOrders]),
    );
    assert_overflow(&driver, &ctx);
}

#[test]
fn overflowing_amendment_rolls_back_only_the_queued_change() {
    let btc = InstrumentId::from(BTC);
    let (mut bridge, driver) = setup(DispatchDelays::default(), vec![]);
    let ctx = bridge.driver_context();
    price(&ctx, btc);
    native(&ctx, BTC, "LIVE");
    let live = ctx
        .admit(buy(BTC, "LIVE"), |cache, id| {
            OrderBookFreshness::healthy(cache.quote(&id).copied(), 10)
        })
        .unwrap();
    let original = ctx.risk_gate.status().total_open_notional;
    assert!(!original.is_zero());
    let mut driver = driver.borrow_mut();
    driver.reserve(&ctx, 10, emit((0..4096).map(|n| single(btc, n)).collect()));
    assert_eq!(pending(&ctx), 4096);
    driver.reserve(&ctx, 10, emit(vec![modify_live(btc)]));
    assert_eq!(ctx.risk_gate.status().open_orders_count, 1);
    assert_eq!(ctx.risk_gate.status().total_open_notional, original);
    live.withdraw(ctx.risk_gate);
    assert_overflow(&driver, &ctx);
}

#[test]
fn startup_limit_includes_cold_and_admitted_orders_and_transfers_slots_once() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    for size in [4095, 4096] {
        let mut startup = vec![buy(ETH, "HOT")];
        startup.extend((0..size).map(|n| single(btc, n)));
        let (mut bridge, driver) = setup(DispatchDelays::new(1, 1), startup);
        let ctx = bridge.driver_context();
        price(&ctx, eth);
        let mut driver = driver.borrow_mut();
        driver.startup_decision = Some(10.into());
        driver.drain_startup(&ctx);
        if size == 4095 {
            assert_eq!((driver.pending_total, driver.cold_total), (1, 4095));
            assert_eq!(pending(&ctx), 4096);
            assert_eq!(ctx.risk_gate.status().open_orders_count, 1);
            price(&ctx, btc);
            assert!(driver.due(&ctx, btc, 10, 10, None).is_empty());
            assert_eq!((driver.pending_total, driver.cold_total), (4096, 0));
            assert!(!driver.faulted);
            assert_eq!(pending(&ctx), 4096);
            driver.reserve(&ctx, 11, emit(vec![single(btc, 4096)]));
        }
        assert_overflow(&driver, &ctx);
    }
}

#[test]
fn cold_orders_alone_fill_the_limit_before_the_first_price() {
    let btc = InstrumentId::from(BTC);
    for size in [4096, 4097] {
        let startup = (0..size).map(|n| single(btc, n)).collect();
        let (mut bridge, driver) = setup(DispatchDelays::default(), startup);
        let ctx = bridge.driver_context();
        let mut driver = driver.borrow_mut();
        driver.on_start(&ctx);
        if size == 4096 {
            assert!(!driver.faulted);
            assert_eq!(pending(&ctx), 4096);
            assert_eq!((driver.pending_total, driver.cold_total), (0, 4096));
            driver.reserve(&ctx, 10, emit(vec![cancel(btc)]));
        }
        assert_overflow(&driver, &ctx);
    }
}
