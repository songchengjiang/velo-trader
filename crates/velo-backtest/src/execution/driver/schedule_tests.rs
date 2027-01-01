// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;
use crate::execution::{
    host::{BacktestRunStatus, BacktestSnapshot, MountedBacktestStrategy, MountedHandler},
    strategy::plan_backtest_trade,
};
use nautilus_core::UUID4;
use nautilus_model::{
    enums::OrderSide,
    events::{OrderEventAny, OrderSubmitted},
    identifiers::{AccountId, ClientOrderId, StrategyId, TraderId},
    types::{Currency, Price, Quantity},
};
use velo_command::protocol::BacktestState;
use velo_engine_core::bridge::{
    BridgeSubscriptions, BridgeTelemetry, MarketInputs, VeloStrategyBridge,
};
use velo_engine_core::test_support::test_perp_instrument;
use velo_strategy_step::StrategyTrade;

#[path = "dispatch_tests.rs"]
mod dispatch_tests;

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
    buy_for(OWNER, market, cid)
}

fn buy_for(owner: &str, market: &str, cid: &str) -> BufferedStrategyCommand {
    let inst = test_perp_instrument(market, Currency::USDC());
    plan_backtest_trade(
        StrategyId::from(owner),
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
fn quiet_market_long_latency_preserves_the_unexpired_suffix() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let (mut bridge, driver) = setup(DispatchDelays::new(5, 5), vec![]);
    let ctx = bridge.driver_context();
    let mut driver = driver.borrow_mut();
    let mut peak = 0;
    for step in 1..=8192 {
        let ns = step * 2_000_000;
        assert!(driver.due(&ctx, eth, ns, ns, None).is_empty());
        driver.reserve(&ctx, ns, emit(vec![cancel(btc)]));
        peak = peak.max(pending(&ctx));
        assert!(
            !driver.faulted,
            "step={step} peak={peak} fault={:?}",
            ctx.telemetry.fault.lock().unwrap()
        );
    }
    let end = 8192 * 2_000_000;
    let deadlines: Vec<_> = driver.pending_by_instrument[&btc]
        .iter()
        .map(|p| p.eligible_ts_ns)
        .collect();
    eprintln!("long latency peak={peak}, deadlines={deadlines:?}");
    assert_eq!(peak, 4);
    assert_eq!(
        deadlines,
        [7_000_000, end + 1_000_000, end + 3_000_000, end + 5_000_000]
    );
    for ts in deadlines {
        assert!(
            driver
                .due(&ctx, btc, end + 6_000_000, ts - 1, None)
                .is_empty()
        );
        assert_eq!(driver.due(&ctx, btc, end + 6_000_000, ts, None).len(), 1);
    }
    assert_eq!(pending(&ctx), 0);
}

#[test]
fn cold_first_price_flush_and_target_withdrawal_visit_only_btc() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let mut visits = [0; 3];
    for withdraw in [false, true] {
        let mut startup: Vec<_> = (0..4095).map(|i| single(eth, i)).collect();
        startup.push(buy(BTC, "COLD"));
        let (mut bridge, driver) = setup(DispatchDelays::new(5, 5), startup);
        let ctx = bridge.driver_context();
        let mut driver = driver.borrow_mut();
        driver.on_start(&ctx);
        assert_eq!(pending(&ctx), 4096);
        if withdraw {
            driver.reserve(&ctx, 10, emit(vec![cancel(btc)]));
            assert_eq!(pending(&ctx), 4095);
        } else {
            price(&ctx, btc);
            assert!(driver.due(&ctx, btc, 10, 10, None).is_empty());
            assert_eq!(ctx.risk_gate.status().open_orders_count, 1);
        }
        assert_eq!(driver.startup_orders[&eth].1.len(), 4095);
        for (total, count) in visits.iter_mut().zip(driver.cold_visits) {
            *total += count;
        }
        driver.release_pending(ctx.risk_gate);
        assert_eq!(ctx.risk_gate.status().open_orders_count, 0);
    }
    eprintln!("cold visits [locate, flush, withdraw]={visits:?}");
    assert_eq!(visits, [1, 0, 1]);
}

fn quote_role_gate() -> velo_engine_core::role_gate::RoleGate {
    use velo_command::strategy::StrategyIndicatorSubscriptions;
    use velo_engine_core::role_gate::RoleGate;
    use velo_strategy_step::RolePlan;

    let decl = StrategyIndicatorSubscriptions {
        roles: serde_json::from_str(r#"[{"name":"btc","permission":"trade","inputs":["quote"]},{"name":"eth","permission":"trade","inputs":["quote"]}]"#).unwrap(),
        ..Default::default()
    };
    let bindings = [
        ("btc".to_owned(), InstrumentId::from(BTC)),
        ("eth".to_owned(), InstrumentId::from(ETH)),
    ];
    let plan = RolePlan::compile(&decl, &bindings.into()).unwrap().unwrap();
    RoleGate::new(plan, vec![])
}

#[test]
fn reentrant_cancel_reaches_the_native_prefix_but_spares_replacements_and_peer() {
    use nautilus_model::enums::OrderStatus;
    use velo_engine_core::role_gate::RoleGate;

    struct CancelOnDenial(RoleGate, bool);
    impl BacktestStepHandler for CancelOnDenial {
        fn step_on_execution(&self, _: &mut Rc<RefCell<ReceiptContext>>) -> bool {
            true
        }
        fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
            if let Some(denial) = input.rejected_commands.first() {
                assert_eq!(denial.error.code, "stale_dependency");
                assert_eq!(denial.client_order_ids, [ClientOrderId::from("EXPIRED")]);
                let withdraw = if self.1 {
                    BufferedStrategyCommand::CancelAllOwnedOrders
                } else {
                    cancel(InstrumentId::from(BTC))
                };
                return emit(vec![withdraw, buy(BTC, "REPLACE")]);
            }
            let Some(q) = input.quote else {
                return Default::default();
            };
            match q.ts_init.as_u64() / 1_000_000 {
                60000 => {
                    self.0.quote(&q);
                    let lease = self
                        .0
                        .lease(q.instrument_id, true, q.ts_init.as_u64())
                        .unwrap();
                    emit(vec![
                        buy(BTC, "PREFIX"),
                        BufferedStrategyCommand::Leased {
                            lease,
                            command: Box::new(buy(BTC, "EXPIRED")),
                        },
                        buy(BTC, "UNSENT"),
                    ])
                }
                65000 => emit(vec![buy(BTC, "LATER")]),
                _ => Default::default(),
            }
        }
    }
    struct Peer;
    impl BacktestStepHandler for Peer {
        fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
            if input.ts_event_ns == 60_000_000_000 {
                return emit(vec![buy_for("PEER-002", BTC, "PEER")]);
            }
            Default::default()
        }
    }
    for all in [false, true] {
        let strategies = vec![
            native_binding("PEER-002", Peer, Default::default()),
            native_binding(
                OWNER,
                CancelOnDenial(quote_role_gate(), all),
                Default::default(),
            ),
        ];
        let ticks = [60000, 65000, 66001, 66002].map(|ms| (InstrumentId::from(BTC), ms));
        let (status, snapshot, risk) = native_host_chunked(strategies, ticks.into(), 1000, 1);
        assert_eq!(status.state, BacktestState::Completed, "{status:?}");
        assert_eq!(snapshot.summary.pending_unsubmitted_commands, 0);
        assert_eq!(snapshot.summary.cancel_count, 1);
        assert_eq!(snapshot.orders.len(), 4);
        assert!(snapshot.fills.is_empty());
        for cid in ["PREFIX", "REPLACE", "LATER", "PEER"] {
            let expected = if cid == "PREFIX" {
                OrderStatus::Canceled
            } else {
                OrderStatus::Accepted
            };
            assert!(
                snapshot.orders.iter().any(|order| {
                    order.client_order_id == Some(ClientOrderId::from(cid))
                        && order.order_status == expected
                }),
                "{cid}: {:?}",
                snapshot.orders
            );
        }
        assert_eq!(risk.status().open_orders_count, 3);
        assert_eq!(
            risk.status().total_open_notional,
            rust_decimal::Decimal::new(297, 2)
        );
    }
}

#[test]
fn native_reentrant_fault_preserves_the_resting_order_but_not_the_unsent_amendment() {
    use velo_engine_core::role_gate::RoleGate;

    struct Native(RoleGate);
    impl BacktestStepHandler for Native {
        fn step_on_execution(&self, _: &mut Rc<RefCell<ReceiptContext>>) -> bool {
            true
        }
        fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
            if let Some(rejection) = input.rejected_commands.first() {
                assert_eq!(rejection.error.code, "stale_dependency");
                return emit((0..4).map(|i| buy(ETH, &format!("EXTRA-{i}"))).collect());
            }
            let Some(q) = input.quote else {
                return Default::default();
            };
            match q.ts_init.as_u64() / 1_000_000 {
                58000 => emit(vec![buy(BTC, "LIVE")]),
                60000 => {
                    self.0.quote(&q);
                    emit(vec![BufferedStrategyCommand::Leased {
                        lease: self
                            .0
                            .lease(q.instrument_id, true, q.ts_init.as_u64())
                            .unwrap(),
                        command: Box::new(buy(BTC, "EXPIRED")),
                    }])
                }
                60001 => emit(vec![buy(BTC, "UNSENT"), modify_live(q.instrument_id)]),
                64400 => emit((0..4093).map(|n| single(q.instrument_id, n)).collect()),
                _ => Default::default(),
            }
        }
    }
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let handler = Native(quote_role_gate());
    let ticks = vec![
        (btc, 58000u64),
        (btc, 59001),
        (btc, 60000),
        (btc, 60001),
        (eth, 64400),
        (btc, 65000),
    ];
    let telemetry = BridgeTelemetry::default();
    let (status, snapshot, risk) = native_host(handler, telemetry.clone(), ticks, 1000);
    assert_eq!(
        status.state,
        BacktestState::Failed,
        "{status:?} {:?}",
        snapshot.ledger
    );
    assert!(status.error.unwrap().contains("4096"));
    assert_eq!(
        telemetry
            .pending_unsubmitted_commands
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(snapshot.orders.len(), 1);
    assert_eq!(
        snapshot.orders[0].client_order_id,
        Some(ClientOrderId::from("LIVE"))
    );
    assert!(snapshot.fills.is_empty());
    assert_eq!(risk.status().open_orders_count, 1);
    assert_eq!(
        risk.status().total_open_notional,
        rust_decimal::Decimal::new(99, 2)
    );
}

#[test]
fn native_five_ms_latency_reaches_the_first_btc_quote_after_8192_eth_frames() {
    struct CancelOnEth(BridgeTelemetry);
    impl BacktestStepHandler for CancelOnEth {
        fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
            let q = input.quote.unwrap();
            let count = self.0.pending_unsubmitted_commands.load(Ordering::Relaxed);
            let btc = InstrumentId::from(BTC);
            if q.instrument_id == btc {
                assert_eq!(count, 0);
                return Default::default();
            }
            assert!(count <= 4);
            emit(vec![cancel(btc)])
        }
    }
    let mut ticks: Vec<_> = (1..=8192)
        .map(|n| (InstrumentId::from(ETH), 60000 + 2 * n))
        .collect();
    ticks.push((InstrumentId::from(BTC), 76390));
    let telemetry = BridgeTelemetry::default();
    let (status, snapshot, risk) =
        native_host(CancelOnEth(telemetry.clone()), telemetry.clone(), ticks, 5);
    assert_eq!(status.state, BacktestState::Completed, "{status:?}");
    assert_eq!(telemetry.quotes_seen.load(Ordering::Relaxed), 8193);
    assert!(telemetry.fault.lock().unwrap().is_none());
    assert_eq!(snapshot.summary.pending_unsubmitted_commands, 0);
    assert_eq!(risk.status().open_orders_count, 0);
}

fn native_host(
    handler: impl BacktestStepHandler + Send,
    telemetry: BridgeTelemetry,
    ticks: Vec<(InstrumentId, u64)>,
    latency_ms: u64,
) -> (BacktestRunStatus, BacktestSnapshot, VeloRiskGuard) {
    native_host_chunked(
        vec![native_binding(OWNER, handler, telemetry)],
        ticks,
        latency_ms,
        64,
    )
}

fn native_binding(
    id: &str,
    handler: impl BacktestStepHandler + Send,
    telemetry: BridgeTelemetry,
) -> MountedBacktestStrategy {
    let mut subscriptions =
        BridgeSubscriptions::single(InstrumentId::from(BTC), true, false, false, vec![]);
    subscriptions
        .extra_instruments
        .push(InstrumentId::from(ETH));
    MountedBacktestStrategy {
        strategy_id: StrategyId::from(id),
        telemetry,
        handler: MountedHandler::Ready {
            subscriptions,
            handler: Box::new(handler),
        },
    }
}

fn native_host_chunked(
    strategies: Vec<MountedBacktestStrategy>,
    ticks: Vec<(InstrumentId, u64)>,
    latency_ms: u64,
    chunk_frames: usize,
) -> (BacktestRunStatus, BacktestSnapshot, VeloRiskGuard) {
    use crate::{
        execution::host::{BacktestHostHandle, BacktestRunConfig},
        replay::{DataBatch, InMemoryDataSource, hyperliquid_simulated_venue_spec},
    };
    use nautilus_model::types::Money;
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let first_time_ms = ticks.first().unwrap().1;
    let last_time_ms = ticks.last().unwrap().1;
    let batches = ticks
        .chunks(chunk_frames)
        .map(|chunk| {
            let data = chunk
                .iter()
                .map(|&(id, ms)| {
                    let ts = (ms * 1_000_000).into();
                    Data::Quote(QuoteTick::new(
                        id,
                        Price::from("100.00"),
                        Price::from("100.50"),
                        Quantity::from("2.0000"),
                        Quantity::from("2.0000"),
                        ts,
                        ts,
                    ))
                })
                .collect();
            DataBatch {
                frames: chunk.len() as u64,
                first_time_ms: chunk[0].1,
                last_time_ms: chunk.last().unwrap().1,
                data,
                ..Default::default()
            }
        })
        .collect();
    let source = InMemoryDataSource {
        market_streams: Some(
            [btc, eth]
                .into_iter()
                .map(|id| {
                    (
                        id,
                        HistoricalInputs {
                            quotes: true,
                            ..Default::default()
                        },
                    )
                })
                .collect(),
        ),
        instruments: [BTC, ETH]
            .map(|s| test_perp_instrument(s, Currency::USDC()))
            .into(),
        warmup_batches: Arc::default(),
        batches: Arc::new(batches),
        funding: None,
        binding_ids: vec![],
        record_ledger: true,
        validator: None,
    };
    let initial_balance = Money::new(10000.0, Currency::USDC());
    let venue = hyperliquid_simulated_venue_spec(initial_balance).unwrap();
    let risk = VeloRiskGuard::in_memory();
    let cfg = BacktestRunConfig {
        job_id: 1,
        trader_id: TraderId::from("TRADER-BT"),
        venue: venue.venue,
        parquet_path: Default::default(),
        from_ms: first_time_ms,
        to_ms: last_time_ms + 1,
        initial_balance,
        latency_ms,
        chunk_frames,
        risk_gate: risk.clone(),
        strategies,
    };
    let (status, snapshot) = BacktestHostHandle::spawn(venue, source, cfg)
        .unwrap()
        .finish();
    (status, snapshot, risk)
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
fn withdrawal_merges_due_and_queued_reservations_in_deadline_order() {
    use rust_decimal::Decimal;

    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    for all in [false, true] {
        let (mut bridge, driver) = setup(DispatchDelays::new(1, 1), vec![buy(ETH, "COLD")]);
        let ctx = bridge.driver_context();
        let mut driver = driver.borrow_mut();
        let trace = ReleaseTrace::default();
        driver.receipts.borrow_mut().release_trace = Some(trace.clone());
        driver.on_start(&ctx);
        price(&ctx, btc);
        price(&ctx, eth);
        driver.reserve(
            &ctx,
            10_000_000,
            emit(vec![
                buy(BTC, "FIRST"),
                buy(ETH, "MIDDLE"),
                buy(BTC, "THIRD"),
            ]),
        );
        driver.reserve(&ctx, 9_000_000, emit(vec![buy(ETH, "EARLIEST")]));
        driver.reserve(&ctx, 11_000_000, emit(vec![buy(BTC, "LATER")]));
        driver.dispatching = driver
            .due(&ctx, btc, 11_000_000, 11_000_000, None)
            .into_iter();
        assert_eq!(driver.dispatching.len(), 2);
        assert_eq!(pending(&ctx), 4);
        assert_eq!(ctx.risk_gate.status().open_orders_count, 5);
        let withdraw = if all {
            BufferedStrategyCommand::CancelAllOwnedOrders
        } else {
            cancel(btc)
        };
        driver.reserve(&ctx, 11_000_000, emit(vec![withdraw]));
        assert_eq!(driver.dispatching.len(), 0);
        assert_eq!(pending(&ctx), if all { 0 } else { 3 });
        let expected = if all {
            vec![(10, 3), (11, 0), (11, 1), (11, 2), (12, 4)]
        } else {
            vec![(11, 0), (11, 2), (12, 4)]
        };
        let releases = trace.lock().unwrap();
        assert_eq!(releases.len(), expected.len());
        for (i, (deadline, seq)) in expected.into_iter().enumerate() {
            assert_eq!(
                releases[i],
                (deadline, seq, Decimal::new(99 * (4 - i as i64), 2))
            );
        }
        drop(releases);
        driver.reserve(
            &ctx,
            12_000_000,
            emit(vec![BufferedStrategyCommand::CancelAllOwnedOrders]),
        );
        assert_eq!(pending(&ctx), 0);
        assert_eq!(trace.lock().unwrap().len(), 5);
        assert_eq!(ctx.risk_gate.status().open_orders_count, 0);
        assert!(ctx.risk_gate.status().total_open_notional.is_zero());
        assert!(driver.owned_submits.is_empty());
    }
}

#[test]
fn deferred_withdrawal_filters_the_due_tail_without_freeing_slots_twice() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let (mut bridge, driver) = setup(DispatchDelays::default(), vec![]);
    let ctx = bridge.driver_context();
    price(&ctx, btc);
    let mut driver = driver.borrow_mut();
    driver.reserve(
        &ctx,
        10,
        emit(vec![
            single(btc, 0),
            buy(BTC, "FIRST"),
            buy_for("PEER-002", BTC, "PEER"),
            single(btc, 1),
        ]),
    );
    let first = driver.reservation_batch;
    driver.reserve(&ctx, 11, emit(vec![buy(BTC, "SECOND"), single(btc, 2)]));
    driver.dispatching = driver.due(&ctx, btc, 13, 12, None).into_iter();
    assert_eq!(pending(&ctx), 0);
    assert!(driver.owned_submits.is_empty());
    assert!(!driver.withdraw_submits(&ctx, Some(eth), None));
    assert!(driver.withdraw_submits(&ctx, None, Some(first)));
    assert!(!driver.withdraw_submits(&ctx, None, Some(first)));
    assert_eq!(ctx.risk_gate.status().open_orders_count, 2);
    let tail = |driver: &ReplayDriver| {
        driver
            .dispatching
            .as_slice()
            .iter()
            .map(|(cmd, now)| (cmd.sequence, *now))
            .collect::<Vec<_>>()
    };
    assert_eq!(tail(&driver), [(0, 13), (2, 13), (3, 13), (4, 13), (5, 13)]);
    // due() already returned every slot. With no native order, withdrawing
    // SECOND at capacity must neither schedule a cancel nor free another slot.
    driver.reserve(&ctx, 13, emit((0..4096).map(|i| single(eth, i)).collect()));
    driver.reserve(&ctx, 13, emit(vec![cancel(btc)]));
    assert_eq!(tail(&driver), [(0, 13), (2, 13), (3, 13), (5, 13)]);
    assert_eq!(ctx.risk_gate.status().open_orders_count, 1);
    assert_eq!(pending(&ctx), 4096);
    assert_eq!(driver.pending_total, 4096);
    driver.reserve(&ctx, 13, emit(vec![single(eth, 4096)]));
    assert_overflow(&driver, &ctx);
    assert_eq!(driver.dispatching.len(), 0);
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

#[cfg(feature = "ts")]
#[test]
fn overflow_preserves_an_earlier_terminal_state_or_error() {
    use velo_command::strategy::{StrategyState, StrategyStatus};
    for (before, after) in [
        (StrategyState::Stopped, StrategyState::Stopped),
        (StrategyState::Faulted, StrategyState::Faulted),
        (StrategyState::Running, StrategyState::Faulted),
    ] {
        let (mut bridge, driver) = setup(DispatchDelays::default(), vec![]);
        let ctx = bridge.driver_context();
        let mut driver = driver.borrow_mut();
        let status: StrategyStatus = serde_json::from_value(serde_json::json!({
            "name": "test", "run_id": "test", "version": "1", "state": before,
            "quotes_processed": 0, "recent_logs": [], "last_error": "earlier"
        }))
        .unwrap();
        let (tx, rx) = tokio::sync::watch::channel(status);
        driver.receipts.borrow_mut().status_tx = Some(tx);
        driver.overflow(&ctx, None);
        assert_overflow(&driver, &ctx);
        assert_eq!(rx.borrow().state, after);
        assert_eq!(rx.borrow().last_error.as_deref(), Some("earlier"));
    }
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
