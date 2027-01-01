// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;
use rust_decimal::Decimal;
use std::sync::atomic::AtomicUsize;
use velo_command::strategy::StrategyIndicatorSubscriptions;
use velo_engine_core::role_gate::RoleGate;
use velo_strategy_step::RolePlan;

#[test]
fn native_callback_fault_cannot_suppress_a_later_healthy_run() {
    struct Handler(bool, Arc<AtomicUsize>);
    impl BacktestStepHandler for Handler {
        fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
            if self.1.fetch_add(1, Ordering::Relaxed) != 0 {
                return Default::default();
            }
            if self.0 {
                BacktestStepOutput {
                    faulted: Some("earlier native fault".into()),
                    commands: vec![],
                }
            } else {
                emit(vec![buy(BTC, "HEALTHY")])
            }
        }
    }
    let ticks = || {
        [60000, 60002, 60004]
            .map(|ms| (InstrumentId::from(BTC), ms))
            .into()
    };
    let run = |fault, telemetry| {
        let calls = Arc::new(AtomicUsize::new(0));
        let (status, snapshot, _) =
            native_host(Handler(fault, calls.clone()), telemetry, ticks(), 1);
        assert_eq!(status.state, BacktestState::Completed);
        (calls.load(Ordering::Relaxed), snapshot.orders.len())
    };
    let telemetry = BridgeTelemetry::default();
    let control = run(false, BridgeTelemetry::default());
    assert_eq!(control, (3, 1));
    assert_eq!(run(true, telemetry.clone()), (1, 0));
    let reused = run(false, telemetry.clone());
    eprintln!("native control={control:?} reused={reused:?}");
    assert_eq!(
        telemetry.fault.lock().unwrap().as_deref(),
        Some("earlier native fault")
    );
    assert_eq!(control, reused);
    for first in [false, true] {
        let peer = BridgeTelemetry::default();
        let healthy = BridgeTelemetry {
            fault: peer.fault.clone(),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let mut strategies = vec![native_binding(
            OWNER,
            Handler(false, calls.clone()),
            healthy,
        )];
        strategies.insert(
            usize::from(!first),
            native_binding("BAD-002", Handler(true, Arc::default()), peer),
        );
        let (status, snapshot, _) = native_host_chunked(strategies, ticks(), 1, 1);
        assert_eq!(status.state, BacktestState::Completed);
        assert_eq!(
            (calls.load(Ordering::Relaxed), snapshot.orders.len()),
            control
        );
    }
}

#[test]
fn equal_deadlines_interleave_other_markets_with_the_unsent_batch() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let (mut bridge, driver) = setup(DispatchDelays::new(1, 1), vec![]);
    let ctx = bridge.driver_context();
    price(&ctx, btc);
    price(&ctx, eth);
    let mut driver = driver.borrow_mut();
    let trace = ReleaseTrace::default();
    driver.receipts.borrow_mut().release_trace = Some(trace.clone());
    driver.reserve(
        &ctx,
        10,
        emit(vec![
            buy(ETH, "FIRST"),
            buy(BTC, "SECOND"),
            buy(ETH, "THIRD"),
            buy(BTC, "FOURTH"),
        ]),
    );
    driver.dispatching = driver
        .due(&ctx, btc, 1_000_010, 1_000_010, None)
        .into_iter();
    assert_eq!(driver.dispatching.len(), 2);
    assert_eq!(pending(&ctx), 2);
    let mut refill: Vec<_> = (0..4094).map(|i| single(eth, i)).collect();
    refill.push(buy(ETH, "LAST"));
    driver.reserve(&ctx, 1_000_010, emit(refill));
    assert_overflow(&driver, &ctx);
    assert_eq!(driver.dispatching.len(), 0);
    let trace = trace.lock().unwrap();
    assert_eq!(trace.len(), 4099);
    for (i, &(deadline, sequence, balance)) in trace.iter().enumerate() {
        assert_eq!(sequence, i as u64);
        assert_eq!(deadline, if i < 4 { 1 } else { 2 });
        let remaining = if i == 4098 { 0 } else { 4 - i.min(3) };
        assert_eq!(balance, Decimal::new(99 * remaining as i64, 2));
    }
}

fn list() -> BufferedStrategyCommand {
    let mut orders = Vec::new();
    let mut risk = Vec::new();
    for cid in ["LIST-A", "LIST-B"] {
        let BufferedStrategyCommand::SubmitOrder {
            order, risk: leg, ..
        } = buy(BTC, cid)
        else {
            unreachable!()
        };
        orders.push(order);
        risk.extend(leg);
    }
    BufferedStrategyCommand::SubmitOrderList {
        orders,
        risk,
        position_id: None,
        params: None,
    }
}

struct Bulk {
    gate: RoleGate,
    prefix: bool,
    expire_tail: bool,
    trace: ReleaseTrace,
    telemetry: BridgeTelemetry,
}

impl BacktestStepHandler for Bulk {
    fn step_on_execution(&self, context: &mut Rc<RefCell<ReceiptContext>>) -> bool {
        context.borrow_mut().release_trace = Some(self.trace.clone());
        true
    }
    fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
        if let Some(denial) = input.rejected_commands.first() {
            assert_eq!(denial.error.code, "stale_dependency");
            assert_eq!(denial.client_order_ids, [ClientOrderId::from("EXPIRED")]);
            assert_eq!(
                self.telemetry
                    .pending_unsubmitted_commands
                    .load(Ordering::Relaxed),
                4088
            );
            return emit((0..9).map(|i| buy(ETH, &format!("REFILL-{i}"))).collect());
        }
        let Some(q) = input.quote else {
            return Default::default();
        };
        let leased = |cmd| BufferedStrategyCommand::Leased {
            lease: self
                .gate
                .lease(q.instrument_id, true, q.ts_init.as_u64())
                .unwrap(),
            command: Box::new(cmd),
        };
        match q.ts_init.as_u64() / 1_000_000 {
            58000 => emit(vec![buy(BTC, "TA"), buy(BTC, "TB")]),
            60000 => {
                self.gate.quote(&q);
                let mut cmds = Vec::new();
                if self.prefix {
                    cmds.push(buy(BTC, "PREFIX"));
                }
                cmds.push(leased(buy(BTC, "EXPIRED")));
                emit(cmds)
            }
            60001 => {
                let amend = BufferedStrategyCommand::BatchModify {
                    instrument_id: q.instrument_id,
                    updates: ["TA", "TB"]
                        .map(|cid| {
                            (
                                ClientOrderId::from(cid),
                                None,
                                Some(Price::from("99.50")),
                                None,
                            )
                        })
                        .into(),
                };
                let wrap = |cmd| if self.expire_tail { leased(cmd) } else { cmd };
                emit(vec![wrap(list()), wrap(amend), buy(BTC, "TAIL")])
            }
            64400 => {
                let mut commands = vec![buy(ETH, "OTHER")];
                commands.extend((0..4087).map(|i| single(q.instrument_id, i)));
                emit(commands)
            }
            65000 => panic!("market callback after overflow"),
            _ => Default::default(),
        }
    }
}

#[test]
fn reentrant_overflow_releases_the_whole_unsent_batch_in_deadline_order() {
    let (btc, eth) = (InstrumentId::from(BTC), InstrumentId::from(ETH));
    let decl = StrategyIndicatorSubscriptions {
        roles: serde_json::from_str(
            r#"[
            {"name":"btc","permission":"trade","inputs":["quote"]},
            {"name":"eth","permission":"trade","inputs":["quote"]}
        ]"#,
        )
        .unwrap(),
        ..Default::default()
    };
    let plan = RolePlan::compile(
        &decl,
        &[("btc".to_owned(), btc), ("eth".to_owned(), eth)].into(),
    )
    .unwrap()
    .unwrap();
    for chunk in [1, 3, 5, 7] {
        for (prefix, expire_tail) in [(false, false), (true, false), (false, true), (true, true)] {
            let ticks = vec![
                (btc, 58000),
                (btc, 59001),
                (btc, 60000),
                (btc, 60001),
                (eth, 64400),
                (btc, 65000),
            ];
            let telemetry = BridgeTelemetry::default();
            let trace = ReleaseTrace::default();
            let handler = Bulk {
                gate: RoleGate::new(plan.clone(), vec![]),
                prefix,
                expire_tail,
                trace: trace.clone(),
                telemetry: telemetry.clone(),
            };
            let binding = native_binding(OWNER, handler, telemetry.clone());
            let (status, snapshot, risk) = native_host_chunked(vec![binding], ticks, 1000, chunk);
            let trace = trace.lock().unwrap();
            let mut deadlines = trace.iter().map(|r| r.0).collect::<Vec<_>>();
            deadlines.dedup();
            let balance = risk.status().total_open_notional;
            eprintln!(
                "chunk={chunk} prefix={prefix} expired={expire_tail} host={:?} deadlines={deadlines:?} n={} first={:?} last={:?} final={balance}",
                status.state,
                trace.len(),
                trace.first(),
                trace.last()
            );
            assert_eq!(status.state, BacktestState::Failed, "{status:?}");
            assert!(status.error.unwrap().contains("4096"));
            assert_eq!(
                telemetry
                    .pending_unsubmitted_commands
                    .load(Ordering::Relaxed),
                0
            );
            assert_eq!(snapshot.summary.pending_unsubmitted_commands, 0);
            let live = 2 + usize::from(prefix);
            assert_eq!(snapshot.orders.len(), live);
            for cid in ["TA", "TB", "PREFIX"].into_iter().take(live) {
                assert!(
                    snapshot
                        .orders
                        .iter()
                        .any(|order| order.client_order_id == Some(ClientOrderId::from(cid)))
                );
            }
            assert_eq!(risk.status().open_orders_count, live);
            assert!(snapshot.fills.is_empty());
            let base = Decimal::new(live as i64 * 99, 2);
            assert_eq!(balance, base);
            // The two orders and two amendments free 1.98 and 0.01 respectively.
            // Then the trailing BTC, one ETH and all nine refill orders free 0.99 each.
            assert_eq!(deadlines, [61001, 65400, 66000]);
            assert_eq!(trace.len(), 3 + 4088 + 9);
            let first = 3 + u64::from(prefix);
            for (i, &(deadline, seq, notional)) in trace.iter().enumerate() {
                let (expected, cents) = match i {
                    0 => (61001, 1090),
                    1 => (61001, 1089),
                    2 => (61001, 990),
                    3..=4090 => (65400, 891),
                    _ => (66000, (4099 - i) as i64 * 99),
                };
                assert_eq!(
                    (deadline, seq, notional),
                    (expected, first + i as u64, base + Decimal::new(cents, 2)),
                    "withdrawal {i}"
                );
            }
        }
    }
}
