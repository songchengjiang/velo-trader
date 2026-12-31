use super::*;
use crate::execution::BufferedStrategyCommand;
use nautilus_model::data::BarType;

use nautilus_model::types::{Price, Quantity};
use velo_strategy_step::StepBatch;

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
fn book_differentials_survive_quote_conflation_per_instrument() {
    use nautilus_model::{
        data::{BookOrder, OrderBookDelta},
        enums::{BookAction, OrderSide},
    };
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let mailbox = MarketMailbox::new(vec![btc, eth]);
    for (seq, id) in [(1_u64, btc), (2, eth), (3, btc)] {
        let order = BookOrder {
            side: Some(OrderSide::Buy),
            price: Price::from("100"),
            size: Quantity::from("1"),
            order_id: seq,
        };
        let d = OrderBookDelta::new(id, BookAction::Add, order, 128, seq, seq.into(), seq.into());
        mailbox
            .push_book_deltas(OrderBookDeltas::new(id, vec![d]))
            .unwrap();
        mailbox.push_quote(sample_quote(id, seq));
    }
    let mut batch = StepBatch::default();
    assert!(mailbox.drain_into_batch(&mut batch));
    assert_eq!(batch.quotes.len(), 2);
    assert_eq!(batch.book_deltas.len(), 2);
    assert_eq!(
        batch.book_deltas[0]
            .deltas
            .iter()
            .map(|d| d.sequence)
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
    assert_eq!(batch.book_deltas[1].sequence, 2);
}

#[test]
fn conflated_mailbox_keeps_latest_quote_and_counts_conflations() {
    let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let mailbox = MarketMailbox::new(vec![inst]);
    for i in 1..=1_000u64 {
        let q = QuoteTick::new(
            inst,
            Price::from(format!("{}.0", 50_000 + i).as_str()),
            Price::from(format!("{}.5", 50_000 + i).as_str()),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            (i * 1_000_000).into(),
            (i * 1_000_000).into(),
        );
        mailbox.push_quote(q);
    }
    assert_eq!(mailbox.conflated_quotes.load(Ordering::Relaxed), 999);
    let mut batch = StepBatch::default();
    assert!(mailbox.drain_into_batch(&mut batch));
    assert_eq!(batch.quotes.len(), 1);
    assert_eq!(batch.quotes[0].ts_event.as_u64(), 1_000 * 1_000_000);
    assert_eq!(batch.quotes[0].bid_price, Price::from("51000.0"));
}

#[test]
fn opt_in_quotes_merge_only_adjacent_frames_with_replay_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("boundaries.jsonl");
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let epoch = Arc::new(AtomicU64::new(7));
    let version = Arc::new(AtomicU64::new(42));
    let mut mb =
        MarketMailbox::strict_ordered(vec![btc, eth], epoch.clone(), 7, version.clone(), true);
    let connection = Arc::new(AtomicU64::new(1));
    let market = connection.clone();
    mb.enable_quote_conflation(
        StrategyId::from("VELO-TEST-1"),
        crate::AuditLog::open(&path).unwrap(),
        Some(Arc::new(move || Some(market.load(Ordering::Acquire)))),
    )
    .unwrap();
    assert!(!mb.push_quote(sample_quote(btc, 1)));
    assert!(mb.push_quote(sample_quote(btc, 2)));
    assert!(!mb.push_quote(sample_quote(eth, 3)));
    assert!(!mb.push_quote(sample_quote(btc, 4)));
    assert!(!mb.push_timer(1));
    assert!(!mb.push_quote(sample_quote(btc, 5)));
    version.store(43, Ordering::Release);
    assert!(!mb.push_quote(sample_quote(btc, 6)));
    assert_eq!(mb.seal_pending(), 6);
    assert!(!mb.push_quote(sample_quote(btc, 7)));
    let clear = nautilus_model::data::OrderBookDelta::clear(btc, 4, 8.into(), 8.into());
    assert!(
        !mb.push_book_deltas(OrderBookDeltas::new(btc, vec![clear]))
            .unwrap()
    );
    assert!(!mb.push_quote(sample_quote(btc, 9)));
    connection.store(2, Ordering::Release);
    assert!(!mb.push_quote(sample_quote(btc, 10)));
    assert_eq!(mb.depth(), 10);
    let mut frame = StepBatch::default();
    let mut ticks = Vec::new();
    while mb.drain_into_batch(&mut frame) {
        if let Some(q) = frame.quotes.first() {
            ticks.push(q.ts_event.as_u64());
        }
    }
    assert_eq!(ticks, [2, 3, 4, 5, 6, 7, 9, 10]);
    assert_eq!(mb.conflated_quotes.load(Ordering::Acquire), 1);
    drop(mb);
    let line = std::fs::read_to_string(path).unwrap();
    let boundary: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(boundary["event"], "quote_conflated");
    assert_eq!(boundary["from_seq"], 1);
    assert_eq!(boundary["to_seq"], 2);
    assert_eq!(boundary["state_version"], 42);
    assert_eq!(epoch.load(Ordering::Acquire), 7);
}

#[test]
fn internal_market_data_does_not_wake_a_bar_only_worker() {
    use nautilus_model::{data::OrderBookDelta, enums::AggressorSide, identifiers::TradeId};
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let minute = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
    let plan = BridgeSubscriptions::single(id, false, false, false, vec![minute]).plan(|_, _| {
        MarketInputs {
            quotes: true,
            trades: true,
            book_deltas: true,
        }
    });
    let mailbox = MarketMailbox::new(vec![id]);
    let telemetry = BridgeTelemetry::default();
    let mut bridge = VeloStrategyBridge::new(
        StrategyId::from("VELO-TEST-1"),
        plan,
        MailboxDriver::new(mailbox.clone()),
        VeloRiskGuard::in_memory(),
        telemetry.clone(),
    );
    let clear = OrderBookDelta::clear(id, 1, 10.into(), 10.into());
    bridge
        .on_book_deltas(&OrderBookDeltas::new(id, vec![clear]))
        .unwrap();
    bridge.on_quote(&sample_quote(id, 10)).unwrap();
    bridge
        .on_trade(&TradeTick::new(
            id,
            Price::from("101.0"),
            Quantity::from("1.0"),
            AggressorSide::Buy,
            TradeId::from("1"),
            10.into(),
            10.into(),
        ))
        .unwrap();
    assert_eq!(telemetry.book_deltas_seen.load(Ordering::Relaxed), 1);
    assert_eq!(telemetry.quotes_seen.load(Ordering::Relaxed), 1);
    assert_eq!(telemetry.trades_seen.load(Ordering::Relaxed), 1);
    let mut batch = StepBatch::default();
    assert!(!mailbox.drain_into_batch(&mut batch));
    bridge.on_bar(&sample_bar(minute, 11)).unwrap();
    assert!(mailbox.drain_into_batch(&mut batch));
    assert_eq!(batch.bars.len(), 1);
}

#[test]
fn strict_quote_overflow_revokes_and_counts_a_drop_not_a_merge() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let epoch = Arc::new(AtomicU64::new(7));
    let mut mb = MarketMailbox::strict_ordered(vec![id], epoch.clone(), 7, Arc::default(), false);
    let sid = StrategyId::from("VELO-TEST-1");
    mb.enable_quote_conflation(sid, crate::AuditLog::noop(), None)
        .unwrap();
    let telemetry = BridgeTelemetry::default();
    let mut bridge = VeloStrategyBridge::new(
        sid,
        BridgeSubscriptions::single(id, true, false, false, vec![]).with_quote_depth(),
        MailboxDriver::new(mb),
        VeloRiskGuard::in_memory(),
        telemetry.clone(),
    );
    for n in 1..=4097 {
        bridge.on_quote(&sample_quote(id, n)).unwrap();
    }
    assert_eq!(epoch.load(Ordering::Acquire), 8);
    assert_eq!(telemetry.market_events_dropped.load(Ordering::Acquire), 1);
    assert_eq!(telemetry.conflated_quotes.load(Ordering::Acquire), 0);
}

#[test]
fn mailbox_isolates_bars_from_quote_bursts_and_counts_bar_drops() {
    let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let bar_type = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
    let mailbox = MarketMailbox::with_capacities(vec![inst], 8, 3);
    let telemetry = BridgeTelemetry::default();

    let mut bridge = VeloStrategyBridge::new(
        StrategyId::from("VELO-STRAT-TEST-1"),
        BridgeSubscriptions::single(inst, true, false, false, vec![bar_type]).with_quote_depth(),
        MailboxDriver::new(Arc::clone(&mailbox)),
        VeloRiskGuard::in_memory(),
        telemetry.clone(),
    );

    for i in 0..6u64 {
        bridge.on_quote(&sample_quote(inst, i + 1)).unwrap();
    }
    assert_eq!(telemetry.quotes_seen.load(Ordering::Relaxed), 6);
    assert_eq!(telemetry.conflated_quotes.load(Ordering::Relaxed), 5);
    assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 0);

    for i in 0..5u64 {
        bridge
            .on_bar(&sample_bar(bar_type, (i + 1) * 60_000_000_000))
            .unwrap();
    }
    assert_eq!(telemetry.bars_seen.load(Ordering::Relaxed), 5);
    assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 2);
    assert_eq!(telemetry.market_events_dropped.load(Ordering::Relaxed), 2);

    let mut batch = StepBatch::default();
    assert!(mailbox.drain_into_batch(&mut batch));
    assert_eq!(batch.quotes.len(), 1);
    assert_eq!(batch.quotes[0].ts_event.as_u64(), 6);
    assert_eq!(batch.bars.len(), 3);
    for (i, bar) in batch.bars.iter().enumerate() {
        assert_eq!(bar.ts_event.as_u64(), (i as u64 + 1) * 60_000_000_000);
    }
}

#[test]
fn schedule_can_consume_a_frame_before_event_delivery() {
    use std::{cell::RefCell, rc::Rc};
    struct Probe(Rc<RefCell<Vec<&'static str>>>);
    impl crate::execution::OrderSchedule for Probe {
        fn start(&mut self, _: &DriverContext<'_>) {}
        fn stop(&mut self, _: &DriverContext<'_>) -> Vec<BufferedStrategyCommand> {
            Vec::new()
        }
        fn release(&mut self, _: &VeloRiskGuard) {
            self.0.borrow_mut().push("release");
        }
        fn prepare(
            &mut self,
            _: &DriverContext<'_>,
            event: MarketEvent<'_>,
        ) -> anyhow::Result<MarketPreparation> {
            let MarketEvent::Quote(q, mask) = event else {
                panic!("unexpected source")
            };
            assert!(mask.quotes);
            self.0.borrow_mut().push("prepare");
            Ok(if q.ts_init.as_u64() == 1 {
                MarketPreparation::Consumed
            } else {
                MarketPreparation::Deliver(Vec::new())
            })
        }
    }
    impl crate::execution::StrategyEventSink for Probe {
        fn on_market(
            &mut self,
            ctx: &DriverContext<'_>,
            event: MarketEvent<'_>,
        ) -> anyhow::Result<()> {
            assert_eq!(ctx.telemetry.quotes_seen.load(Ordering::Relaxed), 1);
            assert!(matches!(event,MarketEvent::Quote(q,_) if q.ts_init.as_u64() == 2));
            self.0.borrow_mut().push("deliver");
            Ok(())
        }
        fn on_execution(&mut self, _: &DriverContext<'_>, _: ExecutionNotice) {
            panic!("unexpected execution");
        }
    }
    let trace = Rc::new(RefCell::new(Vec::new()));
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let other = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let mut bridge = VeloStrategyBridge::new(
        StrategyId::from("VELO-PROBE-1"),
        BridgeSubscriptions::single(id, true, false, false, vec![])
            .plan(|_, _| MarketInputs::default()),
        StrategyBinding::scheduled(Probe(trace.clone()), Probe(trace.clone())),
        VeloRiskGuard::in_memory(),
        BridgeTelemetry::default(),
    );
    bridge.on_quote(&sample_quote(other, 1)).unwrap();
    bridge.on_quote(&sample_quote(id, 1)).unwrap();
    bridge.on_quote(&sample_quote(id, 2)).unwrap();
    drop(bridge);
    assert_eq!(
        &*trace.borrow(),
        &["prepare", "prepare", "deliver", "release"]
    );
}

#[test]
fn split_cancellations_recheck_the_original_lease_on_each_dispatch() {
    use crate::role_gate::RoleGate;
    use velo_command::strategy::StrategyIndicatorSubscriptions;
    use velo_strategy_step::RolePlan;

    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let decl = StrategyIndicatorSubscriptions {
        roles: serde_json::from_str(
            r#"[
            {"name":"first","permission":"trade","inputs":["quote"]},
            {"name":"second","permission":"trade","inputs":["quote"]}
        ]"#,
        )
        .unwrap(),
        ..Default::default()
    };
    let bindings = [("first".to_owned(), btc), ("second".to_owned(), eth)].into();
    let roles = RolePlan::compile(&decl, &bindings).unwrap().unwrap();
    let gate = RoleGate::new(roles, vec![]);
    let mut bridge = VeloStrategyBridge::new(
        StrategyId::from("VELO-CANCEL-1"),
        gate.bridge_subscriptions(false, None)
            .plan(|_, _| MarketInputs::default()),
        MailboxDriver::new(MarketMailbox::new(vec![btc, eth])),
        VeloRiskGuard::in_memory(),
        BridgeTelemetry::default(),
    );
    let ctx = bridge.driver_context();
    let command = BufferedStrategyCommand::Leased {
        lease: gate.lease(btc, false, 1).unwrap(),
        command: Box::new(BufferedStrategyCommand::CancelAllOwnedOrders),
    };
    assert_eq!(command.target_instrument(btc), None);
    let admitted = ctx
        .admit(command, |_, _| panic!("cancel needs no price"))
        .unwrap();
    let first = admitted.cancel_for(btc).unwrap().ready(2);
    let second = admitted.cancel_for(eth).unwrap().ready(3);
    assert!(matches!(
        first.into_dispatch(ctx.risk_gate, btc).unwrap(),
        Some(BufferedStrategyCommand::CancelAllOrders { instrument_id }) if instrument_id == btc
    ));
    gate.position_changed(btc);
    assert!(second.into_dispatch(ctx.risk_gate, btc).unwrap().is_none());
}
