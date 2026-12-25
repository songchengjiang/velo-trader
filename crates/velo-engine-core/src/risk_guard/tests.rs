use super::*;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::types::Quantity;
use nautilus_model::{
    data::MarkPriceUpdate, enums::TimeInForce, identifiers::TradeId, position::Position,
};
use std::sync::atomic::{AtomicBool, Ordering};
use velo_storage::StrategyRiskLimit;

#[derive(Debug, Default)]
struct MockGate {
    open: AtomicBool,
}
impl OpeningGate for MockGate {
    fn close(&self) {
        self.open.store(false, Ordering::SeqCst);
    }
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
    }
}

fn prop(
    cid: &str,
    inst: &str,
    sid: Option<&str>,
    side: OrderSide,
    px: &str,
    qty: &str,
    reduce_only: bool,
) -> ProposedRiskOrder {
    let price = Price::from(px);
    let quantity = Decimal::from_str_exact(qty).unwrap();
    ProposedRiskOrder {
        client_order_id: ClientOrderId::from(cid),
        instrument_id: InstrumentId::from(inst),
        strategy_id: sid.map(StrategyId::from),
        side,
        price,
        quantity,
        reduce_only,
        notional: Some(quantity * price.as_decimal()),
        is_resting_limit: true,
    }
}

#[test]
fn restart_restores_daily_limit_and_latch_but_requires_current_account() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let store = Arc::new(RiskConfigStore::new(&path));
    std::fs::write(
        &path,
        r#"{"max_daily_loss":"10","day_start_equity":"200","peak_equity":"300","day_utc_index":1}"#,
    )
    .unwrap();
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_update(100.into());
    assert_eq!(gate.status().peak_equity, Some(100.into()));
    gate.on_equity_update(89.into());
    assert!(gate.is_paused());
    gate.configure(
        RiskLimitUpdate {
            max_open_orders: Some(3),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    assert!(gate.is_paused());
    assert!(!std::fs::read_to_string(&path).unwrap().contains("equity"));
    gate.flush_risk_state().unwrap();
    drop(gate);
    let reopened = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    assert!(reopened.is_paused());
    assert_eq!(reopened.status().current_equity, None);
    assert!(reopened.reset_drawdown_watermarks().is_err());
    assert!(reopened.set_paused(false, None).is_err());
    reopened.on_equity_update(89.into());
    assert!(reopened.is_paused());
    assert_eq!(reopened.status().day_start_equity, Some(100.into()));
    assert_eq!(reopened.status().max_open_orders, Some(3));
    assert!(reopened.set_paused(false, None).is_err());
    reopened.reset_drawdown_watermarks().unwrap();
    assert!(reopened.is_paused());
    reopened.set_paused(false, None).unwrap();
    reopened.flush_risk_state().unwrap();
    drop(reopened);
    let gate = VeloRiskGuard::with_store(store, None).unwrap();
    assert!(!gate.is_paused());
    gate.on_equity_update(79.into());
    assert!(gate.is_paused());
}

#[test]
fn reset_watermarks_persists_separately_and_simulation_never_writes_live_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("risk.json");
    let store = Arc::new(RiskConfigStore::new(&path));
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_update(100.into());
    gate.on_equity_update(94.into());
    let status = gate.reset_drawdown_watermarks().unwrap();
    assert_eq!(status.day_start_equity, Some(94.into()));
    assert_eq!(status.peak_equity, Some(94.into()));
    gate.begin_simulation(9000.into(), 1);
    gate.on_equity_at(10_000.into(), 5);
    gate.set_paused(true, None).unwrap();
    drop(gate);
    assert!(!path.exists());
    let gate = VeloRiskGuard::with_store(store, None).unwrap();
    assert_eq!(gate.status().day_start_equity, Some(94.into()));
    assert_eq!(gate.status().peak_equity, Some(94.into()));
    assert!(!gate.is_paused());
}

#[test]
fn restart_checks_fresh_equity_and_keeps_peak_across_utc_midnight() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    store
        .save(&PersistedRiskConfig {
            max_daily_loss: Some(5.into()),
            max_drawdown_pct: Some(20.into()),
            ..Default::default()
        })
        .unwrap();
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_at(90.into(), 86_400_001);
    gate.on_equity_at(100.into(), 86_400_002);
    gate.set_paused_in_memory(true, None);
    gate.flush_risk_state().unwrap();
    drop(gate);
    let gate = VeloRiskGuard::with_store(store, None).unwrap();
    let opening_gate = Arc::new(MockGate::default());
    gate.register_opening_gate(opening_gate.clone());
    assert!(!gate.is_paused());
    let mut order = prop(
        "opening",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "5",
        "1",
        false,
    );
    gate.on_equity_at(800.into(), 1);
    gate.on_equity_at(800.into(), 86_400_001);
    assert_eq!(gate.status().current_equity, None);
    assert_eq!(
        gate.admit(std::slice::from_ref(&order)).unwrap_err().code,
        "recovery_in_progress"
    );
    assert!(!opening_gate.open.load(Ordering::Acquire));
    order.reduce_only = true;
    gate.admit(&[order]).unwrap();
    gate.on_equity_at(84.into(), 2 * 86_400_000);
    // Restart has no previous current equity. Keep the peak, but initialize
    // the new day from the first verified balance after downtime.
    assert!(!gate.is_paused());
    assert_eq!(gate.status().day_start_equity, Some(84.into()));
    assert_eq!(gate.status().peak_equity, Some(100.into()));
    assert!(opening_gate.open.load(Ordering::Acquire));
    gate.on_equity_at(80.into(), 2 * 86_400_000 + 1);
    assert!(gate.is_paused());
    assert!(!opening_gate.open.load(Ordering::Acquire));
}

#[test]
fn checkpoint_failure_closes_openings_and_unclean_restart_requires_acknowledgement() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    let opening_gate = Arc::new(MockGate::default());
    gate.register_opening_gate(opening_gate.clone());
    gate.on_equity_update(100.into());
    gate.sync_checkpoint().unwrap();
    let file = store.checkpoint_path();
    let previous = std::fs::read(&file).unwrap();
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();
    gate.on_equity_update(110.into());
    assert!(gate.sync_checkpoint().is_err());
    assert!(gate.is_paused());
    assert!(!opening_gate.open.load(Ordering::Acquire));
    assert!(gate.set_paused(false, None).is_err());
    assert!(gate.flush_risk_state().is_err());
    drop(gate);
    std::fs::remove_dir(&file).unwrap();
    std::fs::write(&file, previous).unwrap();
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    assert!(gate.is_paused());
    gate.on_equity_update(104.into());
    gate.set_paused(false, None).unwrap();
    assert!(!gate.is_paused());
    gate.flush_risk_state().unwrap();
    assert!(store.load_checkpoint().unwrap().unwrap().clean_shutdown);
    std::fs::write(&file, b"{}").unwrap();
    assert!(VeloRiskGuard::with_store(store, None).is_err());
}

fn test_book(id: InstrumentId, bid: &str, ask: &str) -> OrderBookFreshness {
    OrderBookFreshness::healthy(
        Some(QuoteTick::new(
            id,
            Price::from(bid),
            Price::from(ask),
            Quantity::from("1"),
            Quantity::from("1"),
            UnixNanos::from(100),
            UnixNanos::from(100),
        )),
        100,
    )
}

#[test]
fn liquidation_buffer_checks_the_entire_account_and_only_blocks_new_risk() {
    let gate = VeloRiskGuard::in_memory();
    let long = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let short = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let buy = |cid| {
        prop(
            cid,
            "SOL-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "5",
            "2",
            false,
        )
    };
    gate.sync_from_snapshot(
        &[
            (long, 1.into(), 100.into()),
            (short, (-1).into(), 100.into()),
        ],
        &[],
    );
    let existing = buy("existing").client_order_id;
    gate.admit(&[buy("existing")]).unwrap();
    let epoch = gate.dispatch_epoch();
    let mut config = RiskLimitUpdate {
        min_liquidation_buffer_bps: Some(500),
        strategy: Some("STRAT-1".into()),
        ..Default::default()
    };
    assert!(gate.configure(config.clone(), None).is_err());
    config.strategy = None;
    gate.configure(config, None).unwrap();
    assert_eq!(gate.status().min_liquidation_buffer_bps, Some(500));
    assert_eq!(
        gate.admit(&[buy("missing")]).unwrap_err().code,
        "liquidation_price_unavailable"
    );
    gate.set_liquidation_prices(HashMap::from([(long, 95.into()), (short, 105.into())]));
    assert!(!gate.can_dispatch(&existing, epoch));
    let epoch = gate.dispatch_epoch();
    assert!(gate.can_dispatch(&existing, epoch));
    gate.on_mark(short, 101.into(), 20);
    assert!(!gate.can_dispatch(&existing, epoch));
    gate.on_mark(short, 100.into(), 10);
    gate.on_quote(&test_book(short, "98", "100").quote.unwrap());
    assert_eq!(
        gate.admit(&[buy("short")]).unwrap_err().code,
        "liquidation_buffer_breached"
    );
    gate.update_liquidation_snapshot(
        HashMap::from([(short, 107.into())]),
        HashMap::from([(short, 101.into())]),
        21,
    );
    assert!(!gate.can_dispatch(&existing, epoch));
    assert!(gate.can_dispatch(&existing, gate.dispatch_epoch()));
    gate.on_mark(long, 94.into(), 500);
    assert_eq!(
        gate.admit_amend(&existing, None, Some(3.into()), None)
            .unwrap_err()
            .code,
        "liquidation_buffer_breached"
    );
    gate.admit_amend(&existing, None, Some(1.into()), None)
        .unwrap();
    gate.admit_cancel(1).unwrap();
    let mut exit = buy("exit");
    exit.reduce_only = true;
    gate.admit(&[exit]).unwrap();
    gate.on_mark(long, 100.into(), 501);
    assert!(!gate.can_dispatch(&existing, epoch));
    assert!(gate.can_dispatch(&existing, gate.dispatch_epoch()));
    gate.update_liquidation_snapshot(
        HashMap::from([(long, Decimal::ZERO)]),
        HashMap::from([(long, 100.into())]),
        502,
    );
    assert!(!gate.can_dispatch(&existing, epoch));
    gate.set_liquidation_prices(HashMap::from([(long, 95.into())]));
    assert!(!gate.can_dispatch(&existing, epoch));
    gate.update_liquidation_snapshot(
        HashMap::from([(short, 107.into())]),
        HashMap::from([(short, 101.into())]),
        503,
    );
    gate.admit(&[buy("safe")]).unwrap();
    gate.on_order_filled(
        &ClientOrderId::from("fill"),
        long,
        OrderSide::Buy,
        1.into(),
        100.into(),
        true,
    );
    assert_eq!(
        gate.admit(&[buy("resized")]).unwrap_err().code,
        "liquidation_price_unavailable"
    );
    gate.clear_limits(None).unwrap();
    gate.admit(&[buy("disabled")]).unwrap();
}

#[test]
fn live_liquidation_updates_fence_old_leases_and_expire_without_a_quote() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        min_liquidation_buffer_bps: Some(500),
        ..Default::default()
    })
    .unwrap();
    let opening = Arc::new(MockGate::default());
    gate.register_opening_gate(opening.clone());
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let now = nautilus_core::time::get_atomic_clock_realtime()
        .get_time_ns()
        .as_u64();
    let open = prop(
        "queued",
        "ETH-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "20",
        "1",
        false,
    );
    gate.sync_from_snapshot(&[(id, 1.into(), 100.into())], &[]);
    assert!(!opening.open.load(Ordering::Acquire));
    let snapshot = |price: i64, mark: i64, ts| {
        gate.update_liquidation_snapshot(
            HashMap::from([(id, price.into())]),
            HashMap::from([(id, mark.into())]),
            ts,
        );
    };
    snapshot(90, 100, now - 4);
    assert!(opening.open.load(Ordering::Acquire));
    gate.admit(std::slice::from_ref(&open)).unwrap();
    let epoch = gate.dispatch_epoch();
    snapshot(90, 93, now - 3);
    assert!(!opening.open.load(Ordering::Acquire));
    snapshot(80, 100, now - 4);
    snapshot(80, 100, 0);
    assert!(!opening.open.load(Ordering::Acquire));
    snapshot(90, 100, now - 2);
    assert!(opening.open.load(Ordering::Acquire));
    assert!(!gate.can_dispatch(&open.client_order_id, epoch));
    gate.on_mark(id, 92.into(), now - 1);
    assert!(!opening.open.load(Ordering::Acquire));
    gate.on_mark(id, 100.into(), now);
    assert!(opening.open.load(Ordering::Acquire));
    // Simulate a silent feed by expiring the budget before the next watchdog tick.
    gate.set_price_freshness_budget(Some(Duration::from_millis(5)));
    std::thread::sleep(Duration::from_millis(8));
    gate.refresh_liquidation_freshness();
    assert!(!opening.open.load(Ordering::Acquire));
    assert_eq!(
        gate.admit(&[open]).unwrap_err().code,
        "liquidation_mark_stale"
    );
    gate.admit_cancel(1).unwrap();
    gate.set_price_freshness_budget(Some(DEFAULT_QUOTE_FRESHNESS_BUDGET));
    assert!(opening.open.load(Ordering::Acquire));
    gate.on_order_filled(
        &ClientOrderId::from("resize"),
        id,
        OrderSide::Buy,
        1.into(),
        100.into(),
        true,
    );
    assert!(!opening.open.load(Ordering::Acquire));
    gate.clear_limits(None).unwrap();
    assert!(opening.open.load(Ordering::Acquire));
}

#[test]
fn missing_mark_cannot_be_replaced_by_a_quote_or_entry_price() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        min_liquidation_buffer_bps: Some(100),
        ..Default::default()
    })
    .unwrap();
    let long = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let open = prop(
        "new",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "5",
        "1",
        false,
    );
    gate.on_order_filled(
        &ClientOrderId::from("fill"),
        long,
        OrderSide::Buy,
        1.into(),
        100.into(),
        true,
    );
    gate.set_liquidation_prices(HashMap::from([(long, 90.into())]));
    gate.on_quote(&test_book(long, "99", "101").quote.unwrap());
    assert_eq!(
        gate.admit(std::slice::from_ref(&open)).unwrap_err().code,
        "liquidation_price_unavailable"
    );
    gate.on_mark(long, 100.into(), 101);
    gate.admit(&[open]).unwrap();
}

#[test]
fn strategy_rejection_streak_is_idempotent_persistent_and_manually_resettable() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_update(100.into());
    let mut update = RiskLimitUpdate {
        max_consecutive_rejections: Some(2),
        ..Default::default()
    };
    assert!(gate.configure(update.clone(), None).is_err());
    update.strategy = Some("STRAT-1".into());
    gate.configure(update, None).unwrap();
    let buy = |cid| {
        prop(
            cid,
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Buy,
            "10",
            "1",
            false,
        )
    };
    let admit = |cid| {
        let order = buy(cid);
        let id = order.client_order_id;
        gate.admit(&[order]).unwrap();
        id
    };
    let first = admit("first");
    gate.on_order_rejected(&first);
    gate.on_order_rejected(&first);
    assert_eq!(
        gate.status().per_strategy["STRAT-1"].consecutive_rejections,
        1
    );
    let accepted = admit("ack");
    gate.on_order_accepted(&accepted);
    assert_eq!(
        gate.status().per_strategy["STRAT-1"].consecutive_rejections,
        0
    );
    gate.on_order_denied(&admit("denied"));
    gate.on_order_accepted(&accepted);
    gate.on_order_rejected(&admit("rejected"));
    assert!(!gate.is_paused());
    assert!(gate.status().per_strategy["STRAT-1"].paused);
    assert_eq!(
        gate.admit(&[buy("blocked")]).unwrap_err().code,
        "strategy_halted"
    );
    assert!(!gate.can_dispatch(&accepted, gate.dispatch_epoch()));
    assert_eq!(
        gate.admit_amend(&accepted, None, Some(2.into()), None)
            .unwrap_err()
            .code,
        "strategy_halted"
    );
    let mut exit = buy("exit");
    exit.reduce_only = true;
    gate.admit(&[exit]).unwrap();
    let mut sibling = buy("sibling");
    sibling.strategy_id = Some(StrategyId::from("STRAT-2"));
    gate.admit(&[sibling]).unwrap();
    gate.flush_risk_state().unwrap();
    drop(gate);
    let gate = VeloRiskGuard::with_store(store, None).unwrap();
    gate.on_equity_update(101.into());
    assert!(gate.status().per_strategy["STRAT-1"].paused);
    let status = gate.set_strategy_paused("STRAT-1", false).unwrap();
    assert!(!status.per_strategy["STRAT-1"].paused);
    assert_eq!(status.per_strategy["STRAT-1"].consecutive_rejections, 0);
    gate.admit(&[buy("resumed")]).unwrap();
}

#[test]
fn strategy_loss_marks_only_its_positions_and_rolls_at_utc_midnight() {
    let gate = VeloRiskGuard::in_memory();
    let update = |limit: i64| RiskLimitUpdate {
        strategy: Some("STRAT-1".into()),
        max_daily_loss: Some(limit.into()),
        ..Default::default()
    };
    assert!(gate.configure(update(0), None).is_err());
    gate.configure(update(10), None).unwrap();
    assert!(gate.has_exposure_limits());
    gate.begin_simulation(1_000.into(), 0);
    let entry = prop(
        "long",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-1"),
        OrderSide::Buy,
        "100",
        "2",
        false,
    );
    gate.admit(std::slice::from_ref(&entry)).unwrap();
    gate.on_order_filled(
        &entry.client_order_id,
        entry.instrument_id,
        entry.side,
        2.into(),
        100.into(),
        true,
    );
    gate.on_mark(entry.instrument_id, 95.into(), 1_000_000);
    let status = gate.status();
    assert!(!status.paused);
    assert_eq!(status.per_strategy["STRAT-1"].daily_pnl, Decimal::from(-10));
    assert!(status.per_strategy["STRAT-1"].paused);
    assert!(gate.set_strategy_paused("STRAT-1", false).is_err());
    gate.on_equity_at(990.into(), 86_400_001);
    assert!(gate.status().per_strategy["STRAT-1"].paused);
    let status = gate.set_strategy_paused("STRAT-1", false).unwrap();
    assert_eq!(status.per_strategy["STRAT-1"].daily_pnl, Decimal::ZERO);
    assert!(!status.per_strategy["STRAT-1"].paused);
    gate.begin_simulation(1_000.into(), 0);
    assert!(!gate.status().per_strategy["STRAT-1"].paused);
}

#[test]
fn supplied_notional_cannot_lower_the_admission_or_reservation_floor() {
    let mut order = prop(
        "M",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Sell,
        "50000",
        "0.01",
        false,
    );
    order.is_resting_limit = false;
    for (reported, expected) in [
        (None, Decimal::from(500)),
        (Some(Decimal::new(49750, 2)), Decimal::from(500)),
        (Some(Decimal::new(50250, 2)), Decimal::new(50250, 2)),
    ] {
        order.notional = reported;
        let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
            max_order_notional: Some(expected - Decimal::new(1, 2)),
            ..Default::default()
        })
        .unwrap();
        let orders = std::slice::from_ref(&order);
        assert_eq!(gate.admit(orders).unwrap_err().code, "risk_order_limit");
        assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
        let gate = VeloRiskGuard::in_memory();
        gate.admit(orders).unwrap();
        assert_eq!(gate.status().total_open_notional, expected);
    }
    order.quantity = -order.quantity;
    order.notional = Some(Decimal::ZERO);
    assert_eq!(effective_notional(&order), Decimal::from(500));
}

#[test]
fn resting_exits_check_both_submission_orders_within_and_across_batches() {
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    let sid = Some("STRAT-1");
    for long in [true, false] {
        let bid = prop("B", inst, sid, OrderSide::Buy, "50001", "1", !long);
        for (ask_px, crosses) in [("50001", true), ("50000.5", true), ("50001.5", false)] {
            let ask = prop("A", inst, sid, OrderSide::Sell, ask_px, "1", long);
            for [first, second] in [[&bid, &ask], [&ask, &bid]] {
                let check = |result: Result<(), CommandError>| {
                    if crosses {
                        assert_eq!(result.unwrap_err().code, "self_trade_prevented");
                    } else {
                        result.unwrap();
                    }
                };
                let gate = VeloRiskGuard::in_memory();
                check(gate.admit(&[first.clone(), second.clone()]));
                assert_eq!(gate.status().open_orders_count, usize::from(!crosses));
                if crosses {
                    assert!(
                        gate.close_reservations(bid.instrument_id, first.side)
                            .is_empty()
                    );
                    assert!(
                        gate.close_reservations(bid.instrument_id, second.side)
                            .is_empty()
                    );
                }

                for batch in [false, true] {
                    let gate = VeloRiskGuard::in_memory();
                    let submit = |leg: &ProposedRiskOrder, other_id| {
                        if batch {
                            let other = prop(
                                other_id,
                                "ETH-USD-PERP.HYPERLIQUID",
                                sid,
                                OrderSide::Buy,
                                "100",
                                "1",
                                false,
                            );
                            gate.admit(&[other, leg.clone()])
                        } else {
                            gate.admit(std::slice::from_ref(leg))
                        }
                    };
                    submit(first, "E1").unwrap();
                    let before = gate.status().total_open_notional;
                    check(submit(second, "E2"));
                    if crosses {
                        assert_eq!(gate.status().total_open_notional, before);
                    }
                }
            }
        }
    }
}

#[test]
fn amending_either_side_of_a_resting_exit_pair_cannot_cross() {
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    for long in [true, false] {
        let gate = VeloRiskGuard::in_memory();
        let bid = prop("B", inst, None, OrderSide::Buy, "50001", "1", !long);
        let ask = prop("A", inst, None, OrderSide::Sell, "50001.5", "1", long);
        let (b, a) = (bid.client_order_id, ask.client_order_id);
        gate.admit(&[bid, ask]).unwrap();
        for (cid, px) in [(b, "50001.5"), (b, "50002"), (a, "50001"), (a, "50000")] {
            let err = gate
                .admit_amend(&cid, Some(Price::from(px)), None, None)
                .unwrap_err();
            assert_eq!(err.code, "self_trade_prevented");
        }
        let mut changes = [
            (b, Some(Price::from("50001.3")), None),
            (a, Some(Price::from("50001.2")), None),
        ];
        for _ in 0..2 {
            assert_eq!(
                gate.admit_batch_amend(&changes, None).unwrap_err().code,
                "self_trade_prevented"
            );
            changes.reverse();
        }
        // Until the venue confirms a retreat, the original bid still protects the book.
        gate.admit_amend(&b, Some(Price::from("50000")), None, None)
            .unwrap();
        assert_eq!(
            gate.admit_amend(&a, Some(Price::from("50001")), None, None)
                .unwrap_err()
                .code,
            "self_trade_prevented"
        );
        gate.reject_amend(&b, None);
        gate.admit_amend(&a, Some(Price::from("50001.1")), None, None)
            .unwrap();
    }
}

#[test]
fn reduce_only_amend_refreshes_resting_ask() {
    let gate = VeloRiskGuard::in_memory();
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    let buy = |cid, price| {
        prop(
            cid,
            inst,
            Some("STRAT-1"),
            OrderSide::Buy,
            price,
            "1",
            false,
        )
    };
    let entry = buy("A", "99");
    gate.admit(std::slice::from_ref(&entry)).unwrap();
    gate.on_order_filled(
        &entry.client_order_id,
        entry.instrument_id,
        entry.side,
        1.into(),
        99.into(),
        true,
    );
    let ask = prop(
        "EXIT",
        inst,
        Some("STRAT-1"),
        OrderSide::Sell,
        "105",
        "1",
        true,
    );
    let cid = ask.client_order_id;
    gate.admit(&[ask]).unwrap();
    assert_eq!(
        gate.admit(&[buy("B", "105")]).unwrap_err().code,
        "self_trade_prevented"
    );
    let amended = Some(Price::from("101"));
    let command = UUID4::new();
    gate.admit_amend(&cid, amended, None, None).unwrap();
    gate.bind_amend(&cid, command);
    gate.on_order_updated(&cid, Some(command), amended, Some(1.into()));
    let result = gate.admit(&[buy("C", "102")]);
    assert!(
        matches!(result,Err(ref e) if e.code == "self_trade_prevented"),
        "buy 102 against updated ask 101: {result:?}"
    );
}

#[test]
fn account_exposure_reflects_current_price() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_account_exposure: Some(35.into()),
        ..Default::default()
    })
    .unwrap();
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    let buy = |cid, price| {
        prop(
            cid,
            inst,
            Some("STRAT-1"),
            OrderSide::Buy,
            price,
            "1",
            false,
        )
    };
    let entry = buy("A", "10");
    gate.admit(std::slice::from_ref(&entry)).unwrap();
    gate.on_order_filled(
        &entry.client_order_id,
        entry.instrument_id,
        entry.side,
        1.into(),
        10.into(),
        true,
    );
    let check = OpeningPriceCheck {
        instrument_id: entry.instrument_id,
        side: entry.side,
        quantity: 1.into(),
        worst_exec_price: 20.into(),
        reduce_only: false,
    };
    let book = test_book(entry.instrument_id, "19.99", "20.01");
    let result = gate.admit_with_price_guard(&[buy("B", "20")], &[check], Some(&book), 1);
    assert!(
        result.is_err(),
        "position 1 at midpoint 20 + new bid 20 vs limit 35, recorded exposure {}",
        gate.inner.lock().unwrap().ledger.account_exposure()
    );
}

#[test]
fn amend_omitted_quantity_must_cover_cached_quantity() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_account_exposure: Some(100.into()),
        ..Default::default()
    })
    .unwrap();
    let a = prop(
        "A",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-1"),
        OrderSide::Buy,
        "10",
        "10",
        false,
    );
    let cid = a.client_order_id;
    let book = test_book(a.instrument_id, "10.99", "11.01");
    gate.admit(&[a]).unwrap();
    gate.admit_amend(&cid, None, Some(5.into()), Some(&book))
        .unwrap();
    gate.bind_amend(&cid, UUID4::new());
    // No update yet. The adapter fills omitted quantity from the cached order (10).
    let result = gate.admit_amend(&cid, Some(Price::from("11")), None, Some(&book));
    assert!(
        result.is_err(),
        "cached quantity * price = 110, gate reserved {}",
        gate.inner.lock().unwrap().ledger.account_exposure()
    );
}

#[test]
fn replay_restart_earlier_day_enforces_daily_loss() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_daily_loss: Some(10.into()),
        ..Default::default()
    })
    .unwrap();
    gate.begin_simulation(100.into(), 3 * 86_400_000);
    gate.on_equity_at(80.into(), 3 * 86_400_000 + 1);
    assert!(gate.is_paused());
    gate.sync_from_snapshot(&[], &[]);
    let next = gate.clone();
    next.begin_simulation(100.into(), 86_400_000);
    assert!(!next.is_paused());
    next.sync_from_snapshot(&[], &[]);
    next.on_equity_at(85.into(), 86_400_001);
    assert!(
        next.is_paused(),
        "current equity = {:?}, expected 85",
        next.status().current_equity
    );
}

#[test]
fn simulated_cancel_budget_ignores_clock_rewinds_and_resets_for_each_run() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_cancel_rate: Some("1/00:00:10".to_string()),
        ..Default::default()
    })
    .unwrap();
    gate.begin_simulation(100.into(), 1000);
    gate.admit_cancel(1).unwrap();
    gate.advance_simulation(10_999_000_000);
    assert!(gate.admit_cancel(1).is_err());
    gate.advance_simulation(1_000_000);
    assert!(gate.admit_cancel(1).is_err());
    gate.advance_simulation(11_000_000_000);
    gate.admit_cancel(1).unwrap();
    gate.begin_simulation(200.into(), 10);
    gate.admit_cancel(1).unwrap();
    assert_eq!(gate.status().peak_equity, Some(200.into()));
}

#[test]
fn mark_revalues_all_owners_and_rejects_older_ticks() {
    let gate = VeloRiskGuard::in_memory();
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    let id = InstrumentId::from(inst);
    for (sid, cid) in [("STRAT-1", "A"), ("STRAT-2", "B")] {
        let o = prop(cid, inst, Some(sid), OrderSide::Buy, "10", "1", false);
        gate.admit(std::slice::from_ref(&o)).unwrap();
        gate.on_order_filled(&o.client_order_id, id, o.side, 1.into(), 10.into(), true);
    }
    gate.on_quote(&test_book(id, "19.99", "20.01").quote.unwrap());
    gate.on_mark(id, 7.into(), 80);
    let inner = gate.inner.lock().unwrap();
    assert_eq!(inner.ledger.account_exposure(), 40.into());
    for sid in ["STRAT-1", "STRAT-2"] {
        assert_eq!(
            inner.ledger.strategy_exposure(StrategyId::from(sid)),
            20.into()
        );
    }
}

#[test]
fn offsetting_strategies_keep_their_mark_until_both_positions_close() {
    let gate = VeloRiskGuard::in_memory();
    gate.on_equity_at(1000.into(), 1);
    let market = "BTC-USD-PERP.HYPERLIQUID";
    let id = InstrumentId::from(market);
    let fill = |cid, sid, side, px, reduce_only| {
        let o = prop(cid, market, Some(sid), side, px, "1", reduce_only);
        gate.admit(std::slice::from_ref(&o)).unwrap();
        gate.on_order_filled(
            &o.client_order_id,
            id,
            side,
            Decimal::ONE,
            o.price.as_decimal(),
            true,
        );
    };
    for (sid, side) in [("LONG-1", OrderSide::Buy), ("SHORT-2", OrderSide::Sell)] {
        gate.configure(
            RiskLimitUpdate {
                strategy: Some(sid.into()),
                max_daily_loss: Some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        fill(sid, sid, side, "100", false);
    }
    assert!(gate.has_positions());
    assert!(!gate.on_mark(id, 111.into(), 2_000_000));
    assert!(!gate.on_mark(id, 111.into(), 3_000_000));
    // With zero net quantity the account image may omit this market or
    // trail its last tick. Neither can move either owner's mark backwards.
    assert!(gate.on_account_valuation(1000.into(), 2_500_000, &HashMap::from([(id, 90.into())])));
    let status = gate.status();
    assert_eq!(status.current_equity, Some(1000.into()));
    assert_eq!(status.per_strategy["LONG-1"].daily_pnl, 11.into());
    assert_eq!(status.per_strategy["SHORT-2"].daily_pnl, (-11).into());
    assert!(status.per_strategy["SHORT-2"].paused);
    assert!(!status.per_strategy["LONG-1"].paused);
    fill("C1", "SHORT-2", OrderSide::Buy, "111", true);
    fill("C2", "LONG-1", OrderSide::Sell, "111", true);
    assert!(!gate.has_positions());
    assert!(
        !gate
            .inner
            .lock()
            .unwrap()
            .ledger
            .position_mark_px
            .contains_key(&id)
    );
}

#[test]
fn queued_amend_rollback_preserves_newer_plan_and_original_reservation() {
    let gate = VeloRiskGuard::in_memory();
    let a = prop(
        "A",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "10",
        "1",
        false,
    );
    let cid = a.client_order_id;
    assert_eq!(
        gate.admit(&[a.clone(), a.clone()]).unwrap_err().code,
        "duplicate_order"
    );
    assert_eq!(gate.status().open_orders_count, 0);
    gate.admit(std::slice::from_ref(&a)).unwrap();
    gate.admit_amend(&cid, None, Some(2.into()), None).unwrap();
    gate.admit_amend(&cid, None, Some(4.into()), None).unwrap();
    gate.withdraw_queued_amend(&cid);
    assert_eq!(gate.admit(&[a]).unwrap_err().code, "duplicate_order");
    assert_eq!(gate.status().total_open_notional, 40.into());
    gate.withdraw_queued_amend(&cid);
    assert_eq!(gate.status().total_open_notional, 10.into());
}

#[test]
fn dispatch_rechecks_strategy_halt_but_allows_exits() {
    let gate = VeloRiskGuard::in_memory();
    let mk = |cid, ro| {
        prop(
            cid,
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Buy,
            "10",
            "1",
            ro,
        )
    };
    let mut sibling = mk("C", false);
    sibling.strategy_id = Some(StrategyId::from("STRAT-2"));
    gate.admit(&[mk("A", false), mk("B", true), sibling])
        .unwrap();
    let (open, exit) = (ClientOrderId::from("A"), ClientOrderId::from("B"));
    let epoch = gate.dispatch_epoch();
    assert!(gate.can_dispatch(&open, epoch));
    gate.set_strategy_paused("STRAT-1", true).unwrap();
    assert!(!gate.can_dispatch(&open, epoch));
    assert!(gate.can_dispatch(&exit, epoch));
    gate.set_strategy_paused("STRAT-1", false).unwrap();
    assert!(!gate.can_dispatch(&open, epoch));
    assert!(gate.can_dispatch(&ClientOrderId::from("C"), epoch));
    assert!(gate.can_dispatch(&open, gate.dispatch_epoch()));
    gate.set_paused_in_memory(true, None);
    assert!(gate.can_dispatch(&exit, epoch));
    assert!(!gate.config().paused);
    gate.set_strategy_paused("STRAT-1", false).unwrap();
    gate.set_paused(false, None).unwrap();
    assert!(!gate.can_dispatch(&open, epoch));
    assert!(gate.can_dispatch(&exit, epoch));
    let current = gate.dispatch_epoch();
    gate.set_paused(true, None).unwrap();
    gate.set_paused(false, None).unwrap();
    assert!(!gate.can_dispatch(&open, current));
    assert!(gate.can_dispatch(&open, gate.dispatch_epoch()));
}

#[test]
fn risk_updates_preserve_exhausted_submit_and_cancel_budgets() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_order_submit_rate: Some("1/00:00:10".into()),
        max_cancel_rate: Some("1/00:00:10".into()),
        ..Default::default()
    })
    .unwrap();
    gate.begin_simulation(100.into(), 0);
    let order = prop(
        "A",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "10",
        "1",
        false,
    );
    let submit = || gate.admit(std::slice::from_ref(&order));
    submit().unwrap();
    gate.release(&order.client_order_id);
    gate.admit_cancel(1).unwrap();
    gate.configure(
        RiskLimitUpdate {
            max_open_orders: Some(3),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.set_paused(true, None).unwrap();
    gate.set_paused(false, None).unwrap();
    let errors = [submit(), gate.admit_cancel(1)].map(|r| r.err().map(|e| e.code));
    assert_eq!(
        errors,
        [
            Some("order_denied".into()),
            Some("cancel_rate_limited".into())
        ]
    );
    gate.advance_simulation(10_000_000_000);
    submit().unwrap();
    gate.admit_cancel(1).unwrap();
}

#[test]
fn changed_rate_preserves_partial_credit_and_refills_at_new_rate() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_cancel_rate: Some("1/00:00:10".into()),
        ..Default::default()
    })
    .unwrap();
    gate.begin_simulation(100.into(), 0);
    gate.admit_cancel(1).unwrap();
    gate.advance_simulation(5_000_000_000);
    gate.configure(
        RiskLimitUpdate {
            max_cancel_rate: Some("2/00:00:04".into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    // Half a token earned under the old rate, half more after one second.
    assert!(gate.admit_cancel(1).is_err());
    gate.advance_simulation(6_000_000_000);
    gate.admit_cancel(1).unwrap();
    assert!(gate.admit_cancel(1).is_err());
    gate.advance_simulation(10_000_000_000);
    gate.configure(
        RiskLimitUpdate {
            max_cancel_rate: Some("1/00:00:10".into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.admit_cancel(1).unwrap();
    assert!(gate.admit_cancel(1).is_err());
    gate.set_paused(true, None).unwrap();
    let status = gate.clear_limits(None).unwrap();
    assert!(status.paused && status.max_cancel_rate.is_none());
    gate.admit_cancel(10).unwrap();
}

#[test]
fn replay_rate_refill_uses_event_time() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_order_submit_rate: Some("1/00:00:10".to_owned()),
        ..Default::default()
    })
    .unwrap();
    let order = |cid| {
        prop(
            cid,
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "10",
            "1",
            false,
        )
    };
    gate.begin_simulation(100.into(), 1000);
    gate.admit(&[order("A")]).unwrap();
    gate.release(&order("A").client_order_id);
    assert!(gate.admit(&[order("B")]).is_err());
    gate.advance_simulation(21_000_000_000);
    gate.admit(&[order("B")])
        .expect("20 simulated seconds elapsed");
}

#[test]
fn flat_after_unattributed_round_trip() {
    let mut cfg = PersistedRiskConfig::default();
    cfg.per_strategy.insert(
        "STRAT-1".into(),
        StrategyRiskLimit {
            max_market_exposure: Some(100.into()),
            ..Default::default()
        },
    );
    let gate = VeloRiskGuard::in_memory_with_config(cfg).unwrap();
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    let id = InstrumentId::from(inst);
    gate.on_order_filled(
        &ClientOrderId::from("X1"),
        id,
        OrderSide::Buy,
        1.into(),
        10.into(),
        true,
    );
    gate.on_order_filled(
        &ClientOrderId::from("X2"),
        id,
        OrderSide::Sell,
        1.into(),
        10.into(),
        true,
    );
    assert_eq!(
        gate.inner.lock().unwrap().ledger.account_exposure(),
        Decimal::ZERO
    );
    gate.admit(&[prop(
        "A",
        inst,
        Some("STRAT-1"),
        OrderSide::Buy,
        "10",
        "1",
        false,
    )])
    .unwrap();
}

#[test]
fn drawdown_breach_displays_tiny_losses_and_respects_the_exact_limit() {
    let mut ledger = ExposureView::default();
    ledger.peak_equity = Some(Decimal::from(100));
    for (loss, limit, expected) in [
        ("0.0000364", "0.000001", Some("0.0000364")),
        ("0.004999", "0.004999", Some("0.004999")),
        ("0.00499899", "0.004999", None),
        ("1.2345678", "1.234567", Some("1.234568")),
        ("5", "5.0000", Some("5.00")),
    ] {
        let cfg = PersistedRiskConfig {
            max_drawdown_pct: Some(Decimal::from_str_exact(limit).unwrap()),
            ..Default::default()
        };
        ledger.current_equity = Some(Decimal::from(100) - Decimal::from_str_exact(loss).unwrap());
        let breach = policy::check_drawdown_breach(&cfg, &ledger);
        if let Some(display) = expected {
            let (code, message) = breach.unwrap();
            assert_eq!(code, "max_drawdown_pct");
            assert!(
                message.starts_with(&format!("Drawdown {display}% ")),
                "{message}"
            );
        } else {
            assert!(breach.is_none());
        }
    }
}

#[test]
fn enforces_halt_daily_loss_and_drawdown_auto_halt() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_daily_loss: Some(Decimal::from(500)),
        max_drawdown_pct: Some(Decimal::from(10)),
        ..PersistedRiskConfig::default()
    })
    .unwrap();
    let og = Arc::new(MockGate::default());
    gate.register_opening_gate(og.clone());
    assert!(og.open.load(Ordering::SeqCst));

    gate.on_equity_update(Decimal::from(10_000));
    gate.admit(&[prop(
        "O1",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "50000",
        "0.01",
        false,
    )])
    .unwrap();
    gate.on_order_canceled(&ClientOrderId::from("O1"));

    // Daily loss of 600 >= 500 triggers auto-halt + closes opening gate.
    gate.on_equity_update(Decimal::from(9_400));
    assert!(gate.is_paused());
    assert!(!og.open.load(Ordering::SeqCst));
    let err = gate
        .admit(&[prop(
            "O2",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "50000",
            "0.01",
            false,
        )])
        .unwrap_err();
    assert_eq!(err.code, "risk_breach_halted");
    assert!(gate.is_paused());
    assert!(!og.open.load(Ordering::SeqCst));

    // reduce_only still allowed when halted.
    gate.admit(&[prop(
        "O3",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Sell,
        "50000",
        "0.01",
        true,
    )])
    .unwrap();
}

#[test]
fn pending_amendments_reserve_peak_until_rejected_or_confirmed() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_account_exposure: Some(100.into()),
        ..Default::default()
    })
    .unwrap();
    let order = |cid| {
        prop(
            cid,
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "10",
            "4",
            false,
        )
    };
    let a = order("A");
    let cid = a.client_order_id;
    gate.admit(std::slice::from_ref(&a)).unwrap();
    let amend = |q: i64| {
        let id = UUID4::new();
        gate.admit_amend(&cid, None, Some(q.into()), None).unwrap();
        gate.bind_amend(&cid, id);
        id
    };
    let id = amend(8);
    assert!(gate.admit(&[order("B")]).is_err());
    gate.reject_amend(&cid, Some(id));
    gate.admit(&[order("B")]).unwrap();
    gate.release(&order("B").client_order_id);
    let first = amend(8);
    let second = amend(5);
    let exposure = || gate.inner.lock().unwrap().ledger.account_exposure();
    assert_eq!(exposure(), Decimal::from(80));
    gate.on_order_filled(&cid, a.instrument_id, a.side, 1.into(), 10.into(), false);
    assert_eq!(exposure(), Decimal::from(80));
    gate.on_order_updated(&cid, Some(second), None, Some(4.into()));
    gate.on_order_updated(&cid, Some(first), None, Some(7.into()));
    assert_eq!(exposure(), Decimal::from(50));
    gate.on_order_canceled(&cid);
    assert_eq!(exposure(), Decimal::TEN);
}

#[test]
fn batch_final_book_is_order_independent_and_refuses_self_cross() {
    for reverse in [false, true] {
        let g = VeloRiskGuard::in_memory();
        let inst = "BTC-USD-PERP.HYPERLIQUID";
        let bid = prop("B", inst, None, OrderSide::Buy, "99", "1", false);
        let ask = prop("A", inst, None, OrderSide::Sell, "101", "1", false);
        let legs = |px: &str| {
            let mut legs = [
                (bid.client_order_id, Some(Price::from(px)), None),
                (ask.client_order_id, Some(Price::from("104")), None),
            ];
            if reverse {
                legs.reverse();
            }
            legs
        };
        g.admit(&[bid.clone(), ask.clone()]).unwrap();
        assert_eq!(
            g.admit_batch_amend(&legs("105"), None).unwrap_err().code,
            "self_trade_prevented"
        );
        assert_eq!(
            g.inner.lock().unwrap().ledger.account_exposure(),
            Decimal::from(200)
        );
        // The old ask at 101 can survive an independently rejected ask amendment.
        assert_eq!(
            g.admit_batch_amend(&legs("102"), None).unwrap_err().code,
            "self_trade_prevented"
        );
        g.admit_batch_amend(&legs("100"), None).unwrap();
        assert_eq!(
            g.inner.lock().unwrap().ledger.account_exposure(),
            Decimal::from(204)
        );
        g.reject_amend(&bid.client_order_id, None);
        assert_eq!(
            g.inner.lock().unwrap().ledger.account_exposure(),
            Decimal::from(203)
        );
    }
}

#[test]
fn batch_amend_checks_each_possible_old_book_before_reserving() {
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    for (reduce_bid, reduce_ask) in [(false, false), (true, false), (false, true)] {
        let bid = prop(
            "B",
            inst,
            Some("STRAT-1"),
            OrderSide::Buy,
            "50000",
            "0.01",
            reduce_bid,
        );
        let ask = prop(
            "A",
            inst,
            Some("STRAT-1"),
            OrderSide::Sell,
            "50002",
            "0.01",
            reduce_ask,
        );
        let (b, a) = (bid.client_order_id, ask.client_order_id);
        let booked = || {
            let gate = VeloRiskGuard::in_memory();
            if reduce_bid || reduce_ask {
                let side = if reduce_bid {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                let entry = prop("ENTRY", inst, Some("STRAT-1"), side, "50000", "0.02", false);
                gate.admit(std::slice::from_ref(&entry)).unwrap();
                gate.on_order_filled(
                    &entry.client_order_id,
                    entry.instrument_id,
                    side,
                    entry.quantity,
                    entry.price.as_decimal(),
                    true,
                );
            }
            gate.admit(&[bid.clone(), ask.clone()]).unwrap();
            gate
        };
        // A single retreat can settle or roll back without moving the opposite side.
        for (id, px) in [(b, "49997"), (a, "50005")] {
            for accept in [false, true] {
                let gate = booked();
                let px = Price::from(px);
                let command = UUID4::new();
                gate.admit_amend(&id, Some(px), None, None).unwrap();
                gate.bind_amend(&id, command);
                if accept {
                    gate.on_order_updated(&id, Some(command), Some(px), None);
                } else {
                    gate.reject_amend(&id, Some(command));
                }
                for order in [&bid, &ask] {
                    let changed = accept && id == order.client_order_id;
                    let expected = if changed { px } else { order.price };
                    let open = gate.close_reservations(order.instrument_id, order.side);
                    assert_eq!(open[0].price, expected);
                }
            }
        }
        for reverse in [false, true] {
            let legs = |buy: &str, sell: &str| {
                let mut legs = [
                    (b, Some(Price::from(buy)), None),
                    (a, Some(Price::from(sell)), None),
                ];
                if reverse {
                    legs.reverse();
                }
                legs
            };
            let gate = booked();
            let before = gate.status().total_open_notional;
            let version = gate.state_version().load(Ordering::Acquire);
            // Each target book is uncrossed. If only one leg succeeds the old
            // contra can lock or cross it, regardless of which reply arrives first.
            for change in [
                legs("50002", "50005"),
                legs("50003", "50005"),
                legs("49997", "50000"),
                legs("49997", "49999"),
            ] {
                assert_eq!(
                    gate.admit_batch_amend(&change, None).unwrap_err().code,
                    "self_trade_prevented"
                );
                assert_eq!(gate.state_version().load(Ordering::Acquire), version);
                assert_eq!(gate.status().total_open_notional, before);
                let inner = gate.inner.lock().unwrap();
                assert!(inner.amendments.is_empty());
                assert_eq!(
                    inner.ledger.reserve.best_resting_buy(bid.instrument_id),
                    Some(bid.price)
                );
                assert_eq!(
                    inner.ledger.reserve.best_resting_sell(ask.instrument_id),
                    Some(ask.price)
                );
            }
            // A safe shift may partially succeed. Both acknowledgement orders
            // must preserve the confirmed side and discard only the rejected leg.
            for update_bid in [true, false] {
                for reject_first in [true, false] {
                    let gate = booked();
                    let change = if update_bid {
                        legs("50001", "50005")
                    } else {
                        legs("49997", "50001")
                    };
                    gate.admit_batch_amend(&change, None).unwrap();
                    let (ok, rejected) = if update_bid { (b, a) } else { (a, b) };
                    let (ok_id, rejected_id) = (UUID4::new(), UUID4::new());
                    gate.bind_amend(&ok, ok_id);
                    gate.bind_amend(&rejected, rejected_id);
                    let price = Price::from("50001");
                    let update = || gate.on_order_updated(&ok, Some(ok_id), Some(price), None);
                    let reject = || gate.reject_amend(&rejected, Some(rejected_id));
                    if reject_first {
                        reject();
                        update();
                    } else {
                        update();
                        reject();
                    }
                    let inner = gate.inner.lock().unwrap();
                    let reserve = &inner.ledger.reserve;
                    assert!(inner.amendments.is_empty());
                    let buy = if update_bid { price } else { bid.price };
                    let sell = if update_bid { ask.price } else { price };
                    assert_eq!(reserve.best_resting_buy(bid.instrument_id), Some(buy));
                    assert_eq!(reserve.best_resting_sell(ask.instrument_id), Some(sell));
                    let exposure = [(buy, reduce_bid), (sell, reduce_ask)]
                        .into_iter()
                        .filter(|(_, reduce)| !reduce)
                        .map(|(px, _)| px.as_decimal() * bid.quantity)
                        .sum::<Decimal>();
                    assert_eq!(reserve.total_open_notional, exposure);
                }
            }
        }
    }
}

#[test]
fn batch_amend_respects_an_earlier_unconfirmed_price_and_allows_same_side() {
    let gate = VeloRiskGuard::in_memory();
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    let bid = prop("B", inst, None, OrderSide::Buy, "50000", "1", false);
    let ask = prop("A", inst, None, OrderSide::Sell, "50002", "1", true);
    let (b, a) = (bid.client_order_id, ask.client_order_id);
    gate.admit(&[bid, ask]).unwrap();
    gate.admit_amend(&a, Some(Price::from("50001")), None, None)
        .unwrap();
    let changes = [
        (b, Some(Price::from("50001")), None),
        (a, Some(Price::from("50005")), None),
    ];
    assert_eq!(
        gate.admit_batch_amend(&changes, None).unwrap_err().code,
        "self_trade_prevented"
    );
    gate.reject_amend(&a, None);
    gate.admit_batch_amend(&changes, None).unwrap();
    let other = prop("B2", inst, None, OrderSide::Buy, "49999", "1", false);
    let other_id = other.client_order_id;
    gate.admit(&[other]).unwrap();
    gate.admit_batch_amend(
        &[
            (b, Some(Price::from("49998")), None),
            (other_id, Some(Price::from("50001")), None),
        ],
        None,
    )
    .unwrap();
}

#[test]
fn recovered_strategy_exposure_and_unknown_ownership_are_not_zero() {
    let mut cfg = PersistedRiskConfig::default();
    cfg.per_strategy.insert(
        "STRAT-1".into(),
        StrategyRiskLimit {
            max_market_exposure: Some(100.into()),
            ..Default::default()
        },
    );
    let gate = VeloRiskGuard::in_memory_with_config(cfg.clone()).unwrap();
    let inst = "BTC-USD-PERP.HYPERLIQUID";
    let order = |cid, qty| prop(cid, inst, Some("STRAT-1"), OrderSide::Buy, "40", qty, false);
    let filled = order("A", "2");
    let id = filled.instrument_id;
    gate.admit(std::slice::from_ref(&filled)).unwrap();
    gate.on_order_filled(
        &filled.client_order_id,
        id,
        OrderSide::Buy,
        2.into(),
        40.into(),
        true,
    );
    let snapshot = [(id, 2.into(), 40.into())];
    for _ in 0..2 {
        assert_eq!(
            gate.admit(&[order("B", "1")]).unwrap_err().code,
            "risk_limit_exceeded"
        );
        gate.sync_from_snapshot(&snapshot, &[]);
    }
    let cold = VeloRiskGuard::in_memory_with_config(cfg).unwrap();
    cold.sync_from_snapshot(&snapshot, &[]);
    assert_eq!(
        cold.admit(&[order("C", "1")]).unwrap_err().code,
        "strategy_position_unattributed"
    );
}

#[test]
fn enforces_stp_open_orders_exposure_and_per_strategy_limits() {
    let mut cfg = PersistedRiskConfig {
        max_order_notional: Some(Decimal::from(2_000)),
        max_market_exposure: Some(Decimal::from(3_000)),
        max_open_orders: Some(3),
        ..PersistedRiskConfig::default()
    };
    cfg.per_strategy.insert(
        "STRAT-1".to_owned(),
        StrategyRiskLimit {
            paused: false,
            max_order_notional: Some(Decimal::from(1_000)),
            max_market_exposure: Some(Decimal::from(1_500)),
            max_open_orders: Some(2),
            ..Default::default()
        },
    );
    let gate = VeloRiskGuard::in_memory_with_config(cfg).unwrap();

    // Resting Buy @ 50000, qty 0.02 -> 1000 notional
    gate.admit(&[prop(
        "B1",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-1"),
        OrderSide::Buy,
        "50000",
        "0.02",
        false,
    )])
    .unwrap();

    // Local STP: Sell @ 50000 crosses resting Buy @ 50000 -> rejected!
    let stp_err = gate
        .admit(&[prop(
            "S_CROSS",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Sell,
            "50000",
            "0.01",
            false,
        )])
        .unwrap_err();
    assert_eq!(stp_err.code, "self_trade_prevented");

    // Non-crossing Sell @ 50100, qty 0.01 -> 501 notional -> exceeds STRAT-1 max_market_exposure (1000 + 501 > 1500)
    let strat_err = gate
        .admit(&[prop(
            "S_EXP",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Sell,
            "50100",
            "0.01",
            false,
        )])
        .unwrap_err();
    assert_eq!(strat_err.code, "risk_limit_exceeded");

    // Fill B1 partially and cancel remainder -> O(1) exposure transfers to position then shrinks
    gate.on_order_filled(
        &ClientOrderId::from("B1"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        OrderSide::Buy,
        Decimal::from_str_exact("0.01").unwrap(),
        Decimal::from(50_000),
        false,
    );
    assert_eq!(gate.status().open_orders_count, 1);
    gate.on_order_canceled(&ClientOrderId::from("B1"));
    assert_eq!(gate.status().open_orders_count, 0);
    assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
}

#[test]
fn opening_deadline_uses_event_time_and_preserves_admission_boundary() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let gate = VeloRiskGuard::in_memory();
    let mut quote = test_book(id, "100.00", "100.01").quote.unwrap();
    quote.ts_init = UnixNanos::from(108);
    let budget = Duration::from_nanos(10);
    gate.set_price_freshness_budget(Some(budget));
    assert_eq!(
        gate.opening_quote_deadline(&quote),
        Some(UnixNanos::from(110))
    );
    assert_eq!(
        quote_budget_remaining(&quote, 108, budget),
        Some(Duration::from_nanos(2))
    );
    assert_eq!(
        quote_budget_remaining(&quote, 110, budget),
        Some(Duration::ZERO)
    );
    assert_eq!(quote_budget_remaining(&quote, 111, budget), None);

    let check = OpeningPriceCheck {
        instrument_id: id,
        side: OrderSide::Buy,
        quantity: Decimal::ONE,
        worst_exec_price: quote.ask_price.as_decimal(),
        reduce_only: false,
    };
    let admit = |now| {
        policy::check_opening_price_and_spread(
            &gate.config(),
            gate.price_freshness_budget(),
            &[check],
            &OrderBookFreshness::healthy(Some(quote), now),
        )
    };
    assert_eq!(admit(99).unwrap_err().code, "quote_invalid");
    admit(110).unwrap();
    assert_eq!(admit(111).unwrap_err().code, "quote_stale");

    // Disabled or unrepresentable deadlines must never wrap into the past.
    for budget in [
        None,
        Some(Duration::MAX),
        Some(Duration::from_nanos(u64::MAX)),
    ] {
        gate.set_price_freshness_budget(budget);
        assert_eq!(gate.opening_quote_deadline(&quote), None);
        admit(u64::MAX).unwrap();
    }
}

#[test]
fn rejects_wide_missing_and_expired_books_without_reservation() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_spread_bps: Some(200),
        ..Default::default()
    })
    .unwrap();
    let p = prop(
        "OPEN",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "90",
        "1",
        false,
    );
    let q = QuoteTick::new(
        p.instrument_id,
        Price::from("90"),
        Price::from("110"),
        Quantity::from("1"),
        Quantity::from("1"),
        UnixNanos::from(100),
        UnixNanos::from(100),
    );
    let check = OpeningPriceCheck {
        instrument_id: p.instrument_id,
        side: p.side,
        quantity: p.quantity,
        worst_exec_price: 90.into(),
        reduce_only: false,
    };
    for (quote, ts, code) in [
        (Some(q), 100, "spread_too_wide"),
        (None, 100, "quote_unavailable"),
        (Some(q), 50_000_000_000, "quote_stale"),
        (Some(q), 99, "quote_invalid"),
    ] {
        let book = OrderBookFreshness::healthy(quote, ts);
        let err = gate
            .admit_with_price_guard(
                std::slice::from_ref(&p),
                std::slice::from_ref(&check),
                Some(&book),
                1,
            )
            .unwrap_err();
        assert_eq!(err.code, code);
        assert_eq!(gate.status().open_orders_count, 0);
    }
}

#[test]
fn enforces_price_guard_spread_and_independent_submit_cancel_rates() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_adverse_price_bps: Some(100),
        max_spread_bps: Some(50),
        max_order_submit_rate: Some("2/00:00:10".to_owned()),
        max_cancel_rate: Some("1/00:00:10".to_owned()),
        ..PersistedRiskConfig::default()
    })
    .unwrap();
    let quote = QuoteTick::new(
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        Price::from("50000"),
        Price::from("50010"),
        Quantity::from("1.0"),
        Quantity::from("1.0"),
        UnixNanos::from(1_000_000_000),
        UnixNanos::from(1_000_000_000),
    );
    let book = OrderBookFreshness::healthy(Some(quote), 1_500_000_000);
    let p = prop(
        "L1",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "52000",
        "0.01",
        false,
    );
    let bad_px = OpeningPriceCheck {
        instrument_id: p.instrument_id,
        side: OrderSide::Buy,
        quantity: p.quantity,
        worst_exec_price: Decimal::from(52_000),
        reduce_only: false,
    };
    assert_eq!(
        gate.admit_with_price_guard(&[p], &[bad_px], Some(&book), 1)
            .unwrap_err()
            .code,
        "adverse_price_deviation"
    );

    // Submit rate limit: 2 allowed, 3rd denied
    gate.admit(&[prop(
        "R1",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "49000",
        "0.01",
        false,
    )])
    .unwrap();
    gate.admit(&[prop(
        "R2",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "48000",
        "0.01",
        false,
    )])
    .unwrap();
    assert_eq!(
        gate.admit(&[prop(
            "R3",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "47000",
            "0.01",
            false
        )])
        .unwrap_err()
        .code,
        "order_denied"
    );

    // Independent cancel rate limit: 1 allowed, 2nd rate-limited
    gate.admit_cancel(1).unwrap();
    assert_eq!(
        gate.admit_cancel(1).unwrap_err().code,
        "cancel_rate_limited"
    );
}

#[test]
fn reduce_only_exempt_from_open_order_caps_and_submit_rate_limit() {
    let mut cfg = PersistedRiskConfig {
        max_open_orders: Some(1),
        max_order_submit_rate: Some("1/00:00:10".to_owned()),
        ..PersistedRiskConfig::default()
    };
    cfg.per_strategy.insert(
        "STRAT-1".to_owned(),
        StrategyRiskLimit {
            paused: false,
            max_order_notional: None,
            max_market_exposure: None,
            max_open_orders: Some(1),
            ..Default::default()
        },
    );
    let gate = VeloRiskGuard::in_memory_with_config(cfg).unwrap();
    gate.admit(&[prop(
        "O1",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-1"),
        OrderSide::Buy,
        "50000",
        "0.01",
        false,
    )])
    .unwrap();
    assert_eq!(
        gate.admit(&[prop(
            "O2",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Buy,
            "49000",
            "0.01",
            false
        )])
        .unwrap_err()
        .code,
        "risk_limit_exceeded",
    );
    // Non-crossing exits still pass with the open order cap and submit rate exhausted.
    gate.admit(&[prop(
        "EXIT1",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-1"),
        OrderSide::Sell,
        "50001",
        "0.01",
        true,
    )])
    .unwrap();
    gate.admit(&[prop(
        "EXIT2",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-1"),
        OrderSide::Sell,
        "50002",
        "0.01",
        true,
    )])
    .unwrap();
    // reduce_only orders must NOT consume open_orders_count quota.
    assert_eq!(gate.status().open_orders_count, 1);
}

#[test]
fn strategy_position_exposure_batch_amend_stp_and_drawdown_reset() {
    let mut cfg = PersistedRiskConfig {
        max_daily_loss: Some(Decimal::from(100)),
        ..PersistedRiskConfig::default()
    };
    cfg.per_strategy.insert(
        "STRAT-MM".to_owned(),
        StrategyRiskLimit {
            paused: false,
            max_order_notional: None,
            max_market_exposure: Some(Decimal::from(600)),
            max_open_orders: None,
            ..Default::default()
        },
    );
    let gate = VeloRiskGuard::in_memory_with_config(cfg).unwrap();
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

    // Reject account-only flags with --strategy
    assert_eq!(
        gate.configure(
            RiskLimitUpdate {
                strategy: Some("STRAT-MM".into()),
                max_drawdown_pct: Some(Decimal::from(50)),
                ..Default::default()
            },
            None
        )
        .unwrap_err()
        .code,
        "invalid_argument",
    );

    // Filled strategy position counts toward StrategyRiskLimit.max_market_exposure
    gate.admit(&[prop(
        "F1",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-MM"),
        OrderSide::Buy,
        "50000",
        "0.01",
        false,
    )])
    .unwrap();
    gate.on_order_filled(
        &ClientOrderId::from("F1"),
        btc,
        OrderSide::Buy,
        Decimal::new(1, 2),
        Decimal::from(50_000),
        true,
    );
    // Existing filled position = $500; another $200 opening order exceeds $600 strategy exposure cap.
    assert_eq!(
        gate.admit(&[prop(
            "F2",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-MM"),
            OrderSide::Buy,
            "50000",
            "0.004",
            false
        )])
        .unwrap_err()
        .code,
        "risk_limit_exceeded",
    );

    // A simultaneous shift can receive independent venue replies.
    let gate2 = VeloRiskGuard::in_memory();
    gate2
        .admit(&[
            prop(
                "BID1",
                "BTC-USD-PERP.HYPERLIQUID",
                Some("STRAT-MM"),
                OrderSide::Buy,
                "50000",
                "0.01",
                false,
            ),
            prop(
                "ASK1",
                "BTC-USD-PERP.HYPERLIQUID",
                Some("STRAT-MM"),
                OrderSide::Sell,
                "50100",
                "0.01",
                false,
            ),
        ])
        .unwrap();
    // Keep the new bid below both the old ask and the target ask.
    gate2
        .admit_batch_amend(
            &[
                (
                    ClientOrderId::from("BID1"),
                    Some(Price::from("50050")),
                    None,
                ),
                (
                    ClientOrderId::from("ASK1"),
                    Some(Price::from("50250")),
                    None,
                ),
            ],
            None,
        )
        .unwrap();
    // Genuinely crossing post-batch legs (bid 50300 >= ask 50250) -> rejected!
    assert_eq!(
        gate2
            .admit_batch_amend(
                &[
                    (
                        ClientOrderId::from("BID1"),
                        Some(Price::from("50300")),
                        None
                    ),
                    (
                        ClientOrderId::from("ASK1"),
                        Some(Price::from("50250")),
                        None
                    ),
                ],
                None
            )
            .unwrap_err()
            .code,
        "self_trade_prevented",
    );

    // Drawdown auto-halt -> reset_drawdown_watermarks -> resume allows new orders cleanly
    gate.on_equity_update(Decimal::from(1_000));
    gate.on_equity_update(Decimal::from(850));
    assert_eq!(
        gate.admit(&[prop(
            "D1",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "50000",
            "0.001",
            false
        )])
        .unwrap_err()
        .code,
        "risk_breach_halted",
    );
    assert!(gate.is_paused());
    gate.reset_drawdown_watermarks().unwrap();
    gate.set_paused(false, None).unwrap();
    gate.admit(&[prop(
        "D2",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "50000",
        "0.001",
        false,
    )])
    .unwrap();
}

#[test]
fn equity_crosses_midnight_on_simulated_clock_and_halts_without_next_order() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_daily_loss: Some(Decimal::TEN),
        ..Default::default()
    })
    .unwrap();
    gate.on_equity_at(120.into(), 86_399_999);
    gate.on_equity_at(100.into(), 86_400_000);
    assert!(gate.is_paused());
    assert_eq!(gate.status().day_start_equity, Some(120.into()));
    gate.on_equity_at(85.into(), 86_400_001);
    assert!(gate.is_paused());
    assert_eq!(gate.inner.lock().unwrap().ledger.day_utc_index, Some(1));
    assert_eq!(gate.status().day_start_equity, Some(120.into()));
    gate.on_equity_at(84.into(), 86_400_002);
    assert_eq!(gate.inner.lock().unwrap().halt_epoch, 1);
}

const DAY_NS: u64 = 86_400_000_000_000;
const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";
const SID: &str = "STRAT-1";

fn rollover_config(account_limit: Option<Decimal>) -> PersistedRiskConfig {
    let mut config = PersistedRiskConfig {
        max_daily_loss: account_limit,
        ..Default::default()
    };
    config.per_strategy.insert(
        SID.into(),
        StrategyRiskLimit {
            max_daily_loss: Some(Decimal::TEN),
            ..Default::default()
        },
    );
    config
}

fn rollover_guard(account_limit: Option<Decimal>) -> VeloRiskGuard {
    VeloRiskGuard::in_memory_with_config(rollover_config(account_limit)).unwrap()
}

fn open_long(gate: &VeloRiskGuard, cache: &mut Cache, market: &str) -> OrderFilled {
    let inst =
        crate::test_support::test_perp_instrument(market, nautilus_model::types::Currency::USDC());
    let entry = prop(
        market,
        market,
        Some(SID),
        OrderSide::Buy,
        "100.00",
        "1.0000",
        false,
    );
    cache.add_instrument(inst.clone()).unwrap();
    let fill = cache_opening_fill(
        cache,
        &inst,
        AccountId::from("HYPERLIQUID-001"),
        &entry,
        Quantity::from("1.0000"),
    );
    gate.admit(&[entry]).unwrap();
    assert!(!gate.on_live_fill(cache, &fill));
    fill
}

fn opening_result(gate: &VeloRiskGuard) -> Option<String> {
    opening_for(gate, BTC, SID)
}

fn opening_for(gate: &VeloRiskGuard, market: &str, sid: &str) -> Option<String> {
    let next = prop(
        "NEXT-1",
        market,
        Some(sid),
        OrderSide::Buy,
        "89",
        "1",
        false,
    );
    let result = gate
        .admit(std::slice::from_ref(&next))
        .err()
        .map(|e| e.code);
    gate.release(&next.client_order_id);
    result
}

#[test]
fn audit_rollover() {
    for ts in [5_000_000_000, DAY_NS + 1_000_000] {
        let outcomes = [false, true].map(|mark_first| {
            let gate = rollover_guard(None);
            gate.on_equity_at(1_000.into(), 500);
            let id = open_long(&gate, &mut Cache::default(), BTC).instrument_id;
            let marks = HashMap::from([(id, 89.into())]);
            if mark_first {
                gate.on_mark(id, 89.into(), ts);
            }
            assert!(gate.on_account_valuation(989.into(), ts, &marks));
            if !mark_first {
                gate.on_mark(id, 89.into(), ts);
            }
            let status = gate.status();
            let strategy = &status.per_strategy[SID];
            (
                status.current_equity,
                status.day_start_equity,
                status.paused,
                status.halt_reason.is_some(),
                strategy.daily_pnl,
                strategy.paused,
                strategy.halt_reason.is_some(),
                opening_result(&gate),
            )
        });
        assert_eq!(
            outcomes[0], outcomes[1],
            "account first vs mark first at {ts}"
        );
        assert_eq!(
            outcomes[0],
            (
                Some(989.into()),
                Some(1_000.into()),
                false,
                false,
                (-11).into(),
                true,
                true,
                Some("strategy_halted".into())
            )
        );
    }
}

fn assert_valuation(
    gate: &VeloRiskGuard,
    start: i64,
    loss: i64,
    pnl: i64,
    account_halt: bool,
    strategy_halt: bool,
) {
    let status = gate.status();
    assert_eq!(status.current_equity, Some((start - loss).into()));
    assert_eq!(status.day_start_equity, Some(start.into()));
    assert_eq!(status.paused, account_halt);
    assert_eq!(status.halt_reason.is_some(), account_halt);
    let strategy = &status.per_strategy[SID];
    assert_eq!(strategy.daily_pnl, Decimal::from(pnl));
    assert_eq!(strategy.paused, strategy_halt);
    assert_eq!(strategy.halt_reason.is_some(), strategy_halt);
    let expected = if account_halt {
        Some("risk_breach_halted")
    } else if strategy_halt {
        Some("strategy_halted")
    } else {
        None
    };
    assert_eq!(opening_result(gate).as_deref(), expected);
}

#[test]
fn rollover_uses_last_equity_and_each_mark_once_even_after_skipped_days() {
    for mark_first in [false, true] {
        for (price, loss, halted) in [(93, 5, false), (88, 10, true)] {
            let gate = rollover_guard(Some(Decimal::TEN));
            gate.on_equity_at(1_000.into(), 500);
            let btc = open_long(&gate, &mut Cache::default(), BTC).instrument_id;
            gate.on_mark(btc, 105.into(), 2_000_000_000);
            gate.on_mark(btc, 98.into(), 3_000_000_000);
            assert_valuation(&gate, 1_000, 2, -2, false, false);
            let ts = 3 * DAY_NS;
            let marks = HashMap::from([(btc, price.into())]);
            for repeat in [false, true] {
                if mark_first {
                    assert_eq!(gate.on_mark(btc, price.into(), ts), halted && !repeat);
                }
                assert!(gate.on_account_valuation((998 - loss).into(), ts, &marks));
                assert!(!gate.on_mark(btc, price.into(), ts));
                assert_valuation(&gate, 998, loss, -loss, halted, halted);
                assert_eq!(gate.status().peak_equity, Some(1_005.into()));
            }
        }
    }
}

#[test]
fn rollover_preserves_missing_market_baselines_and_rejects_previous_day() {
    for ts in [5_000_000_000, DAY_NS + 1_000_000] {
        for mark_first in [false, true] {
            let gate = rollover_guard(Some(Decimal::TEN));
            gate.on_equity_at(1_000.into(), 500);
            let mut cache = Cache::default();
            let btc = open_long(&gate, &mut cache, BTC).instrument_id;
            let eth = open_long(&gate, &mut cache, ETH).instrument_id;
            gate.on_mark(eth, 98.into(), 2_000_000_000);
            // An incomplete account image is not a replacement equity sample.
            let mut marks = HashMap::from([(btc, 96.into())]);
            if !mark_first {
                assert!(!gate.on_account_valuation(987.into(), ts, &marks));
                assert_valuation(&gate, 1_000, 2, -2, false, false);
            }
            gate.on_mark(btc, 96.into(), ts);
            gate.on_mark(btc, 96.into(), ts);
            assert!(!gate.on_account_valuation(987.into(), ts, &marks));
            let (start, prior_loss) = if ts < DAY_NS { (1_000, 2) } else { (998, 0) };
            if ts >= DAY_NS {
                // No new account timestamp or ETH quote yet. The ledger day
                // must still fence a late ETH tick from the previous day.
                gate.on_mark(eth, 190.into(), DAY_NS - 1);
                gate.on_equity_at(1_090.into(), 86_399_999);
                let old = HashMap::from([(btc, 100.into()), (eth, 190.into())]);
                assert!(!gate.on_account_valuation(1_090.into(), DAY_NS - 1, &old));
            }
            assert_valuation(&gate, start, prior_loss + 4, -prior_loss - 4, false, false);
            assert_eq!(
                gate.inner.lock().unwrap().ledger.position_mark_px[&eth],
                98.into()
            );
            marks.insert(eth, 91.into());
            if mark_first {
                assert!(gate.on_mark(eth, 91.into(), ts));
            }
            assert!(gate.on_account_valuation(987.into(), ts, &marks));
            assert!(!gate.on_mark(eth, 91.into(), ts));
            assert!(gate.on_account_valuation(987.into(), ts, &marks));
            assert_valuation(&gate, start, prior_loss + 11, -prior_loss - 11, true, true);
            assert_eq!(gate.status().peak_equity, Some(1_000.into()));
        }
    }
}

#[test]
fn rollover_complete_image_settles_all_markets_together() {
    for first in [None, Some(ETH), Some(BTC)] {
        let gate = rollover_guard(Some(Decimal::TEN));
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let btc = open_long(&gate, &mut cache, BTC).instrument_id;
        let eth = open_long(&gate, &mut cache, ETH).instrument_id;
        gate.on_mark(eth, 120.into(), 1_500_000_000);
        gate.on_mark(eth, 98.into(), 2_000_000_000);
        // The +19 on ETH offsets the -20 on BTC. A complete image must
        // never check the limit partway through a hash map iteration.
        let marks = HashMap::from([(btc, 80.into()), (eth, 117.into())]);
        if first == Some(BTC) {
            // A real intermediate breach remains latched after the offset.
            assert!(gate.on_mark(btc, 80.into(), DAY_NS));
            assert_valuation(&gate, 998, 20, -20, true, true);
            gate.on_mark(eth, 117.into(), DAY_NS);
        } else if first == Some(ETH) {
            gate.on_mark(eth, 117.into(), DAY_NS);
            gate.on_mark(btc, 80.into(), DAY_NS);
        }
        assert!(gate.on_account_valuation(997.into(), DAY_NS, &marks));
        gate.on_mark(btc, 80.into(), DAY_NS);
        gate.on_mark(eth, 117.into(), DAY_NS);
        let breached = first == Some(BTC);
        assert_valuation(&gate, 998, 1, -1, breached, breached);
        assert_eq!(gate.status().peak_equity, Some(1_020.into()));
    }
}

#[test]
fn rollover_fills_settle_once_before_the_next_equity_sample() {
    use nautilus_model::types::{Currency, Money};
    for live in [false, true] {
        let gate = rollover_guard(Some(Decimal::TEN));
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let btc = open_long(&gate, &mut cache, BTC).instrument_id;
        gate.on_mark(btc, 98.into(), 2_000_000_000);
        let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
        cache.add_instrument(inst.clone()).unwrap();
        let entry = prop(
            "ETH-1",
            ETH,
            Some(SID),
            OrderSide::Buy,
            "100.00",
            "1.0000",
            false,
        );
        let ts = UnixNanos::from(DAY_NS);
        let mut fill = cache_opening_fill_at(
            &mut cache,
            &inst,
            AccountId::from("HYPERLIQUID-001"),
            &entry,
            Quantity::from("1.0000"),
            ts,
        );
        fill.commission = Some(Money::new(1.0, Currency::USDC()));
        gate.admit(&[entry]).unwrap();
        let mut quote = test_book(inst.id(), "89.00", "91.00").quote.unwrap();
        quote.ts_event = ts;
        if live {
            assert!(gate.on_live_fill_with_quote(&cache, &fill, Some(&quote)));
            assert!(!gate.on_live_fill_with_quote(&cache, &fill, Some(&quote)));
            assert_valuation(&gate, 998, 11, -11, true, true);
        } else {
            gate.on_cached_fill(&cache, &fill);
            gate.on_cached_fill(&cache, &fill);
            // The portfolio publishes account equity separately.
            assert_valuation(&gate, 998, 0, -1, false, false);
            gate.on_equity_at(997.into(), 86_400_000);
            assert_valuation(&gate, 998, 1, -1, false, false);
        }
    }
}

#[test]
fn offset_recovery_keeps_the_last_observed_basis_when_the_venue_omits_it() {
    for (cached, basis, eth_loss) in [("120.00", 100, 11), ("80.00", 100, 0), ("80.00", 103, 0)] {
        for explicit in [false, true] {
            let (gate, mut cache, fill) = offsetting_btc();
            let btc = fill.instrument_id;
            let eth = open_long(&gate, &mut cache, ETH).instrument_id;
            let old = UnixNanos::from(DAY_NS - 2_000_000_000);
            cache
                .add_mark_price(MarkPriceUpdate::new(btc, Price::from(cached), old, old))
                .unwrap();
            let mut quote = test_book(btc, "99.00", "101.00").quote.unwrap();
            quote.ts_event = UnixNanos::from(DAY_NS - 1_000_000_000);
            quote.ts_init = quote.ts_event;
            cache.add_quote(quote).unwrap();
            gate.on_quote(&quote);
            gate.on_mark(btc, basis.into(), DAY_NS - 1);
            gate.set_reconcile_blocking(true);
            let t = UnixNanos::from(DAY_NS + 1_000_000);
            let mut marks = vec![MarkPriceUpdate::new(
                eth,
                Price::new((100 - eth_loss) as f64, 2),
                t,
                t,
            )];
            if explicit {
                marks.push(MarkPriceUpdate::new(
                    btc,
                    Price::new(f64::from(basis), 2),
                    t,
                    t,
                ));
            }
            for _ in 0..2 {
                gate.sync_verified_account(
                    &cache,
                    &btc.venue,
                    &fill.account_id,
                    t.as_millis(),
                    (1000 - eth_loss).into(),
                    &marks,
                )
                .unwrap();
            }
            gate.set_reconcile_blocking(false);
            assert_eq!(
                gate.inner.lock().unwrap().ledger.position_mark_px[&btc],
                basis.into()
            );
            assert_valuation(&gate, 1_000, eth_loss, -eth_loss, false, eth_loss >= 10);
            assert_eq!(
                gate.status().per_strategy["SHORT-2"].daily_pnl,
                Decimal::ZERO
            );
            gate.on_mark(btc, 80.into(), DAY_NS);
            gate.on_mark(btc, (basis + 2).into(), t.as_u64() + 1);
            assert_valuation(&gate, 1_000, eth_loss, 2 - eth_loss, false, eth_loss >= 10);
            assert_eq!(gate.status().per_strategy["SHORT-2"].daily_pnl, (-2).into());
        }
    }
}

fn offsetting_btc() -> (VeloRiskGuard, Cache, OrderFilled) {
    offsetting_btc_at(1_000_000_000)
}

fn offsetting_btc_at(short_ns: u64) -> (VeloRiskGuard, Cache, OrderFilled) {
    let mut config = rollover_config(None);
    config
        .per_strategy
        .insert("SHORT-2".into(), config.per_strategy[SID].clone());
    let gate = VeloRiskGuard::in_memory_with_config(config).unwrap();
    gate.on_equity_at(1_000.into(), 500);
    let mut cache = Cache::default();
    let long = open_long(&gate, &mut cache, BTC);
    let inst =
        crate::test_support::test_perp_instrument(BTC, nautilus_model::types::Currency::USDC());
    let sell = prop(
        "SHORT",
        BTC,
        Some("SHORT-2"),
        OrderSide::Sell,
        "100.00",
        "1.0000",
        false,
    );
    gate.admit(std::slice::from_ref(&sell)).unwrap();
    let fill = cache_opening_fill_at(
        &mut cache,
        &inst,
        long.account_id,
        &sell,
        Quantity::from("1.0000"),
        UnixNanos::from(short_ns),
    );
    assert!(!gate.on_live_fill(&cache, &fill));
    (gate, cache, fill)
}

#[test]
fn offset_recovery_without_any_basis_requires_an_explicit_price() {
    let (_, cache, fill) = offsetting_btc();
    let gate = rollover_guard(None);
    let id = fill.instrument_id;
    let t = UnixNanos::from(DAY_NS);
    gate.set_reconcile_blocking(true);
    assert!(
        gate.sync_verified_account(
            &cache,
            &id.venue,
            &fill.account_id,
            t.as_millis(),
            1_000.into(),
            &[]
        )
        .is_err()
    );
    assert_eq!(
        opening_result(&gate).as_deref(),
        Some("recovery_in_progress")
    );
    let mark = MarkPriceUpdate::new(id, Price::from("99.00"), t, t);
    gate.sync_verified_account(
        &cache,
        &id.venue,
        &fill.account_id,
        t.as_millis(),
        1_000.into(),
        &[mark],
    )
    .unwrap();
    gate.set_reconcile_blocking(false);
    assert_valuation(&gate, 1_000, 0, 0, false, false);
}

#[test]
fn unpriced_net_flat_sample_does_not_supersede_the_only_current_mark() {
    for mark_first in [false, true] {
        let (gate, _cache, fill) = offsetting_btc();
        let id = fill.instrument_id;
        let t = DAY_NS + 2_000_000;
        if mark_first {
            gate.on_mark(id, 111.into(), t - 1_000_000);
        }
        assert!(gate.on_account_valuation(1_000.into(), t, &HashMap::from([(id, Decimal::ZERO)])));
        gate.on_mark(id, 80.into(), DAY_NS - 1);
        gate.on_mark(id, 111.into(), t - 1_000_000);
        gate.on_mark(id, 80.into(), t - 1_000_001);
        assert_valuation(&gate, 1_000, 0, 11, false, false);
        assert_eq!(
            gate.status().per_strategy["SHORT-2"].daily_pnl,
            (-11).into()
        );
        assert_eq!(
            opening_for(&gate, BTC, "SHORT-2").as_deref(),
            Some("strategy_halted")
        );
        assert!(gate.on_account_valuation(1_000.into(), t, &HashMap::from([(id, 100.into())])));
        gate.on_mark(id, 80.into(), t - 1);
        assert_valuation(&gate, 1_000, 0, 0, false, false);
        assert!(gate.status().per_strategy["SHORT-2"].paused);
    }
}

#[test]
fn opening_top_settles_on_its_own_day_even_without_another_quote() {
    use nautilus_model::types::{Currency, Money};
    for (side, bid, ask) in [
        (OrderSide::Buy, "88.00", "90.00"),
        (OrderSide::Sell, "110.00", "112.00"),
    ] {
        for fee in [0, 1] {
            for (overnight, with_top, external) in [
                (true, true, false),
                (true, false, false),
                (false, true, false),
                (true, true, true),
            ] {
                let gate = rollover_guard(Some(Decimal::TEN));
                gate.on_equity_at(1_000.into(), 500);
                let mut cache = Cache::default();
                let btc = open_long(&gate, &mut cache, BTC).instrument_id;
                gate.on_mark(btc, 110.into(), DAY_NS - 2_000_000);
                let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
                cache.add_instrument(inst.clone()).unwrap();
                let entry = prop("FILL", ETH, Some(SID), side, "100.00", "1.0000", false);
                let mut fill = cache_opening_fill_at(
                    &mut cache,
                    &inst,
                    AccountId::from("HYPERLIQUID-001"),
                    &entry,
                    Quantity::from("1.0000"),
                    UnixNanos::from(DAY_NS - 1_000_000),
                );
                if external {
                    // An external fill has no corresponding local order.
                    fill.strategy_id = StrategyId::from("EXTERNAL");
                    let mut other = Cache::default();
                    other.add_instrument(inst.clone()).unwrap();
                    other
                        .add_position_without_order(
                            &Position::new(&inst, fill.clone()),
                            nautilus_model::enums::OmsType::Hedging,
                        )
                        .unwrap();
                    cache = other;
                } else {
                    gate.admit(&[entry]).unwrap();
                }
                fill.commission = Some(Money::new(fee as f64, Currency::USDC()));
                let mut quote = test_book(inst.id(), bid, ask).quote.unwrap();
                quote.ts_event = UnixNanos::from(if overnight {
                    DAY_NS + 1_000_000
                } else {
                    DAY_NS - 1
                });
                quote.ts_init = quote.ts_event;
                fill.ts_init = quote.ts_event;
                assert!(!gate.on_quote(&quote));
                let top = with_top.then_some(&quote);
                assert_eq!(
                    gate.on_live_fill_with_quote(&cache, &fill, top),
                    overnight && with_top
                );
                if !with_top {
                    assert_eq!(gate.status().current_equity, Some((1_010 - fee).into()));
                    assert!(gate.on_quote(&quote));
                }
                // Check before any duplicate or account sample can hide a lost first tick.
                let check = || {
                    if overnight {
                        assert_valuation(
                            &gate,
                            1_010 - fee,
                            11,
                            if external { 0 } else { -11 },
                            true,
                            !external,
                        );
                    } else {
                        assert_valuation(&gate, 1_000, 1 + fee, -1 - fee, false, false);
                    }
                    assert_eq!(gate.status().peak_equity, Some(1_010.into()));
                };
                check();
                assert!(!gate.on_live_fill_with_quote(&cache, &fill, top));
                assert!(!gate.on_quote(&quote));
                gate.on_mark(inst.id(), 100.into(), quote.ts_event.as_u64() - 1);
                check();
            }
        }
    }
}

fn add_execution(
    cache: &mut Cache,
    inst: &InstrumentAny,
    order: &ProposedRiskOrder,
    prior: Option<&OrderFilled>,
    ts: u64,
) -> OrderFilled {
    use nautilus_model::events::OrderEventAny;
    let time = UnixNanos::from(ts);
    let account = AccountId::from("HYPERLIQUID-001");
    let qty = Quantity::from("1.0000");
    let Some(first) = prior else {
        return cache_opening_fill_at(cache, inst, account, order, qty, time);
    };
    let position = first.position_id.unwrap();
    let fill = if first.client_order_id == order.client_order_id {
        let fill = OrderFilled {
            trade_id: TradeId::from("SECOND-PART"),
            event_id: UUID4::new(),
            ts_event: time,
            ts_init: time,
            ..first.clone()
        };
        cache
            .update_order(&OrderEventAny::Filled(fill.clone()))
            .unwrap();
        fill
    } else {
        cache_order_fill(cache, inst, account, order, qty, time, position)
    };
    cache.update_position_from_fill(position, &fill).unwrap();
    fill
}

#[test]
fn every_overnight_execution_settles_once_on_either_side_of_the_first_quote() {
    use nautilus_model::types::{Currency, Money};
    for side in [OrderSide::Buy, OrderSide::Sell] {
        let sign = if side == OrderSide::Buy { 1 } else { -1 };
        // The first two rows have identical fills and different order identities.
        for (partial, external, prices, gap) in [
            (true, false, &[100, 100][..], 6),
            (false, false, &[100, 100][..], 6),
            (false, true, &[100, 100][..], 6),
            (false, false, &[100, 102, 101][..], 2),
        ] {
            for fee in [0, 1] {
                for before in 0..=prices.len() {
                    let gate = rollover_guard(external.then_some(Decimal::TEN));
                    gate.on_equity_at(1_000.into(), 500);
                    let mut cache = Cache::default();
                    let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
                    let mut outside = Cache::default();
                    cache.add_instrument(inst.clone()).unwrap();
                    outside.add_instrument(inst.clone()).unwrap();
                    let mid = 100 - sign * gap;
                    let mut quote = test_book(
                        inst.id(),
                        &format!("{}.00", mid - 1),
                        &format!("{}.00", mid + 1),
                    )
                    .quote
                    .unwrap();
                    quote.ts_event = UnixNanos::from(DAY_NS + 1_000_000);
                    quote.ts_init = quote.ts_event;
                    let orders: Vec<_> = prices
                        .iter()
                        .enumerate()
                        .map(|(i, px)| {
                            prop(
                                &format!("EXEC-{i}"),
                                ETH,
                                Some(SID),
                                side,
                                &format!("{px}.00"),
                                if partial { "2.0000" } else { "1.0000" },
                                false,
                            )
                        })
                        .collect();
                    if !external {
                        gate.admit(if partial { &orders[..1] } else { &orders })
                            .unwrap();
                    }
                    let mut fills = Vec::new();
                    for (i, order) in orders.iter().enumerate() {
                        if i == before {
                            gate.on_quote(&quote);
                        }
                        let mut fill = add_execution(
                            &mut cache,
                            &inst,
                            if partial { &orders[0] } else { order },
                            fills.first(),
                            DAY_NS - (prices.len() - i) as u64 * 1_000_000,
                        );
                        fill.commission = Some(Money::new(fee as f64, Currency::USDC()));
                        if i >= before {
                            fill.ts_init = UnixNanos::from(DAY_NS + 2_000_000 + i as u64);
                        }
                        if external {
                            fill.strategy_id = StrategyId::from("EXTERNAL");
                            if i == 0 {
                                outside
                                    .add_position_without_order(
                                        &Position::new(&inst, fill.clone()),
                                        nautilus_model::enums::OmsType::Hedging,
                                    )
                                    .unwrap();
                            } else {
                                outside
                                    .update_position_from_fill(fill.position_id.unwrap(), &fill)
                                    .unwrap();
                            }
                        }
                        let top = (i >= before).then_some(&quote);
                        let source = if external { &outside } else { &cache };
                        gate.on_live_fill_with_quote(source, &fill, top);
                        assert!(!gate.on_live_fill_with_quote(source, &fill, top));
                        fills.push(fill);
                    }
                    if before == prices.len() {
                        gate.on_quote(&quote);
                    }
                    let start = 1_000
                        + prices
                            .iter()
                            .map(|price| sign * (100 - price) - fee)
                            .sum::<i64>();
                    let loss = gap * prices.len() as i64;
                    let check = || {
                        assert!(!gate.reconcile_blocking());
                        assert_eq!(gate.inner.lock().unwrap().ledger.day_utc_index, Some(1));
                        assert_valuation(
                            &gate,
                            start,
                            loss,
                            if external { 0 } else { -loss },
                            external && loss >= 10,
                            !external && loss >= 10,
                        );
                    };
                    check();
                    let marks = HashMap::from([(inst.id(), mid.into())]);
                    for _ in 0..2 {
                        assert!(gate.on_account_valuation(
                            (start - loss).into(),
                            DAY_NS + 4_000_000,
                            &marks
                        ));
                        for fill in fills.iter().rev() {
                            let source = if external { &outside } else { &cache };
                            assert!(!gate.on_live_fill_with_quote(source, fill, Some(&quote)));
                        }
                        check();
                    }
                }
            }
        }
    }
}

#[test]
fn opening_quote_before_midnight_is_the_close_even_if_another_market_rolled_first() {
    use nautilus_model::types::{Currency, Money};
    for (side, bid, ask, next) in [
        (OrderSide::Buy, "109.00", "111.00", 99),
        (OrderSide::Sell, "89.00", "91.00", 101),
    ] {
        for late in [false, true] {
            for (top_at, fee) in [(Some(3), 1), (Some(1), 0), (Some(1), 1), (None, 1)] {
                let gate = rollover_guard(Some(Decimal::TEN));
                gate.on_equity_at(1_000.into(), 500);
                let mut cache = Cache::default();
                let btc = open_long(&gate, &mut cache, BTC).instrument_id;
                let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
                cache.add_instrument(inst.clone()).unwrap();
                let order = prop("OPEN", ETH, Some(SID), side, "100.00", "1.0000", false);
                gate.admit(std::slice::from_ref(&order)).unwrap();
                let mut fill = add_execution(&mut cache, &inst, &order, None, DAY_NS - 2_000_000);
                fill.commission = Some(Money::new(fee as f64, Currency::USDC()));
                let top = top_at.map(|ms: u64| {
                    let mut q = test_book(inst.id(), bid, ask).quote.unwrap();
                    q.ts_event = UnixNanos::from(DAY_NS - ms * 1_000_000);
                    q.ts_init = q.ts_event;
                    q
                });
                if late {
                    gate.on_mark(btc, 100.into(), DAY_NS);
                }
                for _ in 0..2 {
                    assert!(!gate.on_live_fill_with_quote(&cache, &fill, top.as_ref()));
                }
                if !late {
                    gate.on_mark(btc, 100.into(), DAY_NS);
                }
                let gain = if top.is_some() { 10 } else { 0 };
                let start = 1_000 + gain - fee;
                assert_valuation(&gate, start, 0, 0, false, false);
                assert_eq!(gate.status().peak_equity, Some(start.max(1_000).into()));
                let halt = top.is_some();
                let loss = gain + 1;
                gate.on_mark(inst.id(), next.into(), DAY_NS + 1_000_000);
                assert_valuation(&gate, start, loss, -loss, halt, halt);
                let marks = HashMap::from([(btc, 100.into()), (inst.id(), next.into())]);
                assert!(gate.on_account_valuation((999 - fee).into(), DAY_NS + 2_000_000, &marks));
                assert!(!gate.on_live_fill_with_quote(&cache, &fill, top.as_ref()));
                assert_valuation(&gate, start, loss, -loss, halt, halt);
            }
        }
    }
}

#[test]
fn a_late_addition_preserves_newer_marks_on_both_sides_of_midnight() {
    for price_first in [false, true] {
        let gate = rollover_guard(Some(Decimal::TEN));
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let first = open_long(&gate, &mut cache, ETH);
        let inst =
            crate::test_support::test_perp_instrument(ETH, nautilus_model::types::Currency::USDC());
        let id = inst.id();
        let mut q = test_book(id, "89.00", "91.00").quote.unwrap();
        q.ts_event = UnixNanos::from(DAY_NS - 4_000_000);
        q.ts_init = q.ts_event;
        gate.on_mark(id, 110.into(), DAY_NS - 3_000_000);
        let order = prop(
            "ADD",
            ETH,
            Some(SID),
            OrderSide::Buy,
            "105.00",
            "1.0000",
            false,
        );
        gate.admit(std::slice::from_ref(&order)).unwrap();
        let add = add_execution(&mut cache, &inst, &order, Some(&first), DAY_NS - 1_000_000);
        if price_first {
            gate.on_mark(id, 104.into(), DAY_NS);
        }
        gate.on_live_fill_with_quote(&cache, &add, Some(&q));
        if !price_first {
            gate.on_mark(id, 104.into(), DAY_NS);
        }
        assert_valuation(&gate, 1_015, 12, -12, true, true);
        assert!(gate.on_account_valuation(
            1_003.into(),
            DAY_NS + 1_000_000,
            &HashMap::from([(id, 104.into())])
        ));
        assert!(!gate.on_live_fill_with_quote(&cache, &add, Some(&q)));
        assert_valuation(&gate, 1_015, 12, -12, true, true);
    }
}

#[test]
fn only_a_real_previous_day_close_retires_the_old_market_basis() {
    use nautilus_model::types::Currency;
    for (side, exit_px, reopen_px, start, pnl) in [
        (OrderSide::Buy, "121.00", "120.00", 1_021, -20),
        (OrderSide::Buy, "100.00", "80.00", 1_000, 20),
        (OrderSide::Sell, "121.00", "80.00", 1_021, -20),
        (OrderSide::Sell, "100.00", "120.00", 1_000, 20),
    ] {
        for same_position in [false, true] {
            for first in [None, Some(ETH), Some(BTC)] {
                let gate = rollover_guard(Some(Decimal::TEN));
                gate.on_equity_at(1_000.into(), 500);
                let mut cache = Cache::default();
                let btc = open_long(&gate, &mut cache, BTC).instrument_id;
                let old = open_long(&gate, &mut cache, ETH);
                let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
                let id = inst.id();
                let exit = prop(
                    "EXIT",
                    ETH,
                    Some(SID),
                    OrderSide::Sell,
                    exit_px,
                    "1.0000",
                    true,
                );
                let again = prop("NEW", ETH, Some(SID), side, reopen_px, "1.0000", false);
                gate.admit(std::slice::from_ref(&exit)).unwrap();
                gate.admit(std::slice::from_ref(&again)).unwrap();
                let mut q = test_book(id, "99.00", "101.00").quote.unwrap();
                q.ts_event = UnixNanos::from(DAY_NS + 1_000_000);
                q.ts_init = q.ts_event;
                let early_quote = (first == Some(ETH)).then_some(&q);
                if first == Some(BTC) {
                    gate.on_mark(btc, 100.into(), DAY_NS);
                } else if first == Some(ETH) {
                    gate.on_quote(&q);
                }
                let close = add_execution(&mut cache, &inst, &exit, Some(&old), DAY_NS - 2_000_000);
                assert!(!gate.on_live_fill_with_quote(&cache, &close, early_quote));
                let reopened = add_execution(
                    &mut cache,
                    &inst,
                    &again,
                    same_position.then_some(&close),
                    DAY_NS - 1_000_000,
                );
                gate.on_live_fill_with_quote(&cache, &reopened, early_quote);
                if first != Some(ETH) {
                    gate.on_quote(&q);
                }
                let halt = pnl < 0;
                assert_valuation(&gate, start, -pnl, pnl, halt, halt);
                assert!(gate.on_account_valuation(
                    (start + pnl).into(),
                    DAY_NS + 2_000_000,
                    &HashMap::from([(btc, 100.into()), (id, 100.into())])
                ));
                assert!(!gate.on_live_fill_with_quote(&cache, &reopened, Some(&q)));
                assert_valuation(&gate, start, -pnl, pnl, halt, halt);
            }
        }
    }
}

#[test]
fn a_late_hedge_does_not_retire_the_close_when_net_quantity_reaches_zero() {
    let mut config = rollover_config(Some(Decimal::TEN));
    config
        .per_strategy
        .insert("HEDGE-2".into(), config.per_strategy[SID].clone());
    let gate = VeloRiskGuard::in_memory_with_config(config).unwrap();
    gate.on_equity_at(1_000.into(), 500);
    let mut cache = Cache::default();
    let first = open_long(&gate, &mut cache, ETH);
    let inst =
        crate::test_support::test_perp_instrument(ETH, nautilus_model::types::Currency::USDC());
    let id = inst.id();
    gate.on_mark(id, 110.into(), DAY_NS - 3_000_000);
    gate.on_mark(id, 104.into(), DAY_NS);
    let sell = prop(
        "HEDGE",
        ETH,
        Some("HEDGE-2"),
        OrderSide::Sell,
        "105.00",
        "1.0000",
        false,
    );
    let hedge = add_execution(&mut cache, &inst, &sell, None, DAY_NS - 2_000_000);
    assert!(!gate.on_live_fill(&cache, &hedge));
    assert_valuation(&gate, 1_005, 0, -6, false, false);
    let buy = prop(
        "ADD",
        ETH,
        Some(SID),
        OrderSide::Buy,
        "106.00",
        "1.0000",
        false,
    );
    let add = add_execution(&mut cache, &inst, &buy, Some(&first), DAY_NS - 1_000_000);
    assert!(!gate.on_live_fill(&cache, &add));
    assert_valuation(&gate, 1_009, 6, -12, false, true);
    assert_eq!(gate.status().per_strategy["HEDGE-2"].daily_pnl, 6.into());
    assert!(opening_for(&gate, BTC, "HEDGE-2").is_none());
}

#[test]
fn an_execution_today_does_not_discard_yesterdays_market_close() {
    let gate = rollover_guard(Some(Decimal::TEN));
    gate.on_equity_at(1_000.into(), 500);
    let mut cache = Cache::default();
    let first = open_long(&gate, &mut cache, ETH);
    let inst =
        crate::test_support::test_perp_instrument(ETH, nautilus_model::types::Currency::USDC());
    gate.on_mark(inst.id(), 110.into(), DAY_NS - 1_000_000);
    let exit = prop(
        "CLOSE",
        ETH,
        Some(SID),
        OrderSide::Sell,
        "109.00",
        "1.0000",
        true,
    );
    let close = add_execution(&mut cache, &inst, &exit, Some(&first), DAY_NS);
    assert!(!gate.on_live_fill(&cache, &close));
    assert_valuation(&gate, 1_010, 1, -1, false, false);
    let inner = gate.inner.lock().unwrap();
    assert_eq!(
        inner.ledger.prior_close.as_ref().unwrap().prices[&inst.id()],
        110.into()
    );
}

#[test]
fn a_newer_account_replaces_cash_but_not_the_proven_previous_close() {
    use nautilus_model::types::{Currency, Money};
    for (late, cached) in [(false, false), (false, true), (true, false), (true, true)] {
        for fee in [0, 1] {
            let gate = rollover_guard(Some(Decimal::TEN));
            gate.on_equity_at(1_000.into(), 500);
            let mut cache = Cache::default();
            let first = open_long(&gate, &mut cache, ETH);
            let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
            let id = inst.id();
            gate.on_mark(id, 110.into(), DAY_NS - 3_000_000);
            let order = prop(
                "ADD",
                ETH,
                Some(SID),
                OrderSide::Buy,
                "105.00",
                "1.0000",
                false,
            );
            gate.admit(std::slice::from_ref(&order)).unwrap();
            let pos = first.position_id.unwrap();
            let add = cache_trade(
                &mut cache,
                &inst,
                first.account_id,
                &order,
                (
                    Quantity::from("1.0000"),
                    Some(Money::new(fee as f64, Currency::USDC())),
                ),
                UnixNanos::from(DAY_NS - 1_000_000),
                pos,
            );
            cache.update_position_from_fill(pos, &add).unwrap();
            let equity = (1_003 - fee).into();
            if late {
                assert!(gate.on_account_valuation(
                    equity,
                    DAY_NS,
                    &HashMap::from([(id, 104.into())])
                ));
            }
            if cached {
                gate.set_reconcile_blocking(true);
                for _ in 0..2 {
                    gate.on_cached_fill(&cache, &add);
                    assert_eq!(
                        gate.status().current_equity,
                        Some(if late { equity } else { 1010.into() })
                    );
                }
            } else {
                assert_eq!(gate.on_live_fill(&cache, &add), late);
                if !late {
                    assert!(gate.on_account_valuation(
                        equity,
                        DAY_NS,
                        &HashMap::from([(id, 104.into())])
                    ));
                    gate.set_reconcile_blocking(true);
                }
            }
            assert!(gate.reconcile_blocking());
            assert!(opening_for(&gate, BTC, "OTHER-2").is_some());
            let t = UnixNanos::from(DAY_NS + 2_000_000);
            let mark = MarkPriceUpdate::new(id, Price::from("104.00"), t, t);
            for _ in 0..2 {
                gate.set_reconcile_blocking(true);
                gate.sync_verified_account(
                    &cache,
                    &id.venue,
                    &first.account_id,
                    t.as_millis(),
                    equity,
                    &[mark],
                )
                .unwrap();
                gate.set_reconcile_blocking(false);
                assert!(!gate.on_live_fill(&cache, &add));
                assert_valuation(&gate, 1_015 - fee, 12, -12, true, true);
                assert_eq!(gate.status().peak_equity, Some((1_015 - fee).into()));
                assert_eq!(
                    opening_for(&gate, BTC, "OTHER-2").as_deref(),
                    Some("risk_breach_halted")
                );
            }
        }
    }
}

mod close_limits {
    use super::*;
    use nautilus_model::{
        enums::OmsType,
        types::{Currency, Money},
    };

    const MS: u64 = 1_000_000;
    const OTHER: &str = "OTHER-2";

    // All orders are approved before midnight. Write the fee into both
    // native events only when the delayed execution actually arrives.
    struct Session {
        gate: VeloRiskGuard,
        cache: Cache,
        btc: OrderFilled,
        eth: InstrumentAny,
    }

    impl Session {
        fn new(account: Option<i64>, strategy: Option<i64>) -> Self {
            Self::with_gate(VeloRiskGuard::in_memory(), account, strategy)
        }
        fn with_gate(gate: VeloRiskGuard, account: Option<i64>, strategy: Option<i64>) -> Self {
            gate.on_equity_at(1000.into(), 500);
            for (scope, limit) in [(None, account), (Some(SID), strategy)] {
                if let Some(n) = limit {
                    edit(&gate, scope, n);
                }
            }
            let mut cache = Cache::default();
            let btc = open_long(&gate, &mut cache, BTC);
            let eth = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
            cache.add_instrument(eth.clone()).unwrap();
            gate.on_mark(btc.instrument_id, 91.into(), DAY_NS - 4 * MS);
            Self {
                gate,
                cache,
                btc,
                eth,
            }
        }

        fn order(&self, id: &str, sid: &str) -> ProposedRiskOrder {
            let order = prop(
                id,
                ETH,
                Some(sid),
                OrderSide::Buy,
                "100.00",
                "1.0000",
                false,
            );
            self.gate.admit(std::slice::from_ref(&order)).unwrap();
            order
        }

        fn mark(&self, price: i64, ns: u64) {
            self.gate.on_mark(self.btc.instrument_id, price.into(), ns);
        }

        fn fill(&mut self, order: &ProposedRiskOrder, fee: i64, cached: bool) -> OrderFilled {
            self.execute(order, fee, cached, None)
        }

        fn execute(
            &mut self,
            order: &ProposedRiskOrder,
            fee: i64,
            cached: bool,
            previous: Option<&OrderFilled>,
        ) -> OrderFilled {
            let (position, ts) = match previous {
                Some(f) => (f.position_id.unwrap(), DAY_NS - MS / 2),
                None => (
                    PositionId::from(order.client_order_id.as_str()),
                    DAY_NS - MS,
                ),
            };
            let fill = cache_trade(
                &mut self.cache,
                &self.eth,
                self.btc.account_id,
                order,
                (
                    Quantity::from("1.0000"),
                    Some(Money::new(fee as f64, Currency::USDC())),
                ),
                UnixNanos::from(ts),
                position,
            );
            if let Some(first) = previous {
                assert_ne!(fill.trade_id, first.trade_id);
                self.cache
                    .update_position_from_fill(position, &fill)
                    .unwrap();
            } else {
                self.cache
                    .add_position(&Position::new(&self.eth, fill.clone()), OmsType::Netting)
                    .unwrap();
            }
            if cached {
                self.gate.set_reconcile_blocking(true);
                self.gate.on_cached_fill(&self.cache, &fill);
            } else {
                self.gate.on_live_fill(&self.cache, &fill);
            }
            fill
        }

        fn revoke_image(&self, ns: u64, equity: i64) {
            self.stage_image(ns, equity, 91);
            self.gate.set_reconcile_blocking(true);
            self.gate.set_reconcile_blocking(false);
            assert_eq!(self.recovery_flags(), (false, true));
        }
        fn verify(&self, ns: u64, equity: i64) {
            self.verify_at(ns, equity, 91);
        }

        fn verify_at(&self, ns: u64, equity: i64, price: i64) {
            self.stage_image(ns, equity, price);
            self.gate.set_reconcile_blocking(false);
        }

        fn stage_image(&self, ns: u64, equity: i64, price: i64) {
            self.gate.set_reconcile_blocking(true);
            self.submit_image(ns, equity, price, 100);
        }

        fn submit_image(&self, ns: u64, equity: i64, price: i64, eth: i64) {
            let t = UnixNanos::from(ns);
            let id = self.btc.instrument_id;
            let marks = [
                MarkPriceUpdate::new(id, Price::new(price as f64, 2), t, t),
                MarkPriceUpdate::new(self.eth.id(), Price::new(eth as f64, 2), t, t),
            ];
            self.gate
                .sync_verified_account(
                    &self.cache,
                    &id.venue,
                    &self.btc.account_id,
                    t.as_millis(),
                    equity.into(),
                    &marks,
                )
                .unwrap();
        }

        fn check(&self, start: i64, account: bool, strategy: bool) {
            let status = self.gate.status();
            assert_eq!(status.day_start_equity, Some(start.into()));
            assert_eq!(status.current_equity, Some(start.into()));
            assert_eq!(status.paused, account);
            assert!(!status.recovering);
            if let Some(s) = status.per_strategy.get(SID) {
                assert_eq!(s.daily_pnl, Decimal::ZERO);
                assert_eq!(s.paused, strategy);
            } else {
                assert!(!strategy);
            }
            let global = account.then_some("risk_breach_halted");
            assert_eq!(
                opening_result(&self.gate).as_deref(),
                global.or(strategy.then_some("strategy_halted"))
            );
            assert_eq!(opening_for(&self.gate, BTC, OTHER).as_deref(), global);
        }
    }

    fn edit(g: &VeloRiskGuard, sid: Option<&str>, limit: i64) {
        let commit = g
            .clone()
            .prepare_configuration(
                RiskLimitUpdate {
                    strategy: sid.map(str::to_owned),
                    max_daily_loss: Some(limit.into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        commit().unwrap();
    }

    #[test]
    fn late_fills_use_the_limits_at_close_across_edits_and_rebuilds() {
        for (old, new) in [(Some(10), 19), (Some(19), 10), (None, 10)] {
            for account in [false, true] {
                for cached in [false, true] {
                    for entry in ["mark", "account", "rebuild"] {
                        let mut s = if account {
                            Session::new(old, None)
                        } else {
                            Session::new(None, old)
                        };
                        let order = s.order("ADD", SID);
                        match entry {
                            "mark" => s.mark(91, DAY_NS),
                            "account" => assert!(s.gate.on_account_valuation(
                                991.into(),
                                DAY_NS,
                                &HashMap::from([(s.btc.instrument_id, 91.into())])
                            )),
                            _ => s.verify(DAY_NS, 991),
                        }
                        let scope = (!account).then_some(SID);
                        edit(&s.gate, scope, 15);
                        edit(&s.gate, scope, new);
                        let fill = s.fill(&order, 1, cached);
                        let hit = old == Some(10);
                        if !cached && entry == "mark" {
                            s.check(990, account && hit, !account && hit);
                        } else {
                            assert!(s.gate.reconcile_blocking());
                            assert!(opening_result(&s.gate).is_some());
                        }
                        for ms in [1, 2] {
                            s.verify(DAY_NS + ms * MS, 990);
                            assert!(!s.gate.on_live_fill(&s.cache, &fill));
                            s.check(990, account && hit, !account && hit);
                        }
                        edit(&s.gate, scope, 20);
                        s.check(990, account && hit, !account && hit);
                    }
                }
            }
        }
    }

    #[test]
    fn today_uses_the_new_limit_and_an_edit_cannot_resume_a_real_halt() {
        for (old, new) in [(10, 19), (19, 10)] {
            let mut s = Session::new(Some(old), Some(old));
            let order = s.order("ZERO", SID);
            s.mark(91, DAY_NS);
            edit(&s.gate, None, new);
            edit(&s.gate, Some(SID), new);
            s.fill(&order, 0, false);
            s.mark(81, DAY_NS + MS);
            let hit = new == 10;
            assert_valuation(&s.gate, 991, 10, -10, hit, hit);
            edit(&s.gate, None, 25);
            edit(&s.gate, Some(SID), 25);
            s.mark(91, DAY_NS + 2 * MS);
            s.check(991, hit, hit);
        }
    }

    #[test]
    fn clear_only_retires_the_selected_limits_after_commit() {
        for scope in [None, Some(SID), Some(OTHER)] {
            for committed in [true, false] {
                let mut s = Session::new(Some(10), Some(10));
                edit(&s.gate, Some(OTHER), 10);
                let order = s.order("ADD", SID);
                s.mark(91, DAY_NS);
                let epoch = s.gate.resume_epoch_for(scope).unwrap();
                if !committed {
                    s.gate.set_reconcile_blocking(true);
                    s.gate.set_reconcile_blocking(false);
                }
                assert_eq!(s.gate.clear_at(scope, epoch).is_ok(), committed);
                edit(&s.gate, None, 10);
                edit(&s.gate, Some(SID), 10);
                s.fill(&order, 1, false);
                s.check(
                    990,
                    !committed || scope.is_some(),
                    !committed || scope == Some(OTHER),
                );
            }
        }
    }

    #[test]
    fn only_an_acknowledged_previous_loss_can_suppress_another_late_crossing() {
        for account in [false, true] {
            for action in ["resume", "drop", "failed", "other", "edit"] {
                let mut s = if account {
                    Session::new(Some(10), None)
                } else {
                    Session::new(None, Some(10))
                };
                let order = s.order("MORE", SID);
                // A real breach followed by a rebound before midnight.
                s.mark(90, DAY_NS - 3 * MS);
                s.mark(91, DAY_NS - 2 * MS);
                s.mark(91, DAY_NS);
                s.check(991, account, !account);
                let g = &s.gate;
                match action {
                    "resume" if account => {
                        g.set_paused(false, None).unwrap();
                    }
                    "resume" => {
                        g.set_strategy_paused(SID, false).unwrap();
                    }
                    "other" if account => {
                        g.set_strategy_paused(SID, false).unwrap();
                    }
                    "other" => {
                        g.set_paused(false, None).unwrap();
                    }
                    "edit" => edit(g, (!account).then_some(SID), 19),
                    _ if account => {
                        let mut pending = g.prepare_resume(g.resume_epoch().unwrap()).unwrap();
                        if action == "failed" {
                            pending.commit().unwrap();
                            pending.publish().unwrap();
                            assert!(pending.finish_if_ready(false).is_err());
                        }
                    }
                    _ => {
                        let commit = g
                            .clone()
                            .prepare_configuration(
                                RiskLimitUpdate {
                                    strategy: Some(SID.into()),
                                    ..Default::default()
                                },
                                Some(false),
                            )
                            .unwrap();
                        if action == "failed" {
                            g.set_reconcile_blocking(true);
                            g.set_reconcile_blocking(false);
                            assert!(commit().is_err());
                        }
                    }
                }
                let released = action == "resume";
                s.fill(&order, 2, false);
                s.check(989, account && !released, !account && !released);
                if released {
                    s.mark(81, DAY_NS + MS);
                    assert_eq!(s.gate.is_paused(), account);
                    assert!(opening_result(&s.gate).is_some());
                }
            }
        }
    }

    #[test]
    fn resume_keeps_settling_fees_but_retires_only_the_acknowledged_close() {
        for (cached, late) in [(false, true), (true, true), (true, false)] {
            let mut s = Session::new(Some(10), Some(10));
            let first = s.order("FIRST", SID);
            let rebate = s.order("REBATE", SID);
            let last = s.order("LAST", SID);
            if late {
                s.mark(91, DAY_NS);
            }
            let f = s.fill(&first, 1, cached);
            s.verify(DAY_NS + MS, 990);
            s.check(990, true, true);
            s.gate.set_paused(false, None).unwrap();
            s.check(990, false, true);
            s.gate.set_strategy_paused(SID, false).unwrap();
            s.check(990, false, false);
            // Back above the threshold, then below again. Neither old
            // execution can debit the verified balance a second time.
            s.fill(&rebate, -1, cached);
            s.verify(DAY_NS + 2 * MS, 991);
            s.check(991, false, false);
            let last = s.fill(&last, 2, cached);
            s.verify(DAY_NS + 3 * MS, 989);
            assert!(!s.gate.on_live_fill(&s.cache, &f));
            assert!(!s.gate.on_live_fill(&s.cache, &last));
            s.check(989, false, false);
            {
                let inner = s.gate.inner.lock().unwrap();
                let close = inner.ledger.prior_close.as_ref().unwrap();
                assert_eq!(close.strategies[SID].pnl, Decimal::from(-11));
                assert_eq!(close.strategies[SID].max_daily_loss, None);
                assert_eq!(close.max_daily_loss, None);
            }
            s.mark(81, DAY_NS + 4 * MS);
            assert_valuation(&s.gate, 989, 10, -10, true, true);
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn superseded_strategy_receipt_does_not_retire_the_close() {
        for clear in [true, false] {
            let mut s = Session::new(None, Some(10));
            let order = s.order("LATE", SID);
            s.mark(90, DAY_NS - 3 * MS);
            s.mark(91, DAY_NS - 2 * MS);
            s.mark(91, DAY_NS);
            let once = Mutex::new(Some(s.gate.clone()));
            s.gate.on_persistence_for_test(move |point| {
                if point == "strategy-after" {
                    let g = once.lock().unwrap().take().unwrap();
                    g.set_reconcile_blocking(true);
                    g.set_reconcile_blocking(false);
                }
            });
            let result = if clear {
                s.gate.clear_strategy_limits(SID)
            } else {
                s.gate.set_strategy_paused(SID, false)
            };
            assert!(result.is_err());
            edit(&s.gate, Some(SID), 19);
            s.check(991, false, false);
            s.fill(&order, 1, false);
            s.check(990, false, true);
        }
    }

    #[test]
    fn recovering_from_a_different_halt_does_not_forgive_yesterdays_loss() {
        for cause in ["none", "operator", "drawdown", "today", "rejection"] {
            let mut s = Session::new(Some(10), Some(10));
            let order = s.order("LATE", SID);
            s.mark(91, DAY_NS);
            match cause {
                "operator" => {
                    s.gate.set_paused(true, None).unwrap();
                    s.gate.set_strategy_paused(SID, true).unwrap();
                }
                "drawdown" => {
                    s.gate
                        .configure(
                            RiskLimitUpdate {
                                max_drawdown_pct: Some(Decimal::ONE),
                                ..Default::default()
                            },
                            None,
                        )
                        .unwrap();
                    s.mark(90, DAY_NS + MS);
                    assert!(s.gate.is_paused());
                    s.mark(91, DAY_NS + 2 * MS);
                }
                "today" => {
                    s.mark(81, DAY_NS + MS);
                    assert!(s.gate.set_paused(false, None).is_err());
                    assert!(s.gate.set_strategy_paused(SID, false).is_err());
                    s.mark(91, DAY_NS + 2 * MS);
                }
                "rejection" => {
                    s.gate
                        .configure(
                            RiskLimitUpdate {
                                strategy: Some(SID.into()),
                                max_consecutive_rejections: Some(1),
                                ..Default::default()
                            },
                            None,
                        )
                        .unwrap();
                    let rejected = s.order("REJECTED", SID);
                    s.gate.record_rejection(&rejected.client_order_id);
                    assert!(s.gate.status().per_strategy[SID].paused);
                }
                _ => {}
            }
            s.gate.set_paused(false, None).unwrap();
            s.gate.set_strategy_paused(SID, false).unwrap();
            if cause == "drawdown" {
                s.gate
                    .configure(
                        RiskLimitUpdate {
                            max_drawdown_pct: Some(20.into()),
                            ..Default::default()
                        },
                        None,
                    )
                    .unwrap();
            }
            s.check(991, false, false);
            s.fill(&order, 1, false);
            s.check(990, true, true);
        }
    }

    #[test]
    fn resetting_today_does_not_set_yesterdays_closing_balance() {
        for (old, today) in [(91, 92), (92, 91), (91, 91)] {
            for reset in [true, false] {
                for entry in ["mark", "account", "rebuild"] {
                    for cached in [false, true] {
                        for fee in [0, 1, 2] {
                            let mut s = Session::new(Some(10), Some(10));
                            let order = s.order("ADD", SID);
                            s.mark(old, DAY_NS - 2 * MS);
                            let balance = 900 + today;
                            match entry {
                                "mark" => s.mark(today, DAY_NS),
                                "account" => assert!(s.gate.on_account_valuation(
                                    balance.into(),
                                    DAY_NS,
                                    &HashMap::from([(s.btc.instrument_id, today.into())])
                                )),
                                _ => s.verify_at(DAY_NS, balance, today),
                            }
                            if reset {
                                let st = s.gate.reset_drawdown_watermarks().unwrap();
                                assert_eq!(st.peak_equity, Some(balance.into()));
                                assert_eq!(st.day_start_equity, Some(balance.into()));
                            }
                            let fill = s.fill(&order, fee, cached);
                            let hit = 100 - old + fee >= 10;
                            for ms in [1, 2] {
                                s.verify_at(DAY_NS + ms * MS, balance - fee, today);
                                assert!(!s.gate.on_live_fill(&s.cache, &fill));
                                let start = 900 + old;
                                let end = s
                                    .gate
                                    .inner
                                    .lock()
                                    .unwrap()
                                    .ledger
                                    .prior_close
                                    .as_ref()
                                    .unwrap()
                                    .end;
                                if reset {
                                    assert_eq!(end, Decimal::from(start));
                                    s.assert_review();
                                    assert_eq!(
                                        s.gate.inner.lock().unwrap().ledger.account_loss_day,
                                        None
                                    );
                                    assert_valuation(
                                        &s.gate,
                                        balance,
                                        fee,
                                        today - old,
                                        true,
                                        true,
                                    );
                                    assert_eq!(s.gate.status().peak_equity, Some(balance.into()));
                                    continue;
                                }
                                assert_eq!(end, Decimal::from(start - fee));
                                assert_valuation(
                                    &s.gate,
                                    start - fee,
                                    start - balance,
                                    today - old,
                                    hit,
                                    hit,
                                );
                                assert_eq!(s.gate.status().peak_equity, Some(1000.into()));
                                assert_eq!(
                                    opening_for(&s.gate, BTC, OTHER).as_deref(),
                                    hit.then_some("risk_breach_halted")
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn reset_preserves_the_net_of_cached_executions_at_close() {
        for (old, price, today) in [(92, 101, 94), (91, 99, 90)] {
            let mut s = Session::new(Some(10), Some(10));
            let a = s.order("FIRST", SID);
            let b = prop(
                "CACHED",
                ETH,
                Some(SID),
                OrderSide::Buy,
                &format!("{price}.00"),
                "1.0000",
                false,
            );
            s.gate.admit(std::slice::from_ref(&b)).unwrap();
            let c = s.order("LATE", SID);
            s.mark(old, DAY_NS - 2 * MS);
            let first = s.fill(&a, 0, false);
            // The second execution changes the close by -1 or +1. Published
            // equity stays frozen until the first verified morning balance.
            let second = s.execute(&b, 0, true, Some(&first));
            assert_eq!(s.gate.status().current_equity, Some((900 + old).into()));
            let close = 900 + old + 100 - price;
            let morning = close + today - old;
            s.verify_at(DAY_NS, morning, today);
            assert_eq!(s.gate.status().day_start_equity, Some(close.into()));
            s.gate.reset_drawdown_watermarks().unwrap();
            let last = s.execute(&c, 1, true, Some(&second));
            for ms in [1, 2] {
                s.verify_at(DAY_NS + ms * MS, morning - 1, today);
                assert!(!s.gate.on_live_fill(&s.cache, &last));
                assert_valuation(&s.gate, morning, 1, today - old, true, true);
                s.assert_review();
                let inner = s.gate.inner.lock().unwrap();
                assert_eq!(
                    inner.ledger.prior_close.as_ref().unwrap().end,
                    Decimal::from(close)
                );
            }
        }
    }

    #[cfg(debug_assertions)]
    fn supersede_clear(gate: &VeloRiskGuard, scope: Option<&str>, attempts: usize) {
        let pending = Mutex::new(vec![gate.clone(); attempts]);
        gate.on_persistence_for_test(move |point| {
            if point == "strategy-after"
                && let Some(g) = pending.lock().unwrap().pop()
            {
                g.set_reconcile_blocking(true);
                g.set_reconcile_blocking(false);
            }
        });
        let receipt = gate.clear_at(scope, gate.resume_epoch_for(scope).unwrap());
        assert_eq!(receipt.unwrap_err().code, "risk_committed_superseded");
        assert!(!gate.config().per_strategy.contains_key(SID));
    }

    #[cfg(debug_assertions)]
    #[test]
    fn removed_policy_still_settles_proven_trades_until_clear_is_acknowledged() {
        for scope in [Some(SID), None] {
            for sibling in [false, true] {
                for cached in [false, true] {
                    for (old, new, fee) in [(10, 19, 2), (10, 10, 1), (10, 19, 1), (19, 10, 2)] {
                        for cleared in [false, true] {
                            let mut s = Session::new(None, Some(old));
                            if sibling {
                                edit(&s.gate, Some(OTHER), 30);
                            }
                            let a = s.order("FIRST", SID);
                            let b = s.order("SECOND", SID);
                            s.mark(92, DAY_NS - 2 * MS);
                            s.mark(92, DAY_NS);
                            if cleared {
                                s.gate
                                    .clear_at(scope, s.gate.resume_epoch_for(scope).unwrap())
                                    .unwrap();
                            } else {
                                supersede_clear(&s.gate, scope, 1);
                            }
                            let first = s.fill(&a, fee, cached);
                            {
                                let inner = s.gate.inner.lock().unwrap();
                                let close = inner.ledger.prior_close.as_ref().unwrap();
                                assert_eq!(close.end, Decimal::from(992 - fee));
                                assert_eq!(close.strategies[SID].pnl, Decimal::from(-8 - fee));
                            }
                            let immediate =
                                (!cleared && 8 + fee >= old).then_some("strategy_halted");
                            if !cached {
                                assert_eq!(opening_result(&s.gate).as_deref(), immediate);
                            }
                            s.verify_at(DAY_NS + MS, 992 - fee, 92);
                            assert_eq!(opening_result(&s.gate).as_deref(), immediate);
                            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                            // An unrelated edit must not retire a halt even if
                            // the strategy still has no configuration entry.
                            edit(&s.gate, Some(OTHER), 29);
                            assert_eq!(opening_result(&s.gate).as_deref(), immediate);
                            edit(&s.gate, Some(SID), new);
                            assert_eq!(opening_result(&s.gate).as_deref(), immediate);
                            let second = s.execute(&b, 1, cached, Some(&first));
                            for ms in [2, 3] {
                                s.verify_at(DAY_NS + ms * MS, 991 - fee, 92);
                                assert!(!s.gate.on_live_fill(&s.cache, &second));
                                s.check(991 - fee, false, !cleared && 9 + fee >= old);
                                let inner = s.gate.inner.lock().unwrap();
                                assert_eq!(
                                    inner.ledger.prior_close.as_ref().unwrap().end,
                                    Decimal::from(991 - fee)
                                );
                                let prior =
                                    &inner.ledger.prior_close.as_ref().unwrap().strategies[SID];
                                assert_eq!(prior.pnl, Decimal::from(-9 - fee));
                                assert_eq!(prior.max_daily_loss, (!cleared).then_some(old.into()));
                            }
                        }
                    }
                }
            }
        }
    }

    #[cfg(debug_assertions)]
    #[derive(Debug, Default)]
    struct Opening(AtomicBool);
    #[cfg(debug_assertions)]
    impl OpeningGate for Opening {
        fn close(&self) {}
        fn open(&self) {}
        fn set_strategy_paused(&self, sid: &str, paused: bool) {
            if sid == SID {
                self.0.store(paused, Ordering::SeqCst);
            }
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_retried_clear_releases_only_the_acknowledged_strategy_in_the_gap() {
        for scope in [Some(SID), None] {
            let mut s = Session::new(None, Some(10));
            let opening = Arc::new(Opening::default());
            s.gate.register_opening_gate(opening.clone());
            let a = s.order("A", SID);
            s.mark(91, DAY_NS);
            supersede_clear(&s.gate, scope, 2);
            let unsent = s.order("QUEUED", SID);
            let sibling = s.order("SIBLING", OTHER);
            let exit = prop(
                "EXIT",
                BTC,
                Some(SID),
                OrderSide::Sell,
                "110.00",
                "1.0000",
                true,
            );
            s.gate.admit(std::slice::from_ref(&exit)).unwrap();
            let epoch = s.gate.dispatch_epoch();
            assert!(s.gate.can_dispatch(&unsent.client_order_id, epoch));
            s.fill(&a, 1, false);
            assert!(!s.gate.can_dispatch(&unsent.client_order_id, epoch));
            assert!(s.gate.can_dispatch(&sibling.client_order_id, epoch));
            assert!(s.gate.can_dispatch(&exit.client_order_id, epoch));
            assert!(opening.0.load(Ordering::SeqCst));
            assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
            let retry = s
                .gate
                .clear_at(scope, s.gate.resume_epoch_for(scope).unwrap());
            assert_eq!(retry.unwrap_err().code, "risk_committed_superseded");
            s.gate.clear_strategy_limits(OTHER).unwrap();
            assert!(opening.0.load(Ordering::SeqCst));
            assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
            s.gate
                .clear_at(scope, s.gate.resume_epoch_for(scope).unwrap())
                .unwrap();
            assert_eq!(
                (opening_result(&s.gate), opening.0.load(Ordering::SeqCst)),
                (None, false)
            );
            assert!(!s.gate.can_dispatch(&unsent.client_order_id, epoch));
            assert!(s.gate.can_dispatch(&sibling.client_order_id, epoch));
            assert!(s.gate.can_dispatch(&exit.client_order_id, epoch));
            let fresh = s.order("FRESH", SID);
            assert!(
                s.gate
                    .can_dispatch(&fresh.client_order_id, s.gate.dispatch_epoch())
            );
            edit(&s.gate, Some(SID), 10);
            s.check(990, false, false);
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn retrying_a_strategy_clear_preserves_independent_pauses() {
        let mut s = Session::new(None, Some(10));
        let a = s.order("A", SID);
        s.mark(91, DAY_NS);
        supersede_clear(&s.gate, Some(SID), 1);
        s.fill(&a, 1, false);
        s.gate.set_strategy_paused(OTHER, true).unwrap();
        s.gate.set_paused(true, None).unwrap();
        s.gate.clear_strategy_limits(SID).unwrap();
        assert!(s.gate.is_paused());
        assert!(opening_result(&s.gate).is_some());
        s.gate.set_paused(false, None).unwrap();
        assert_eq!(opening_result(&s.gate), None);
        assert!(opening_for(&s.gate, BTC, OTHER).is_some());
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_strategy_can_resume_an_actual_previous_loss_before_reconfiguration() {
        let mut s = Session::new(None, Some(10));
        let a = s.order("A", SID);
        let b = s.order("B", SID);
        s.mark(91, DAY_NS);
        supersede_clear(&s.gate, Some(SID), 1);
        let unsent = s.order("QUEUED", SID);
        let epoch = s.gate.dispatch_epoch();
        let first = s.fill(&a, 1, false);
        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
        s.gate.set_strategy_paused(SID, false).unwrap();
        assert_eq!(opening_result(&s.gate), None);
        assert!(!s.gate.can_dispatch(&unsent.client_order_id, epoch));
        edit(&s.gate, Some(SID), 10);
        s.execute(&b, 1, false, Some(&first));
        s.check(989, false, false);
        let inner = s.gate.inner.lock().unwrap();
        let old = &inner.ledger.prior_close.as_ref().unwrap().strategies[SID];
        assert_eq!(old.pnl, Decimal::from(-11));
        assert_eq!(old.max_daily_loss, None);
    }

    #[test]
    fn reset_reviews_every_late_round_trip_without_rewriting_the_close() {
        for covered in [true, false] {
            for cached in [false, true] {
                for fee in [0, 1, 2] {
                    let mut s = Session::new(Some(10), None);
                    let buy = s.order("BUY", SID);
                    let sell = prop(
                        "SELL",
                        ETH,
                        Some(SID),
                        OrderSide::Sell,
                        "101.00",
                        "1.0000",
                        false,
                    );
                    s.gate.admit(std::slice::from_ref(&sell)).unwrap();
                    s.mark(92, DAY_NS - 2 * MS);
                    let balance = 993 - 2 * fee;
                    let initial = if covered { balance } else { 992 };
                    s.verify_at(DAY_NS, initial, 92);
                    for _ in 0..2 {
                        let status = s.gate.reset_drawdown_watermarks().unwrap();
                        assert_eq!(status.peak_equity, Some(initial.into()));
                    }
                    let a = s.fill(&buy, fee, cached);
                    assert!(s.gate.status().recovering);
                    let b = s.execute(&sell, fee, true, Some(&a));
                    // A new BTC mark must not look like cash from the ETH legs.
                    for ms in [1, 2] {
                        s.verify_at(DAY_NS + ms * MS, balance - 1, 91);
                        assert!(!s.gate.on_live_fill(&s.cache, &b));
                        let status = s.gate.status();
                        assert!(!status.recovering);
                        assert_eq!(status.day_start_equity, Some(initial.into()));
                        assert_eq!(status.current_equity, Some((balance - 1).into()));
                        assert_eq!(status.peak_equity, Some(initial.max(balance - 1).into()));
                        s.assert_review();
                        assert_eq!(
                            s.gate
                                .inner
                                .lock()
                                .unwrap()
                                .ledger
                                .prior_close
                                .as_ref()
                                .unwrap()
                                .end,
                            Decimal::from(992)
                        );
                    }
                    s.resume_review();
                    assert_eq!(opening_result(&s.gate), None);
                    s.mark(80, DAY_NS + 3 * MS);
                    assert_eq!(
                        opening_for(&s.gate, BTC, OTHER).as_deref(),
                        Some("risk_breach_halted")
                    );
                }
            }
        }
    }

    #[test]
    fn a_verified_balance_supersedes_local_cash_estimates_but_not_the_clock() {
        let mut s = Session::new(Some(11), None);
        let a = s.order("BUY", SID);
        let b = prop(
            "SELL",
            ETH,
            Some(SID),
            OrderSide::Sell,
            "101.00",
            "1.0000",
            false,
        );
        s.gate.admit(std::slice::from_ref(&b)).unwrap();
        s.verify(DAY_NS, 990);
        s.gate.reset_drawdown_watermarks().unwrap();
        let first = s.fill(&a, 1, false);
        s.execute(&b, 1, true, Some(&first));
        s.verify(DAY_NS + MS, 988);
        s.assert_review();
        assert_eq!(s.gate.status().current_equity, Some(988.into()));
        let marks = HashMap::from([(s.btc.instrument_id, 91.into())]);
        assert!(!s.gate.on_account_valuation(990.into(), DAY_NS, &marks));
        assert_eq!(s.gate.status().current_equity, Some(988.into()));
        assert!(
            s.gate
                .on_account_valuation(990.into(), DAY_NS + 2 * MS, &marks)
        );
        s.verify(DAY_NS + 3 * MS, 990);
        s.resume_review();
        s.check(990, false, false);
    }

    #[cfg(debug_assertions)]
    #[test]
    fn only_a_confirmed_receipt_releases_a_continuing_previous_loss() {
        for scope in [Some(SID), None] {
            for reconfigure in [false, true] {
                for resume in [false, true] {
                    let mut s = Session::new(None, Some(10));
                    let opening = Arc::new(Opening::default());
                    s.gate.register_opening_gate(opening.clone());
                    let a = s.order("A", SID);
                    let b = s.order("B", SID);
                    s.mark(91, DAY_NS);
                    supersede_clear(&s.gate, scope, 2);
                    let queued = s.order("UNSENT", SID);
                    let sibling = s.order("SIBLING", OTHER);
                    let exit = prop(
                        "EXIT",
                        BTC,
                        Some(SID),
                        OrderSide::Sell,
                        "110.00",
                        "1.0000",
                        true,
                    );
                    s.gate.admit(std::slice::from_ref(&exit)).unwrap();
                    let epoch = s.gate.dispatch_epoch();
                    let first = s.fill(&a, 1, false);
                    if reconfigure {
                        edit(&s.gate, Some(SID), 19);
                    }
                    let acknowledge = |gate: &VeloRiskGuard| {
                        if resume {
                            gate.set_strategy_paused(SID, false)
                        } else {
                            gate.clear_at(scope, gate.resume_epoch_for(scope).unwrap())
                        }
                    };
                    assert_eq!(
                        acknowledge(&s.gate).unwrap_err().code,
                        "risk_committed_superseded"
                    );
                    assert_eq!(s.gate.config().per_strategy.contains_key(SID), resume);
                    assert!(opening.0.load(Ordering::SeqCst));
                    assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                    assert!(s.gate.can_dispatch(&sibling.client_order_id, epoch));
                    assert!(s.gate.can_dispatch(&exit.client_order_id, epoch));
                    for equity in [990, 989] {
                        if equity == 989 {
                            s.execute(&b, 1, true, Some(&first));
                        }
                        s.verify(DAY_NS + (991 - equity) as u64 * MS, equity);
                        assert!(opening.0.load(Ordering::SeqCst));
                        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
                        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                        let inner = s.gate.inner.lock().unwrap();
                        let close = &inner.ledger.prior_close.as_ref().unwrap().strategies[SID];
                        assert_eq!(close.pnl, Decimal::from(equity - 1000));
                        assert_eq!(close.max_daily_loss, Some(10.into()));
                    }
                    let status = acknowledge(&s.gate).unwrap();
                    assert!(!status.per_strategy.get(SID).is_some_and(|st| st.paused));
                    assert!(!opening.0.load(Ordering::SeqCst));
                    assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                    s.check(989, false, false);
                }
            }
        }
    }

    impl Session {
        fn pair(&self, sid: &str, sell: &str) -> [ProposedRiskOrder; 2] {
            let buy = self.order(&format!("{sid}-B"), sid);
            let sell = prop(
                &format!("{sid}-S"),
                ETH,
                Some(sid),
                OrderSide::Sell,
                sell,
                "1.0000",
                false,
            );
            self.gate.admit(std::slice::from_ref(&sell)).unwrap();
            [buy, sell]
        }

        fn replay_pair(&mut self, orders: &[ProposedRiskOrder; 2], at: u64, fee: i64) {
            let position = PositionId::from(orders[0].client_order_id.as_str());
            for (i, order) in orders.iter().enumerate() {
                let fill = cache_trade(
                    &mut self.cache,
                    &self.eth,
                    self.btc.account_id,
                    order,
                    (
                        Quantity::from("1.0000"),
                        Some(Money::new(fee as f64, Currency::USDC())),
                    ),
                    UnixNanos::from(at + i as u64 * MS),
                    position,
                );
                if i == 0 {
                    self.cache
                        .add_position(&Position::new(&self.eth, fill.clone()), OmsType::Netting)
                        .unwrap();
                } else {
                    self.cache
                        .update_position_from_fill(position, &fill)
                        .unwrap();
                }
                for _ in 0..2 {
                    if self.gate.reconcile_blocking() {
                        self.gate.on_cached_fill(&self.cache, &fill);
                    } else {
                        self.gate.on_live_fill(&self.cache, &fill);
                    }
                }
            }
        }

        fn recovery_flags(&self) -> (bool, bool) {
            let g = self.gate.inner.lock().unwrap();
            (g.reconcile_pending(), g.awaiting_equity)
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_late_strategy_loss_only_updates_its_own_day() {
        for disk in [false, true] {
            for recent_first in [false, true] {
                for prior_recovered in [false, true] {
                    for recent_recovered in [false, true] {
                        for operation in ["clear", "all", "resume"] {
                            for success in [false, true] {
                                check_same_strategy_days(
                                    disk,
                                    recent_first,
                                    prior_recovered,
                                    recent_recovered,
                                    operation,
                                    success,
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[cfg(debug_assertions)]
    fn check_same_strategy_days(
        disk: bool,
        recent_first: bool,
        prior_recovered: bool,
        recent_recovered: bool,
        operation: &str,
        success: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("limits.json")));
        let gate = if disk {
            VeloRiskGuard::with_store(store.clone(), None).unwrap()
        } else {
            VeloRiskGuard::in_memory()
        };
        let mut s = Session::with_gate(gate, None, Some(10));
        let fees = s.pair(SID, if prior_recovered { "102.00" } else { "101.00" });
        let queued = s.order("QUEUED", SID);
        let epoch = s.gate.dispatch_epoch();
        s.mark(91, DAY_NS);
        if recent_first {
            s.mark(81, DAY_NS + MS);
        }
        s.replay_pair(&fees, DAY_NS - 2 * MS, 1);
        let yesterday = 990 + i64::from(prior_recovered);
        if !recent_first {
            s.mark(81, DAY_NS + 2 * MS);
        }
        let px = 81 + i64::from(recent_recovered);
        let equity = yesterday + px - 91;
        s.mark(px, DAY_NS + 3 * MS);
        s.verify_at(DAY_NS + 4 * MS, equity, px);
        {
            let inner = s.gate.inner.lock().unwrap();
            assert_eq!(inner.ledger.strategy_loss_days.get(SID), Some(&1));
            assert_eq!(
                inner.ledger.outstanding_losses.contains_key(SID),
                !prior_recovered
            );
            assert_eq!(
                inner.ledger.prior_close.as_ref().unwrap().strategies[SID].pnl,
                Decimal::from(yesterday - 1000)
            );
        }
        s.mark(px, 2 * DAY_NS);
        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
        if !success {
            let gate = Mutex::new(Some(s.gate.clone()));
            s.gate.on_persistence_for_test(move |point| {
                if point == "strategy-after"
                    && let Some(g) = gate.lock().unwrap().take()
                {
                    g.set_reconcile_blocking(true);
                }
            });
        }
        let result = match operation {
            "all" => s
                .gate
                .clear_at(None, s.gate.resume_epoch_for(None).unwrap()),
            "clear" => s.gate.clear_strategy_limits(SID),
            _ => s.gate.set_strategy_paused(SID, false),
        };
        assert_eq!(
            result.err().map(|e| e.code).as_deref(),
            (!success).then_some("risk_committed_superseded")
        );
        if disk {
            assert_eq!(store.load().unwrap(), s.gate.config());
        }
        assert_eq!(
            s.gate.config().per_strategy.contains_key(SID),
            operation == "resume"
        );
        for i in [1, 2] {
            s.verify_at(2 * DAY_NS + i * MS, equity, px);
            let blocked = !success && (!recent_recovered || !prior_recovered);
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                blocked.then_some("strategy_halted")
            );
            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
            assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
            let exit = prop(
                "EXIT",
                BTC,
                Some(SID),
                OrderSide::Sell,
                "110.00",
                "1.0000",
                true,
            );
            s.gate.admit(std::slice::from_ref(&exit)).unwrap();
            s.gate.release(&exit.client_order_id);
        }
    }

    #[test]
    fn superseded_position_images_leave_both_markets_on_the_committed_basis() {
        let mut s = Session::new(Some(11), Some(11));
        edit(&s.gate, Some(OTHER), 11);
        let long = s.order("HOLD", OTHER);
        let old = s.pair(SID, "101.00");
        s.fill(&long, 0, false);
        s.verify(DAY_NS, 991);
        s.gate.reset_drawdown_watermarks().unwrap();
        s.replay_pair(&old, DAY_NS - 2 * MS, 1);
        s.gate.set_reconcile_blocking(true);
        let t = DAY_NS + MS;
        s.submit_image(t, 990, 61, 130);
        s.submit_image(t + MS, 990, 121, 70);
        // Neither response may publish the other read's attribution.
        for ms in [0, 1] {
            s.gate.confirm_reset_publication(t / MS + ms, t / MS + 2);
        }
        s.gate.set_reconcile_blocking(false);
        assert_eq!(
            opening_result(&s.gate).as_deref(),
            Some("recovery_in_progress")
        );
        assert_eq!(s.gate.status().current_equity, Some(991.into()));
        s.gate.set_reconcile_blocking(true);
        s.submit_image(t + 3 * MS, 992, 88, 105);
        s.gate.confirm_reset_publication(t / MS + 3, t / MS + 4);
        s.gate.set_reconcile_blocking(false);
        let st = s.gate.status();
        assert_eq!(st.current_equity, Some(992.into()));
        assert_eq!(st.day_start_equity, Some(991.into()));
        assert_eq!(st.per_strategy[SID].daily_pnl, Decimal::from(-3));
        assert_eq!(st.per_strategy[OTHER].daily_pnl, Decimal::from(5));
        s.resume_review();
        s.resume_affected();
        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
    }

    #[test]
    fn only_published_prices_can_revalue_a_fill_during_recovery() {
        for initial in [990, 991] {
            for partial in [false, true] {
                for loss in [false, true] {
                    for publish in [false, true] {
                        check_recovery_sale(initial, partial, loss, publish);
                    }
                }
            }
        }
    }

    fn check_recovery_sale(initial: i64, partial: bool, loss: bool, publish: bool) {
        let mut s = Session::new(Some(11), Some(11));
        let old = s.pair(SID, "101.00");
        let gain = s.pair(OTHER, "102.00");
        let size = if partial { "0.5000" } else { "1.0000" };
        let price = match (loss, partial) {
            (false, _) => "91.00",
            (true, true) => "69.00",
            (true, false) => "80.00",
        };
        let sale = prop("REDUCE", BTC, Some(SID), OrderSide::Sell, price, size, true);
        s.gate.admit(std::slice::from_ref(&sale)).unwrap();
        s.verify(DAY_NS, initial);
        s.gate.reset_drawdown_watermarks().unwrap();
        s.replay_pair(&old, DAY_NS - 2 * MS, 1);
        let t = DAY_NS + 5 * MS;
        // Neither a fictitious trough nor a fictitious peak may survive a
        // failed publication. A second candidate must start at the same mark.
        for (ms, px) in [(1, 60), (2, 120)] {
            s.stage_image(DAY_NS + ms * MS, 990 + px - 91, px);
            s.gate.set_reconcile_blocking(true);
            let st = s.gate.status();
            assert_eq!(st.current_equity, Some(initial.into()));
            assert_eq!(st.peak_equity, Some(initial.into()));
            assert_eq!(st.per_strategy[SID].daily_pnl, Decimal::ZERO);
            assert!(!st.per_strategy[SID].paused && st.recovering);
        }
        let px = if loss { 82 } else { 102 };
        s.stage_image(t, 990 + px - 91, px);
        if partial && !publish {
            // A conflicting read fences stale images, not executions that
            // were never included in the committed balance.
            s.submit_image(t + MS, 970, 91, 100);
        }
        if publish {
            s.gate.confirm_reset_publication(t / MS, t / MS);
            s.gate.set_reconcile_blocking(false);
            s.resume_review();
            assert!(s.gate.status().per_strategy[SID].paused);
            s.gate.set_strategy_paused(SID, false).unwrap();
            s.gate.set_reconcile_blocking(true);
            assert_eq!(
                s.gate.status().per_strategy[SID].daily_pnl,
                Decimal::from(px - 91)
            );
        }
        let inst = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
        let pid = s.btc.position_id.unwrap();
        // The delivery may race publication even when the fill predates the read.
        let when = if publish { t + MS } else { t - MS };
        let fill = cache_order_fill(
            &mut s.cache,
            &inst,
            s.btc.account_id,
            &sale,
            Quantity::from(size),
            when.into(),
            pid,
        );
        s.cache.update_position_from_fill(pid, &fill).unwrap();
        s.gate.on_cached_fill(&s.cache, &fill);
        s.gate.confirm_reset_publication(t / MS, t / MS + 2);
        assert!(s.gate.status().recovering);
        assert_eq!(s.gate.status().halt_reason.is_some(), loss);
        if !publish {
            let i = s.gate.inner.lock().unwrap();
            let projected = i.ledger.recovery_equity.unwrap().latest;
            assert_eq!(
                projected - i.ledger.day_start_equity.unwrap(),
                Decimal::from(if loss { -11 } else { 0 })
            );
            if partial {
                assert_eq!(
                    i.ledger.position_mark_px[&s.btc.instrument_id],
                    Decimal::from(91)
                );
            }
        }
        if loss {
            s.replay_pair(&gain, t + 3 * MS, 0);
        }
        for step in [6, 7] {
            s.verify(t + step * MS, if loss { 981 } else { 990 });
            let st = s.gate.status();
            assert!(!st.recovering);
            assert_eq!(st.day_start_equity, Some(initial.into()));
            assert_eq!(
                st.current_equity,
                Some(if loss { 981.into() } else { 990.into() })
            );
            assert_eq!(
                st.peak_equity,
                Some(if publish && !loss {
                    1001.into()
                } else {
                    initial.into()
                })
            );
            assert_eq!(
                st.per_strategy[SID].daily_pnl,
                Decimal::from(if loss { -11 } else { 0 })
            );
            assert_eq!(st.per_strategy[SID].paused, loss || (!publish && step == 6));
            if !publish && step == 6 {
                s.assert_review();
                if !loss {
                    s.resume_review();
                    s.resume_affected();
                }
            }
            assert_eq!(
                opening_for(&s.gate, BTC, OTHER).as_deref(),
                loss.then_some("risk_breach_halted")
            );
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_rebounding_close_cannot_release_an_older_loss_on_a_failed_receipt() {
        for early in [true, false] {
            for crossed in [true, false] {
                for action in ["resume", "clear", "all"] {
                    let mut s = Session::new(None, Some(10));
                    let pair = s.pair(SID, if crossed { "103.00" } else { "102.00" });
                    let queued = s.order("HELD", SID);
                    let epoch = s.gate.dispatch_epoch();
                    s.mark(90, DAY_NS - 3 * MS);
                    s.mark(90, DAY_NS);
                    let px = if crossed { 80 } else { 81 };
                    s.mark(px, DAY_NS + MS);
                    let t = 2 * DAY_NS;
                    if early {
                        s.replay_pair(&pair, t - 2 * MS, 1);
                    }
                    s.mark(px, t);
                    if !early {
                        s.replay_pair(&pair, t - 2 * MS, 1);
                    }
                    s.verify_at(t + MS, 981, px);
                    if action == "resume" {
                        let gate = Mutex::new(Some(s.gate.clone()));
                        s.gate.on_persistence_for_test(move |point| {
                            if point == "strategy-after"
                                && let Some(g) = gate.lock().unwrap().take()
                            {
                                g.set_reconcile_blocking(true);
                            }
                        });
                        assert_eq!(
                            s.gate.set_strategy_paused(SID, false).unwrap_err().code,
                            "risk_committed_superseded"
                        );
                    } else {
                        supersede_clear(&s.gate, (action == "clear").then_some(SID), 1);
                    }
                    for day in [2, 3, 4] {
                        s.verify_at(day * DAY_NS + 2 * MS, 981, px);
                        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
                        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                    }
                    s.gate.set_strategy_paused(OTHER, true).unwrap();
                    if action == "clear" {
                        s.gate.clear_strategy_limits(SID).unwrap();
                    } else {
                        s.gate.set_strategy_paused(SID, false).unwrap();
                    }
                    assert_eq!(opening_result(&s.gate), None);
                    assert!(opening_for(&s.gate, BTC, OTHER).is_some());
                    assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                }
            }
        }
    }

    #[test]
    fn resuming_an_older_loss_retires_only_a_close_that_also_tripped() {
        for touched in [false, true] {
            let mut s = Session::new(None, Some(10));
            let pair = s.pair(SID, "101.00");
            s.mark(90, DAY_NS - 3 * MS);
            s.mark(90, DAY_NS);
            if touched {
                s.mark(80, DAY_NS + MS);
            }
            s.mark(81, DAY_NS + 2 * MS);
            let t = 2 * DAY_NS;
            s.mark(81, t);
            s.gate.set_strategy_paused(SID, false).unwrap();
            assert_eq!(opening_result(&s.gate), None);
            s.replay_pair(&pair, t - 2 * MS, 1);
            s.verify_at(t + MS, 980, 81);
            let gate = &s.gate;
            assert_eq!(
                opening_result(gate).as_deref(),
                (!touched).then_some("strategy_halted")
            );
            assert_eq!(opening_for(gate, BTC, OTHER), None);
            let i = gate.inner.lock().unwrap();
            let prior = &i.ledger.prior_close.as_ref().unwrap().strategies[SID];
            assert_eq!(prior.pnl, Decimal::from(-10));
            assert_eq!(prior.max_daily_loss, (!touched).then_some(10.into()));
        }
    }

    #[test]
    fn recovery_marks_witness_midnight_without_repricing_the_account() {
        let midnight = 2 * DAY_NS;
        for full in [false, true] {
            for px in [0, 91, 110] {
                let mut s = Session::new(Some(11), None);
                let old = s.pair(SID, "101.00");
                s.verify(DAY_NS, 991);
                s.gate.reset_drawdown_watermarks().unwrap();
                s.replay_pair(&old, DAY_NS - 2 * MS, 1);
                s.revoke_image(midnight - 3 * MS, 988);
                s.mark(px, midnight);
                s.mark(100, midnight - 2 * MS);
                assert_eq!(s.gate.status().current_equity, Some(991.into()));
                assert_eq!(s.gate.inner.lock().unwrap().ledger.day_utc_index, Some(1));
                if full {
                    s.verify(midnight - MS, 990);
                } else {
                    let marks = HashMap::from([(s.btc.instrument_id, 91.into())]);
                    assert!(
                        s.gate
                            .on_account_valuation(990.into(), midnight - MS, &marks)
                    );
                }
                assert_eq!(s.gate.inner.lock().unwrap().ledger.day_utc_index, Some(1));
                if px == 0 {
                    s.resume_review();
                } else {
                    assert!(s.gate.status().halt_reason.unwrap().contains("reset cash"));
                }
                s.verify(midnight + MS, 990);
                assert_eq!(s.gate.status().current_equity, Some(990.into()));
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    (px > 0).then_some("risk_breach_halted")
                );
            }
        }
    }

    #[test]
    fn revoked_reset_matches_wait_for_a_fresh_publication() {
        for retry_same_day in [false, true] {
            let mut s = Session::new(Some(11), None);
            let old = s.pair(SID, "101.00");
            let next = s.pair(OTHER, "101.00");
            let d2 = 2 * DAY_NS;
            s.verify(DAY_NS, 991);
            s.gate.reset_drawdown_watermarks().unwrap();
            s.replay_pair(&old, DAY_NS - 2 * MS, 1);
            for ms in [8, 7] {
                s.stage_image(d2 - ms * MS, 990, 91);
                assert_eq!(s.recovery_flags(), (true, true));
                assert_eq!(s.gate.status().current_equity, Some(991.into()));
                s.gate.set_reconcile_blocking(true);
            }
            s.gate.set_reconcile_blocking(false);
            assert_eq!(s.recovery_flags(), (false, true));
            s.revoke_image(d2 - 5 * MS, 988);
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                Some("recovery_in_progress")
            );
            if retry_same_day {
                s.verify(d2 - MS, 990);
                s.resume_review();
            }
            s.replay_pair(&next, d2 + MS, 0);
            for ms in [4, 5] {
                s.verify(d2 + ms * MS, 991);
                assert_eq!(s.gate.status().current_equity, Some(991.into()));
                assert_eq!(s.recovery_flags(), (false, false));
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    (!retry_same_day).then_some("risk_breach_halted")
                );
            }
            if !retry_same_day {
                s.gate.set_paused(false, None).unwrap();
            }
            s.verify(3 * DAY_NS, 991);
            assert_eq!(opening_result(&s.gate), None);
        }
    }

    #[test]
    fn later_same_day_breach_does_not_hide_the_close_being_acknowledged() {
        for prior_cross in [true, false] {
            let mut s = Session::new(None, Some(10));
            let old = s.pair(SID, "101.00");
            let queued = s.order("PENDING", SID);
            let epoch = s.gate.dispatch_epoch();
            s.mark(91, DAY_NS);
            if prior_cross {
                s.mark(81, DAY_NS + MS);
            }
            s.mark(82, DAY_NS + 2 * MS);
            let t = 2 * DAY_NS;
            s.mark(82, t);
            s.mark(72, t + MS);
            assert!(s.gate.set_strategy_paused(SID, false).is_err());
            s.mark(82, t + 2 * MS);
            s.gate.set_strategy_paused(SID, false).unwrap();
            assert_eq!(opening_result(&s.gate), None);
            s.replay_pair(&old, t - 2 * MS, 1);
            for ms in [3, 4] {
                s.verify_at(t + ms * MS, 981, 82);
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    (!prior_cross).then_some("strategy_halted")
                );
                assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                let inner = s.gate.inner.lock().unwrap();
                let close = &inner.ledger.prior_close.as_ref().unwrap().strategies[SID];
                assert_eq!(close.pnl, Decimal::from(-10));
                assert_eq!(close.max_daily_loss, (!prior_cross).then_some(10.into()));
            }
        }
    }

    impl Session {
        fn cached_btc(&mut self, order: &ProposedRiskOrder, ns: u64) {
            self.btc_execution(order, ns, false);
        }

        fn btc_execution(&mut self, order: &ProposedRiskOrder, ns: u64, live: bool) {
            let instrument = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
            let pid = self.btc.position_id.unwrap();
            let fill = cache_order_fill(
                &mut self.cache,
                &instrument,
                self.btc.account_id,
                order,
                Quantity::from("1.0000"),
                ns.into(),
                pid,
            );
            self.cache.update_position_from_fill(pid, &fill).unwrap();
            if live {
                self.gate.on_live_fill(&self.cache, &fill);
            } else {
                self.gate.on_cached_fill(&self.cache, &fill);
            }
            self.gate.on_cached_fill(&self.cache, &fill);
        }

        fn venue_mark(&mut self, id: InstrumentId, mark: i64, ns: u64) {
            let time = UnixNanos::from(ns);
            self.cache
                .add_mark_price(MarkPriceUpdate::new(
                    id,
                    Price::new(mark as f64, 2),
                    time,
                    time,
                ))
                .unwrap();
        }

        fn reset_with_late_cash(&mut self, initial: i64) {
            let old = self.pair(SID, "101.00");
            self.verify(DAY_NS, initial);
            self.gate.reset_drawdown_watermarks().unwrap();
            self.replay_pair(&old, DAY_NS - 2 * MS, 1);
            self.gate.set_reconcile_blocking(true);
        }
    }

    impl Session {
        fn assert_review(&self) {
            let st = self.gate.status();
            assert!(!st.recovering && st.paused);
            assert!(st.halt_reason.unwrap().contains("manual reset"));
            assert_eq!(
                opening_for(&self.gate, BTC, OTHER).as_deref(),
                Some("risk_breach_halted")
            );
        }

        fn resume_review(&self) {
            self.assert_review();
            self.gate.set_paused(false, None).unwrap();
            assert!(!self.gate.status().paused);
        }

        fn resume_affected(&self) {
            assert_eq!(opening_for(&self.gate, BTC, OTHER), None);
            assert_eq!(
                opening_result(&self.gate).as_deref(),
                Some("strategy_halted")
            );
            self.gate.set_strategy_paused(SID, false).unwrap();
            assert_eq!(opening_result(&self.gate), None);
        }

        fn yesterday_add(&self) -> ProposedRiskOrder {
            let add = prop(
                "YESTERDAY",
                BTC,
                Some(SID),
                OrderSide::Buy,
                "91.00",
                "1.0000",
                false,
            );
            self.gate.admit(std::slice::from_ref(&add)).unwrap();
            add
        }

        fn reset_with_drawdown(&self, initial: i64) {
            self.verify(DAY_NS, initial);
            self.gate.reset_drawdown_watermarks().unwrap();
            self.gate
                .configure(
                    RiskLimitUpdate {
                        max_drawdown_pct: Some(1.into()),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
        }
    }

    #[test]
    fn late_size_reanchors_at_verified_equity_before_resume() {
        for dip in [90, 91] {
            let mut s = Session::new(None, None);
            let add = s.yesterday_add();
            let bounce = s.pair(OTHER, "106.00");
            s.reset_with_drawdown(991);
            s.mark(96, DAY_NS + MS);
            s.mark(dip, DAY_NS + 2 * MS);
            s.gate.set_reconcile_blocking(true);
            s.replay_pair(&bounce, DAY_NS + 3 * MS, 0);
            s.cached_btc(&add, DAY_NS - MS);
            let end = 997 + 2 * (dip - 91);
            s.verify_at(DAY_NS + 5 * MS, end, dip);
            assert_eq!(s.gate.status().peak_equity, Some(end.into()));
            s.resume_review();
            assert_eq!(opening_result(&s.gate), None);
            s.mark(85, DAY_NS + 6 * MS);
            assert_eq!(s.gate.status().current_equity, Some(985.into()));
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                Some("risk_breach_halted")
            );
        }
    }

    #[test]
    fn a_temporary_flat_uses_the_published_mark_after_review() {
        for dip in [94, 95] {
            for sell_first in [false, true] {
                let mut s = Session::new(None, None);
                let add = s.yesterday_add();
                let sell = prop(
                    "REDUCE",
                    BTC,
                    Some(SID),
                    OrderSide::Sell,
                    "93.00",
                    "1.0000",
                    true,
                );
                s.gate.admit(std::slice::from_ref(&sell)).unwrap();
                s.reset_with_drawdown(991);
                for (i, price) in [100, dip, 100].into_iter().enumerate() {
                    s.mark(price, DAY_NS + (i as u64 + 1) * MS);
                }
                s.gate.set_reconcile_blocking(true);
                if !sell_first {
                    s.cached_btc(&add, DAY_NS - MS);
                }
                s.cached_btc(&sell, DAY_NS + 4 * MS);
                if sell_first {
                    s.cached_btc(&add, DAY_NS - MS);
                }
                for i in [5, 6] {
                    s.verify_at(DAY_NS + i * MS, 1002, 100);
                    s.assert_review();
                    assert_eq!(s.gate.status().peak_equity, Some(1002.into()));
                    let inner = s.gate.inner.lock().unwrap();
                    assert_eq!(
                        inner.ledger.position_mark_px[&s.btc.instrument_id],
                        Decimal::from(100)
                    );
                    assert_eq!(
                        inner.ledger.net_position_qty[&s.btc.instrument_id],
                        Decimal::ONE
                    );
                }
            }
        }
    }

    #[test]
    fn manual_review_is_independent_of_quote_count_and_repetition() {
        for (moves, size, cash, review) in [
            (127, true, false, true),
            (128, true, false, true),
            (260, false, false, false),
            (260, false, true, true),
        ] {
            let mut s = Session::new(None, None);
            let add = size.then(|| s.yesterday_add());
            let fee = cash.then(|| s.pair(SID, "101.00"));
            s.reset_with_drawdown(991);
            for i in 1..=moves {
                let price = 91 + (i % 2) as i64;
                for j in [0, 1] {
                    s.mark(price, DAY_NS + (2 * i + j) * MS);
                }
            }
            assert_eq!(opening_result(&s.gate), None);
            s.gate.set_reconcile_blocking(true);
            if let Some(add) = add {
                s.cached_btc(&add, DAY_NS - MS);
            }
            if let Some(pair) = fee {
                s.replay_pair(&pair, DAY_NS - 2 * MS, 1);
            }
            assert!(opening_result(&s.gate).is_some());
            let value = if cash { 990 } else { 991 };
            for i in [600, 601] {
                s.verify(DAY_NS + i * MS, value);
                let st = s.gate.status();
                assert!(!st.recovering);
                assert_eq!(st.current_equity, Some(value.into()));
                assert_eq!(st.day_start_equity, Some(991.into()));
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    review.then_some("risk_breach_halted")
                );
                if review {
                    assert!(st.halt_reason.unwrap().contains("manual reset"));
                }
            }
            if review {
                s.gate.set_paused(false, None).unwrap();
                assert_eq!(opening_result(&s.gate), None);
                s.mark(80, DAY_NS + 602 * MS);
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some("risk_breach_halted")
                );
            }
        }
    }

    #[test]
    fn each_new_inventory_batch_requires_its_own_receipt() {
        let mut s = Session::new(None, None);
        let first = s.yesterday_add();
        let second = prop(
            "EXTRA",
            BTC,
            Some(SID),
            OrderSide::Buy,
            "91.00",
            "1.0000",
            false,
        );
        s.gate.admit(std::slice::from_ref(&second)).unwrap();
        s.reset_with_drawdown(991);
        for (i, order) in [first, second].iter().enumerate() {
            let queued = s.order(&format!("QUEUED-{i}"), OTHER);
            let epoch = s.gate.dispatch_epoch();
            let t = DAY_NS + (3 * i as u64 + 1) * MS;
            s.gate.set_reconcile_blocking(true);
            s.cached_btc(order, DAY_NS - (2 - i as u64) * MS);
            s.stage_image(t, 991, 91);
            assert!(s.gate.status().halt_reason.is_none());
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                Some("recovery_in_progress")
            );
            s.gate.confirm_reset_publication(t / MS, t / MS);
            s.gate.set_reconcile_blocking(false);
            s.resume_review();
            s.verify(t + MS, 991);
            assert_eq!(opening_result(&s.gate), None);
            assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
            assert_eq!(
                s.gate.inner.lock().unwrap().ledger.net_position_qty[&s.btc.instrument_id],
                Decimal::from(2 + i)
            );
        }
        s.mark(87, DAY_NS + 7 * MS);
        assert_eq!(s.gate.status().current_equity, Some(979.into()));
        assert_eq!(
            opening_result(&s.gate).as_deref(),
            Some("risk_breach_halted")
        );
    }

    #[test]
    fn resume_keeps_cash_coverage_independent_of_todays_offsetting_profit() {
        for initial in [990, 991] {
            let mut s = Session::new(None, None);
            let fee = s.pair(SID, "101.00");
            let gain = s.pair(OTHER, "101.00");
            s.reset_with_drawdown(initial);
            s.mark(81, DAY_NS + MS);
            s.mark(91, DAY_NS + 2 * MS);
            assert!(s.gate.is_paused());
            s.gate.set_paused(false, None).unwrap();
            for i in 0..512 {
                s.mark(92 - (i % 2) as i64, DAY_NS + (3 + i) * MS);
            }
            s.gate.set_reconcile_blocking(true);
            s.replay_pair(&gain, DAY_NS + 520 * MS, 0);
            s.replay_pair(&fee, DAY_NS - 2 * MS, 1);
            s.verify(DAY_NS + 523 * MS, 991);
            assert_eq!(s.gate.status().day_start_equity, Some(initial.into()));
            s.resume_review();
            s.verify(DAY_NS + 524 * MS, 991);
            assert_eq!(opening_result(&s.gate), None);
            s.mark(80, DAY_NS + 525 * MS);
            assert!(s.gate.is_paused());
        }
    }

    #[test]
    fn equal_equity_can_hide_a_loss_on_a_single_market() {
        let mut s = Session::new(None, None);
        let hold = s.order("HOLD", OTHER);
        s.fill(&hold, 0, false);
        let add = s.yesterday_add();
        s.verify(DAY_NS, 991);
        s.gate.reset_drawdown_watermarks().unwrap();
        edit(&s.gate, None, 6);
        // ETH offsets the first BTC before the second BTC is known.
        let marks = HashMap::from([(s.btc.instrument_id, 85.into()), (s.eth.id(), 106.into())]);
        assert!(s.gate.on_account_valuation(991.into(), DAY_NS + MS, &marks));
        s.verify(DAY_NS + 2 * MS, 991);
        assert!(!s.gate.is_paused());
        s.gate.set_reconcile_blocking(true);
        s.cached_btc(&add, DAY_NS - MS);
        s.verify(DAY_NS + 3 * MS, 991);
        assert_eq!(
            opening_result(&s.gate).as_deref(),
            Some("risk_breach_halted")
        );
    }

    #[test]
    fn unrelated_loss_cannot_prove_an_unmatched_overnight_leg() {
        let mut s = Session::new(None, None);
        let add = s.yesterday_add();
        let close = prop(
            "OLD-EXIT",
            BTC,
            Some(SID),
            OrderSide::Sell,
            "92.00",
            "1.0000",
            true,
        );
        s.gate.admit(std::slice::from_ref(&close)).unwrap();
        let loss = s.pair(OTHER, "101.00");
        s.verify_at(DAY_NS, 990, 90);
        s.gate.reset_drawdown_watermarks().unwrap();
        edit(&s.gate, None, 10);
        s.gate.set_reconcile_blocking(true);
        s.cached_btc(&add, DAY_NS - 2 * MS);
        s.replay_pair(&loss, DAY_NS + MS, 5);
        assert!(s.gate.status().halt_reason.is_none());
        assert_eq!(
            opening_result(&s.gate).as_deref(),
            Some("recovery_in_progress")
        );
        s.cached_btc(&close, DAY_NS - MS);
        s.verify_at(DAY_NS + 4 * MS, 982, 90);
        assert_eq!(s.gate.status().day_start_equity, Some(990.into()));
        s.resume_review();
        assert_eq!(opening_result(&s.gate), None);
    }

    #[test]
    fn a_receipt_does_not_retire_the_reset_window() {
        for after in [true, false] {
            let mut s = Session::new(None, None);
            let add = s.yesterday_add();
            s.verify(DAY_NS, 991);
            s.gate.reset_drawdown_watermarks().unwrap();
            edit(&s.gate, None, 10);
            let (first, second) = if after { (81, 86) } else { (86, 81) };
            for (i, p) in [first, 91, second, 91].into_iter().enumerate() {
                s.mark(p, DAY_NS + (i as u64 + 1) * MS);
                if p == 91 && s.gate.is_paused() {
                    s.gate.set_paused(false, None).unwrap();
                }
            }
            assert_eq!(opening_result(&s.gate), None);
            s.gate.set_reconcile_blocking(true);
            s.cached_btc(&add, DAY_NS - MS);
            s.verify(DAY_NS + 5 * MS, 991);
            s.assert_review();
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                Some("risk_breach_halted")
            );
        }
    }

    #[test]
    fn acknowledged_losses_do_not_repeat_on_covered_fees() {
        for daily in [true, false] {
            for success in [true, false] {
                let mut s = Session::new(None, None);
                let fee = s.pair(SID, "101.00");
                if daily {
                    s.verify(DAY_NS, 990);
                    s.gate.reset_drawdown_watermarks().unwrap();
                    edit(&s.gate, None, 10);
                } else {
                    s.reset_with_drawdown(990);
                }
                s.mark(81, DAY_NS + MS);
                s.mark(91, DAY_NS + 2 * MS);
                assert!(s.gate.is_paused());
                let mut pending = s
                    .gate
                    .prepare_resume(s.gate.resume_epoch().unwrap())
                    .unwrap();
                pending.commit().unwrap();
                pending.publish().unwrap();
                assert_eq!(pending.finish_if_ready(success).is_ok(), success);
                assert_eq!(s.gate.is_paused(), !success);
                s.replay_pair(&fee, DAY_NS - 2 * MS, 1);
                for i in [3, 4] {
                    s.verify(DAY_NS + i * MS, 990);
                    assert_eq!(s.gate.status().peak_equity, Some(990.into()));
                    s.assert_review();
                }
                s.resume_review();
                assert_eq!(opening_result(&s.gate), None);
                s.mark(81, DAY_NS + 5 * MS);
                assert!(s.gate.is_paused());
            }
        }
    }

    #[test]
    fn unmatched_yesterday_lot_never_adds_a_speculative_overnight_loss() {
        for (px, sold, loss, visible_hit) in [
            (90, "80.00", 11, false),
            (92, "81.00", 10, true),
            (91, "80.00", 11, true),
        ] {
            let mut s = Session::new(Some(11), None);
            let add = prop(
                "ADD",
                BTC,
                Some(SID),
                OrderSide::Buy,
                "91.00",
                "1.0000",
                false,
            );
            s.gate.admit(std::slice::from_ref(&add)).unwrap();
            let profit = s.pair(OTHER, "102.00");
            let reset = 900 + px;
            s.verify_at(DAY_NS, reset, px);
            s.gate.reset_drawdown_watermarks().unwrap();
            s.gate.set_reconcile_blocking(true);
            s.cached_btc(&add, DAY_NS - MS);
            let sale = prop(
                "SELL",
                BTC,
                Some(SID),
                OrderSide::Sell,
                sold,
                "1.0000",
                true,
            );
            s.gate.admit(std::slice::from_ref(&sale)).unwrap();
            s.cached_btc(&sale, DAY_NS + MS);
            // Only the visible sale at the committed mark can trigger the
            // daily limit. At 90 the sale loses 10, not a hypothetical 11.
            assert!(s.gate.status().recovering);
            assert_eq!(s.gate.status().halt_reason.is_some(), visible_hit);
            s.replay_pair(&profit, DAY_NS + 2 * MS, 0);
            for i in [4, 5] {
                s.verify_at(DAY_NS + i * MS, reset - loss + 2, px);
                let state = s.gate.status();
                assert_eq!(state.day_start_equity, Some(reset.into()));
                assert_eq!(state.peak_equity, Some(reset.into()));
                assert_eq!(state.current_equity, Some((reset - loss + 2).into()));
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some("risk_breach_halted")
                );
            }
        }
    }

    #[test]
    fn late_increment_requires_review_with_live_or_cached_execution() {
        for price in [90, 91, 92] {
            for live in [true, false] {
                for next in ["unchanged", "mark", "account"] {
                    let mut s = Session::new(None, None);
                    let add = prop(
                        "ADD",
                        BTC,
                        Some(SID),
                        OrderSide::Buy,
                        "91.00",
                        "1.0000",
                        false,
                    );
                    s.gate.admit(std::slice::from_ref(&add)).unwrap();
                    let reset = 900 + price;
                    s.verify_at(DAY_NS, reset, price);
                    s.gate.reset_drawdown_watermarks().unwrap();
                    edit(&s.gate, None, if price == 90 { 1 } else { 2 });
                    match next {
                        "account" => s.verify_at(DAY_NS + MS, 991, 91),
                        "mark" => s.mark(91, DAY_NS + MS),
                        _ => (),
                    }
                    if !live {
                        s.gate.set_reconcile_blocking(true);
                    }
                    s.btc_execution(&add, DAY_NS - MS, live);
                    assert!(opening_for(&s.gate, BTC, OTHER).is_some());
                    for step in [2, 3] {
                        s.verify_at(DAY_NS + step * MS, 991, 91);
                        let st = s.gate.status();
                        assert_eq!(st.day_start_equity, Some(reset.into()));
                        assert_eq!(st.current_equity, Some(991.into()));
                        assert_eq!(st.peak_equity, Some(reset.max(991).into()));
                        assert_eq!(
                            opening_result(&s.gate).as_deref(),
                            Some("risk_breach_halted")
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn late_cash_covers_the_same_ordered_drawdown_in_every_interleaving() {
        // Yesterday's two fees straddle a sale and a rebound in all six orders.
        for (first, second) in [(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)] {
            for initial in [990, 991] {
                let mut s = Session::new(None, None);
                let fees = s.pair(SID, "101.00");
                let bounce = s.pair(OTHER, "112.00");
                let sale = prop(
                    "EXIT",
                    BTC,
                    Some(SID),
                    OrderSide::Sell,
                    "82.00",
                    "1.0000",
                    true,
                );
                s.gate.admit(std::slice::from_ref(&sale)).unwrap();
                s.verify(DAY_NS, initial);
                s.gate.reset_drawdown_watermarks().unwrap();
                s.gate
                    .configure(
                        RiskLimitUpdate {
                            max_drawdown_pct: Some(1.into()),
                            ..Default::default()
                        },
                        None,
                    )
                    .unwrap();
                s.gate.set_reconcile_blocking(true);
                let mut buy = None;
                let mut sold = false;
                for n in 0..4 {
                    if n == first {
                        buy = Some(s.fill(&fees[0], 1, true));
                    } else if n == second {
                        s.execute(&fees[1], 1, true, buy.as_ref());
                    } else if !sold {
                        s.cached_btc(&sale, DAY_NS + MS);
                        sold = true;
                    } else {
                        s.replay_pair(&bounce, DAY_NS + 2 * MS, 0);
                    }
                    if initial == 990 {
                        assert!(s.gate.status().halt_reason.is_none());
                    }
                }
                for n in [4, 5] {
                    s.verify(DAY_NS + n * MS, 993);
                    let st = s.gate.status();
                    assert!(!st.recovering);
                    assert_eq!(st.day_start_equity, Some(initial.into()));
                    assert_eq!(st.current_equity, Some(993.into()));
                    assert_eq!(st.peak_equity, Some(993.into()));
                    s.assert_review();
                }
            }
        }
    }

    #[test]
    fn every_late_batch_needs_review_even_if_equity_recovers() {
        for (initial, price, profit, gain_first) in [
            (991, 82, 2, false),
            (990, 82, 2, false),
            (991, 84, 16, false),
            (990, 80, 12, true),
        ] {
            let mut s = Session::new(None, None);
            let gain = s.pair(OTHER, &format!("{}.00", 100 + profit));
            let sale = prop(
                "SELL",
                BTC,
                Some(SID),
                OrderSide::Sell,
                &format!("{price}.00"),
                "1.0000",
                true,
            );
            s.gate.admit(std::slice::from_ref(&sale)).unwrap();
            s.reset_with_late_cash(initial);
            s.gate
                .configure(
                    RiskLimitUpdate {
                        max_drawdown_pct: Some(1.into()),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
            if gain_first {
                s.replay_pair(&gain, DAY_NS + MS, 0);
            }
            s.cached_btc(&sale, DAY_NS + 3 * MS);
            if !gain_first {
                s.replay_pair(&gain, DAY_NS + 4 * MS, 0);
            }
            let end = 990 + price - 91 + profit;
            let high = initial.max(end);
            for i in [6, 7] {
                s.verify(DAY_NS + i * MS, end);
                let state = s.gate.status();
                assert_eq!(state.day_start_equity, Some(initial.into()));
                assert_eq!(state.peak_equity, Some(high.into()));
                assert_eq!(state.current_equity, Some(end.into()));
                s.assert_review();
            }
        }
    }

    #[test]
    fn published_liquidations_fence_older_private_updates_in_both_directions() {
        let t = DAY_NS + 4 * MS;
        for (published, later, source) in [
            (90, 70, Some(t + 2 * MS)),
            (70, 90, Some(t + 2 * MS)),
            (90, 70, None),
            (70, 90, Some(t - 2 * MS)),
        ] {
            let mut s = Session::new(None, None);
            s.reset_with_late_cash(991);
            let id = s.btc.instrument_id;
            s.gate
                .configure(
                    RiskLimitUpdate {
                        min_liquidation_buffer_bps: Some(500),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
            s.venue_mark(id, 91, t);
            s.stage_image(t, 990, 91);
            let private = |ns| {
                s.gate.update_liquidation_snapshot(
                    HashMap::from([(id, later.into())]),
                    HashMap::from([(id, 91.into())]),
                    ns,
                );
            };
            let floor = source.unwrap_or(t).max(t);
            let times = source.map(|ns| (id, ns)).into_iter().collect();
            let publish = || {
                s.gate.set_liquidation_prices_with_times(
                    HashMap::from([(id, published.into())]),
                    &times,
                );
            };
            private(floor - MS);
            publish();
            s.gate.confirm_reset_publication(t / MS, t / MS);
            s.gate.set_reconcile_blocking(false);
            s.resume_review();
            assert_eq!(
                s.gate.inner.lock().unwrap().ledger.account_sample_ms,
                t / MS
            );
            for (ns, danger) in [(floor - MS, published == 90), (floor + MS, later == 90)] {
                private(ns);
                assert_eq!(
                    opening_for(&s.gate, ETH, OTHER).as_deref(),
                    danger.then_some("liquidation_buffer_breached")
                );
            }
            // A newer private report can also win the race to the active setter.
            publish();
            assert_eq!(
                opening_for(&s.gate, ETH, OTHER).as_deref(),
                (later == 90).then_some("liquidation_buffer_breached")
            );
        }
    }

    #[test]
    fn candidate_liquidations_are_isolated_and_keep_newer_market_evidence() {
        let mut s = Session::new(None, None);
        let hold = s.order("HOLD", OTHER);
        s.fill(&hold, 0, false);
        let btc = s.btc.instrument_id;
        let eth = s.eth.id();
        for (id, mark) in [(btc, 91), (eth, 100)] {
            s.venue_mark(id, mark, DAY_NS);
        }
        let old = s.pair(SID, "101.00");
        s.verify(DAY_NS, 991);
        let safe = HashMap::from([(btc, 70.into()), (eth, 70.into())]);
        s.gate.set_liquidation_prices(safe.clone());
        s.gate.reset_drawdown_watermarks().unwrap();
        s.replay_pair(&old, DAY_NS - 2 * MS, 1);
        s.gate.set_reconcile_blocking(true);
        // The genuine ETH size changes retired its previous private price.
        s.gate.update_liquidation_snapshot(
            HashMap::from([(eth, 70.into())]),
            HashMap::from([(eth, 100.into())]),
            DAY_NS,
        );
        s.gate
            .configure(
                RiskLimitUpdate {
                    min_liquidation_buffer_bps: Some(500),
                    ..Default::default()
                },
                None,
            )
            .unwrap();

        assert!(s.gate.inner.lock().unwrap().liquidation.clear());
        for i in 1..=3 {
            let t = DAY_NS + i * MS;
            s.submit_image(t, if i == 3 { 988 } else { 990 }, 91, 100);
            s.gate.set_liquidation_prices_with_times(
                HashMap::from([(btc, 90.into())]),
                &HashMap::from([(btc, t + 10 * MS)]),
            );
            if i == 1 {
                s.gate.confirm_reset_publication(t / MS - 1, t / MS);
            }
            s.gate.set_reconcile_blocking(true);
            let state = s.gate.inner.lock().unwrap();
            assert!(state.ledger.reset_candidate.is_none());
            assert!(state.liquidation.clear());
            assert!(state.recovering());
            assert_eq!(state.ledger.account_sample_ms, DAY_NS / MS);
        }
        // A newer public mark survives an earlier private update. An
        // independent partial update on ETH survives the full price setter.
        let t = DAY_NS + 4 * MS;
        s.venue_mark(btc, 100, t + 3 * MS);
        let update = |id, price: i64, price_at, mark: i64| {
            s.gate.update_liquidation_snapshot(
                HashMap::from([(id, price.into())]),
                HashMap::from([(id, mark.into())]),
                price_at,
            );
        };
        update(btc, 90, t + MS, 91);
        s.submit_image(t, 990, 91, 100);
        update(eth, 99, t + MS, 100);
        s.gate
            .set_liquidation_prices_with_times(safe, &HashMap::from([(eth, t)]));
        s.gate.confirm_reset_publication(t / MS, t / MS + 4);
        s.gate.set_reconcile_blocking(false);
        s.resume_review();
        let opening = || opening_for(&s.gate, BTC, OTHER);
        assert_eq!(opening().as_deref(), Some("liquidation_buffer_breached"));
        update(eth, 70, t, 100);
        assert_eq!(opening().as_deref(), Some("liquidation_buffer_breached"));
        update(eth, 70, t + 2 * MS, 100);
        assert_eq!(opening(), None);
        // The newer private price on BTC was retained, even though its own
        // mark was older. A partial update of ETH must not have reset it.
        s.mark(91, t + 4 * MS);
        assert_eq!(opening().as_deref(), Some("liquidation_buffer_breached"));
        update(btc, 0, t + 5 * MS, 91);
        assert_eq!(opening().as_deref(), Some("liquidation_price_unavailable"));
        update(btc, 70, t + 6 * MS, 91);
        assert_eq!(opening(), None);
    }

    #[test]
    fn liquidation_floor_covers_positions_discovered_only_in_the_new_image() {
        let mut s = Session::new(None, None);
        let buy = s.order("NEW", OTHER);
        s.reset_with_late_cash(991);
        let btc = s.btc.instrument_id;
        let eth = s.eth.id();
        let t = DAY_NS + 4 * MS;
        s.venue_mark(btc, 91, t);
        s.venue_mark(eth, 100, t);
        let fill = cache_order_fill(
            &mut s.cache,
            &s.eth,
            s.btc.account_id,
            &buy,
            Quantity::from("1.0000"),
            (t - MS).into(),
            PositionId::from("NEW"),
        );
        s.cache
            .add_position(&Position::new(&s.eth, fill), OmsType::Netting)
            .unwrap();
        s.gate
            .configure(
                RiskLimitUpdate {
                    min_liquidation_buffer_bps: Some(500),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        // The new image adds 100 of marked inventory without changing cash.
        s.submit_image(t, 1090, 91, 100);
        assert!(
            !s.gate
                .inner
                .lock()
                .unwrap()
                .ledger
                .net_position_qty
                .contains_key(&eth)
        );
        s.gate.set_liquidation_prices_with_times(
            HashMap::from([(btc, 70.into())]),
            &HashMap::from([(btc, t + 5 * MS), (eth, t + 2 * MS)]),
        );
        s.gate.confirm_reset_publication(t / MS, t / MS);
        s.gate.set_reconcile_blocking(false);
        s.resume_review();
        assert!(
            s.gate
                .inner
                .lock()
                .unwrap()
                .ledger
                .net_position_qty
                .contains_key(&eth)
        );
        for (at, expected) in [
            (t - MS, Some("liquidation_price_unavailable")),
            (t + MS, Some("liquidation_price_unavailable")),
            (t + 3 * MS, None),
        ] {
            s.gate.update_liquidation_snapshot(
                HashMap::from([(eth, 70.into())]),
                HashMap::from([(eth, 100.into())]),
                at,
            );
            assert_eq!(opening_result(&s.gate).as_deref(), expected);
        }
    }

    #[test]
    fn an_intervening_fill_or_a_different_receipt_invalidates_a_reset_candidate() {
        let d2 = 2 * DAY_NS;
        for fill in [false, true] {
            let mut s = Session::new(Some(11), None);
            let old = s.pair(SID, "101.00");
            let next = s.pair(OTHER, "101.00");
            s.verify(DAY_NS, 991);
            s.gate.reset_drawdown_watermarks().unwrap();
            s.replay_pair(&old, DAY_NS - 2 * MS, 1);
            let sample = d2 - 6 * MS;
            s.stage_image(sample, 990, 91);
            if fill {
                s.replay_pair(&next, d2 - 4 * MS, 0);
            } else {
                s.gate
                    .confirm_reset_publication(sample / MS - 1, sample / MS + 1);
            }
            s.gate
                .confirm_reset_publication(sample / MS, sample / MS + 2);
            s.gate.set_reconcile_blocking(false);
            assert_eq!(s.recovery_flags(), (false, true));
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                Some("recovery_in_progress")
            );
            s.verify(d2 + MS, 990 + i64::from(fill));
            assert_eq!(s.recovery_flags(), (false, false));
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                Some("risk_breach_halted")
            );
        }
    }

    #[test]
    fn reset_cash_crossing_midnight_needs_a_verified_balance_and_operator_receipt() {
        for (account, strategy) in [(Some(11), None), (None, Some(11)), (Some(11), Some(11))] {
            for covered in [false, true] {
                for fee in [0, 1] {
                    let mut s = Session::new(account, strategy);
                    let old = s.pair(OTHER, "101.00");
                    let next = s.pair(SID, "101.00");
                    let queued = s.order("QUEUED", SID);
                    let epoch = s.gate.dispatch_epoch();
                    let initial = if covered { 990 } else { 991 };
                    s.verify(DAY_NS, initial);
                    s.gate.reset_drawdown_watermarks().unwrap();
                    let stale = s.gate.resume_epoch().unwrap();
                    s.replay_pair(&old, DAY_NS - 2 * MS, 1);
                    let midnight = 2 * DAY_NS;
                    s.revoke_image(midnight, 988);
                    s.gate.on_equity_update(990.into());
                    s.revoke_image(midnight + MS, 988);
                    assert_eq!(s.recovery_flags(), (false, true));
                    assert_eq!(s.gate.status().current_equity, Some(initial.into()));
                    assert_eq!(
                        s.gate.reset_drawdown_watermarks().unwrap_err().code,
                        "recovery_in_progress"
                    );
                    assert_eq!(
                        s.gate.set_paused(false, None).unwrap_err().code,
                        "recovery_in_progress"
                    );
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("recovery_in_progress")
                    );
                    s.replay_pair(&next, midnight + 2 * MS, fee);
                    let balance = 991 - 2 * fee;
                    for ms in [4, 5] {
                        s.verify(midnight + ms * MS, balance);
                        assert_eq!(s.recovery_flags(), (false, false));
                        let st = s.gate.status();
                        assert!(!st.recovering && st.paused);
                        assert!(!s.gate.inner.lock().unwrap().ledger.pending_reset());
                        assert_eq!(st.current_equity, Some(balance.into()));
                        assert!(st.halt_reason.unwrap().contains("reset cash"));
                        for sid in [SID, OTHER] {
                            assert_eq!(
                                opening_for(&s.gate, BTC, sid).as_deref(),
                                Some("risk_breach_halted")
                            );
                        }
                    }
                    assert!(s.gate.prepare_resume(stale).is_err());
                    s.mark(90, midnight + 6 * MS);
                    assert_eq!(s.gate.status().current_equity, Some((balance - 1).into()));
                    if covered {
                        edit(&s.gate, None, 100);
                        s.gate.reset_drawdown_watermarks().unwrap();
                    }
                    s.gate.set_strategy_paused(OTHER, true).unwrap();
                    let mut pending = s
                        .gate
                        .prepare_resume(s.gate.resume_epoch().unwrap())
                        .unwrap();
                    pending.commit().unwrap();
                    pending.publish().unwrap();
                    assert!(pending.finish_if_ready(false).is_err());
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("risk_breach_halted")
                    );
                    s.gate.set_paused(false, None).unwrap();
                    assert_eq!(opening_result(&s.gate), None);
                    assert_eq!(
                        opening_for(&s.gate, BTC, OTHER).as_deref(),
                        Some("strategy_halted")
                    );
                    assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                }
            }
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn rejection_and_inferred_exit_do_not_replace_an_unacknowledged_daily_loss() {
        for cause in ["reject", "cache", "snapshot"] {
            for action in ["clear", "all", "resume"] {
                for success in [false, true] {
                    let mut s = Session::new(None, Some(10));
                    let a = s.order("LATE", SID);
                    let queued = s.order("QUEUED", SID);
                    let epoch = s.gate.dispatch_epoch();
                    if cause == "reject" {
                        s.gate
                            .configure(
                                RiskLimitUpdate {
                                    strategy: Some(SID.into()),
                                    max_consecutive_rejections: Some(2),
                                    ..Default::default()
                                },
                                None,
                            )
                            .unwrap();
                        let r = s.order("REJECTED", SID);
                        s.gate.on_order_rejected(&r.client_order_id);
                    }
                    s.mark(90, DAY_NS - 3 * MS);
                    if cause == "reject" {
                        s.gate
                            .configure(
                                RiskLimitUpdate {
                                    strategy: Some(SID.into()),
                                    max_consecutive_rejections: Some(1),
                                    ..Default::default()
                                },
                                None,
                            )
                            .unwrap();
                    } else {
                        let t = UnixNanos::from(DAY_NS - 2 * MS);
                        let exit = OrderFilled {
                            reconciliation: true,
                            order_side: OrderSide::Sell,
                            last_px: Price::from("90.00"),
                            trade_id: TradeId::from("RECOVERY"),
                            client_order_id: ClientOrderId::from("UNKNOWN"),
                            ts_event: t,
                            ts_init: t,
                            ..s.btc.clone()
                        };
                        s.gate.set_reconcile_blocking(true);
                        assert!(
                            s.cache
                                .update_position_from_fill(s.btc.position_id.unwrap(), &exit)
                                .unwrap()
                                .is_closed()
                        );
                        if cause == "cache" {
                            s.gate.on_cached_fill(&s.cache, &exit);
                        }
                    }
                    s.verify_at(DAY_NS - MS, 990, 90);
                    assert_eq!(
                        s.gate.status().per_strategy[SID].daily_pnl,
                        Decimal::from(-10)
                    );
                    s.verify_at(DAY_NS, 990, 90);
                    if !success {
                        let pending = Mutex::new(Some(s.gate.clone()));
                        s.gate.on_persistence_for_test(move |point| {
                            if point == "strategy-after"
                                && let Some(g) = pending.lock().unwrap().take()
                            {
                                g.set_reconcile_blocking(true);
                            }
                        });
                    }
                    let receipt = match action {
                        "resume" => s.gate.set_strategy_paused(SID, false),
                        "all" => s
                            .gate
                            .clear_at(None, s.gate.resume_epoch_for(None).unwrap()),
                        _ => s.gate.clear_strategy_limits(SID),
                    };
                    assert_eq!(
                        receipt.err().map(|e| e.code).as_deref(),
                        (!success).then_some("risk_committed_superseded")
                    );
                    assert_eq!(
                        s.gate.config().per_strategy.contains_key(SID),
                        action == "resume"
                    );
                    for i in [1_i64, 2] {
                        if i == 2 {
                            s.fill(&a, 1, true);
                        }
                        s.verify_at(DAY_NS + i.unsigned_abs() * MS, 991 - i, 90);
                        assert_eq!(
                            opening_result(&s.gate).as_deref(),
                            (!success).then_some("strategy_halted")
                        );
                        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                        assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                        let inner = s.gate.inner.lock().unwrap();
                        let old = &inner.ledger.prior_close.as_ref().unwrap().strategies[SID];
                        assert_eq!(old.pnl, Decimal::from(-9 - i));
                        assert_eq!(old.max_daily_loss, (!success).then_some(10.into()));
                    }
                }
            }
        }
    }

    #[test]
    fn equal_cash_flows_on_different_days_have_independent_execution_ids() {
        for reset in [true, false] {
            for today_first in [false, true] {
                for (fee, price, net) in [(1, "101.00", -1), (0, "101.00", 1), (1, "104.00", 2)] {
                    let mut s = Session::new(Some(10), None);
                    let old = s.pair(SID, "101.00");
                    let new = s.pair(OTHER, price);
                    s.mark(92, DAY_NS - 4 * MS);
                    let start = 993 - 2 * fee;
                    s.verify_at(DAY_NS, start, 92);
                    if reset {
                        s.gate.reset_drawdown_watermarks().unwrap();
                    }
                    let total = start + net;
                    s.verify_at(DAY_NS + 3 * MS, total, 92);
                    if today_first {
                        s.replay_pair(&new, DAY_NS + MS, fee);
                    }
                    s.replay_pair(&old, DAY_NS - 2 * MS, fee);
                    if !today_first {
                        s.verify_at(DAY_NS + 4 * MS, total, 92);
                        if reset {
                            s.assert_review();
                        }
                        s.replay_pair(&new, DAY_NS + MS, fee);
                    }
                    for i in [5, 6] {
                        s.verify_at(DAY_NS + i * MS, total, 92);
                        assert_eq!(s.recovery_flags(), (false, false));
                        assert_eq!(s.gate.status().day_start_equity, Some(start.into()));
                        assert_eq!(s.gate.status().current_equity, Some(total.into()));
                    }
                    if reset {
                        s.resume_review();
                        assert_eq!(opening_result(&s.gate), None);
                    }
                    s.mark(83, DAY_NS + 7 * MS);
                    assert_eq!(
                        opening_for(&s.gate, BTC, OTHER).as_deref(),
                        (net < 0).then_some("risk_breach_halted")
                    );
                }
            }
        }
    }

    #[test]
    fn cached_trades_in_the_verification_gap_complete_the_close_once() {
        // The reset can cover both trips, only the first, or neither.
        for initial in [989, 990, 991] {
            for rearm in [true, false] {
                for limit in [11, 12] {
                    let mut s = Session::new(Some(limit), None);
                    let first = s.pair(SID, "101.00");
                    let next = s.pair(OTHER, "101.00");
                    s.verify(DAY_NS, initial);
                    s.gate.reset_drawdown_watermarks().unwrap();
                    assert_eq!(s.recovery_flags(), (false, false));
                    s.gate.set_reconcile_blocking(true);
                    assert_eq!(s.recovery_flags(), (true, false));
                    s.replay_pair(&first, DAY_NS - 4 * MS, 1);
                    assert_eq!(s.recovery_flags(), (true, true));
                    s.revoke_image(DAY_NS + MS, initial - 2);
                    assert_eq!(s.recovery_flags(), (false, true));
                    assert_eq!(s.gate.status().current_equity, Some(initial.into()));
                    if rearm {
                        s.gate.set_reconcile_blocking(true);
                    }
                    s.replay_pair(&next, DAY_NS - 2 * MS, 1);
                    for ms in [2, 3] {
                        s.verify(DAY_NS + ms * MS, 989);
                        assert_eq!(s.recovery_flags(), (false, false));
                        if ms == 2 {
                            s.resume_review();
                        }
                        assert_eq!(opening_result(&s.gate), None);
                        let st = s.gate.status();
                        assert_eq!(st.day_start_equity, Some(initial.into()));
                        assert_eq!(st.current_equity, Some(989.into()));
                        let g = s.gate.inner.lock().unwrap();
                        assert_eq!(
                            g.ledger.prior_close.as_ref().unwrap().end,
                            Decimal::from(991)
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn incomplete_images_cannot_expire_at_the_next_utc_boundary() {
        for full in [false, true] {
            for strategy in [None, Some(50)] {
                let mut s = Session::new(Some(11), strategy);
                let old = s.pair(SID, "101.00");
                s.verify(DAY_NS, 990);
                s.gate.reset_drawdown_watermarks().unwrap();
                s.replay_pair(&old, DAY_NS - 2 * MS, 1);
                s.revoke_image(2 * DAY_NS - MS, 988);
                let marks = HashMap::from([(s.btc.instrument_id, 91.into())]);
                for ms in [0, 1] {
                    if full {
                        s.revoke_image(2 * DAY_NS + ms * MS, 988);
                    } else {
                        assert!(!s.gate.on_account_valuation(
                            988.into(),
                            2 * DAY_NS + ms * MS,
                            &HashMap::new()
                        ));
                    }
                    assert_eq!(s.recovery_flags(), (false, true));
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("recovery_in_progress")
                    );
                    assert_eq!(s.gate.inner.lock().unwrap().ledger.day_utc_index, Some(1));
                }
                if full {
                    s.verify(2 * DAY_NS + 2 * MS, 990);
                } else {
                    assert!(
                        s.gate
                            .on_account_valuation(990.into(), 2 * DAY_NS + 2 * MS, &marks)
                    );
                }
                // Cash is verified, but it was still unresolved at the second
                // midnight. A successful account resume must precede release.
                s.check(990, true, strategy.is_some());
                assert!(s.gate.status().halt_reason.unwrap().contains("reset cash"));
                s.gate.set_paused(false, None).unwrap();
                if strategy.is_some() {
                    s.resume_affected();
                }
                s.check(990, false, false);
                assert_eq!(s.gate.inner.lock().unwrap().ledger.day_utc_index, Some(2));
            }
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_rebate_after_a_superseded_clear_cannot_open_the_strategy_gate() {
        let mut s = Session::new(None, Some(10));
        let fee = s.order("DEBIT", SID);
        let rebate = s.order("CREDIT", SID);
        s.mark(91, DAY_NS);
        let first = s.fill(&fee, 1, false);
        supersede_clear(&s.gate, Some(SID), 1);
        s.execute(&rebate, -1, true, Some(&first));
        s.verify(DAY_NS + MS, 991);
        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
        s.gate.set_strategy_paused(SID, false).unwrap();
        assert_eq!(opening_result(&s.gate), None);
    }

    #[cfg(debug_assertions)]
    #[test]
    fn todays_rebound_cannot_acknowledge_a_continuing_previous_loss() {
        for action in ["clear", "all", "resume"] {
            for loss_first in [false, true] {
                for success in [false, true] {
                    let mut s = Session::new(None, Some(10));
                    let first = s.order("FIRST", SID);
                    let queued = s.order("QUEUED", SID);
                    let epoch = s.gate.dispatch_epoch();
                    s.mark(91, DAY_NS);
                    if loss_first {
                        s.fill(&first, 1, false);
                    }
                    s.mark(81, DAY_NS + MS);
                    s.mark(91, DAY_NS + 2 * MS);
                    if !loss_first {
                        s.fill(&first, 1, false);
                    }
                    assert_eq!(s.gate.status().per_strategy[SID].daily_pnl, Decimal::ZERO);
                    if !success {
                        let pending = Mutex::new(Some(s.gate.clone()));
                        s.gate.on_persistence_for_test(move |point| {
                            if point == "strategy-after"
                                && let Some(g) = pending.lock().unwrap().take()
                            {
                                g.set_reconcile_blocking(true);
                            }
                        });
                    }
                    let result = match action {
                        "resume" => s.gate.set_strategy_paused(SID, false),
                        "all" => s
                            .gate
                            .clear_at(None, s.gate.resume_epoch_for(None).unwrap()),
                        _ => s.gate.clear_strategy_limits(SID),
                    };
                    assert_eq!(
                        result.err().map(|e| e.code).as_deref(),
                        (!success).then_some("risk_committed_superseded")
                    );
                    s.verify(DAY_NS + 3 * MS, 990);
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        (!success).then_some("strategy_halted")
                    );
                    assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                    assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                    if !success {
                        s.mark(91, 2 * DAY_NS);
                        s.gate.set_strategy_paused(OTHER, true).unwrap();
                        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
                        let st = s.gate.set_strategy_paused(SID, false).unwrap();
                        assert!(!st.per_strategy[SID].paused);
                        assert_eq!(opening_result(&s.gate), None);
                        assert!(opening_for(&s.gate, BTC, OTHER).is_some());
                        assert!(!s.gate.can_dispatch(&queued.client_order_id, epoch));
                    }
                }
            }
        }
    }

    #[test]
    fn a_prior_balance_between_late_legs_does_not_prove_coverage() {
        for offset in [1, 2, 3] {
            for initial in [990, 991] {
                let mut s = Session::new(None, Some(10));
                let pair = s.pair(SID, "101.00");
                s.verify(DAY_NS - offset * MS, 991);
                s.verify(DAY_NS, initial);
                s.gate.reset_drawdown_watermarks().unwrap();
                s.gate.set_reconcile_blocking(true);
                s.replay_pair(&pair, DAY_NS - 3 * MS, 1);
                assert!(!s.gate.status().per_strategy[SID].paused);
                assert!(s.gate.status().recovering);
                s.verify(DAY_NS + MS, 990);
                s.resume_review();
                assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                s.resume_affected();
                s.verify(DAY_NS + 2 * MS, 990);
                assert_eq!(s.gate.status().day_start_equity, Some(initial.into()));
                assert_eq!(
                    s.gate
                        .inner
                        .lock()
                        .unwrap()
                        .ledger
                        .prior_close
                        .as_ref()
                        .unwrap()
                        .end,
                    Decimal::from(991)
                );
            }
        }
    }

    impl Session {
        fn btc_order(
            &self,
            name: &str,
            side: OrderSide,
            price: &str,
            size: &str,
        ) -> ProposedRiskOrder {
            let order = prop(name, BTC, Some(SID), side, price, size, false);
            self.gate.admit(std::slice::from_ref(&order)).unwrap();
            order
        }

        fn write_btc(
            &mut self,
            order: &ProposedRiskOrder,
            size: &str,
            ns: u64,
            reported: bool,
        ) -> OrderFilled {
            let instrument = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
            let pos = self.btc.position_id.unwrap();
            let fill = cache_execution(
                &mut self.cache,
                &instrument,
                self.btc.account_id,
                order,
                (Quantity::from(size), None, reported),
                ns.into(),
                pos,
            );
            self.cache.update_position_from_fill(pos, &fill).unwrap();
            fill
        }

        fn start_review(&self, eq: i64) {
            self.verify(DAY_NS, eq);
            self.gate.reset_drawdown_watermarks().unwrap();
            edit(&self.gate, Some(SID), 10);
            self.gate.set_reconcile_blocking(true);
        }
    }

    #[test]
    fn opening_short_after_the_remaining_half_lot_cannot_close_it_twice() {
        for sold in ["81.00", "71.00"] {
            let mut s = Session::new(None, None);
            let q = "0.5000";
            let a = s.btc_order("S", OrderSide::Sell, "105.00", q);
            let x = s.btc_order("X", OrderSide::Sell, sold, q);
            let y = s.btc_order("Y", OrderSide::Sell, "81.00", q);
            let c = s.btc_order("C", OrderSide::Buy, "69.00", q);
            s.start_review(998);
            let true_hit = sold == "71.00";
            for (o, at) in [
                (&a, DAY_NS - MS),
                (&x, DAY_NS + MS),
                (&y, DAY_NS + 2 * MS),
                (&c, DAY_NS + 3 * MS),
            ] {
                let f = s.write_btc(o, q, at, false);
                s.gate.on_cached_fill(&s.cache, &f);
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some("recovery_in_progress")
                );
            }
            let end = if true_hit { 994 } else { 999 };
            s.verify(DAY_NS + 4 * MS, end);
            s.assert_review();
            let st = &s.gate.status().per_strategy[SID];
            assert_eq!(st.daily_pnl, Decimal::from(end - 998));
            assert!(st.paused);
            s.resume_review();
            s.resume_affected();
        }
    }

    #[test]
    fn a_disputed_close_cannot_consume_an_independent_rejection() {
        for d2 in [false, true] {
            for reject in [false, true] {
                for ack in [false, true] {
                    let mut s = Session::new(None, None);
                    let sell = s.btc_order("S", OrderSide::Sell, "105.00", "1.0000");
                    let x = s.btc_order("X", OrderSide::Sell, "81.00", "1.0000");
                    let c = s.btc_order("C", OrderSide::Buy, "78.00", "1.0000");
                    s.verify(DAY_NS, 1005);
                    s.gate.reset_drawdown_watermarks().unwrap();
                    edit(&s.gate, Some(SID), 10);
                    s.gate
                        .configure(
                            RiskLimitUpdate {
                                strategy: Some(SID.into()),
                                max_consecutive_rejections: Some(1),
                                ..Default::default()
                            },
                            None,
                        )
                        .unwrap();
                    let r = s.order("REJECT", SID);
                    let a = s.order("NEXT", SID);
                    s.gate.set_reconcile_blocking(true);
                    s.cached_btc(&sell, DAY_NS - MS);
                    s.cached_btc(&x, DAY_NS + MS);
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("recovery_in_progress")
                    );
                    s.cached_btc(&c, DAY_NS + 2 * MS);
                    if reject {
                        for _ in 0..2 {
                            s.gate.on_order_rejected(&r.client_order_id);
                            let st = &s.gate.status().per_strategy[SID];
                            assert_eq!(st.consecutive_rejections, 1);
                            assert!(
                                st.halt_reason
                                    .as_ref()
                                    .unwrap()
                                    .contains("consecutive order rejections")
                            );
                        }
                    }
                    if ack {
                        s.gate.on_order_accepted(&a.client_order_id);
                        s.gate.on_order_accepted(&a.client_order_id);
                    }
                    let t = if d2 { 2 * DAY_NS } else { DAY_NS };
                    s.stage_image(t + 3 * MS, 1008, 91);
                    let stamp = t / MS;
                    // A mismatched receipt revokes the image. A second
                    // receipt for the original read cannot publish it.
                    for ms in [stamp + 2, stamp + 3] {
                        s.gate.confirm_reset_publication(ms, stamp + 4);
                        let st = s.gate.status();
                        assert!(st.recovering);
                        assert_eq!(st.per_strategy[SID].paused, reject);
                        assert_eq!(
                            opening_for(&s.gate, BTC, OTHER).as_deref(),
                            Some("recovery_in_progress")
                        );
                    }
                    s.verify(t + 5 * MS, 1008);
                    let st = &s.gate.status().per_strategy[SID];
                    assert_eq!(st.daily_pnl, Decimal::from(if d2 { 0 } else { 3 }));
                    assert!(st.paused);
                    assert_eq!(st.consecutive_rejections, u32::from(reject && !ack));
                    s.resume_review();
                    assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                    assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
                    if reject {
                        assert!(
                            s.gate.status().per_strategy[SID]
                                .halt_reason
                                .as_ref()
                                .unwrap()
                                .contains("consecutive order rejections")
                        );
                    } else {
                        assert!(st.halt_reason.as_ref().unwrap().contains("manual reset"));
                    }
                    s.resume_affected();
                }
            }
        }
    }

    #[test]
    fn a_split_overnight_reduction_is_final_only_at_publication() {
        for sequence in ["1XC", "12XC", "1X2C", "1XC2", "2XC1"] {
            for d2 in [false, true] {
                let mut s = Session::new(None, None);
                let half = "0.5000";
                let a = s.btc_order("S1", OrderSide::Sell, "105.00", half);
                let b = s.btc_order("S2", OrderSide::Sell, "105.00", half);
                let x = s.btc_order("X", OrderSide::Sell, "71.00", half);
                let c = s.btc_order("C", OrderSide::Buy, "65.00", half);
                let remaining = sequence == "1XC";
                let eq = if remaining { 998 } else { 1005 };
                s.start_review(eq);
                for step in sequence.chars() {
                    let (order, ns) = match step {
                        '1' => (&a, DAY_NS - 2 * MS),
                        '2' => (&b, DAY_NS - MS),
                        'X' => (&x, DAY_NS + MS),
                        _ => (&c, DAY_NS + 2 * MS),
                    };
                    let fill = s.write_btc(order, half, ns, false);
                    for _ in 0..2 {
                        s.gate.on_cached_fill(&s.cache, &fill);
                    }
                    if step == 'X' {
                        assert_eq!(
                            opening_result(&s.gate).as_deref(),
                            Some("recovery_in_progress")
                        );
                    }
                }
                let t = if d2 { 2 * DAY_NS } else { DAY_NS };
                for i in [4, 5] {
                    s.verify(t + i * MS, eq + 3);
                    s.assert_review();
                    let st = &s.gate.status().per_strategy[SID];
                    assert!(st.paused);
                    // D2 marks only the reopened half from 65 to 91.
                    // The prior day is not reconstructed at publication.
                    let expected = match (d2, remaining) {
                        (false, _) => 3,
                        (true, true) => 13,
                        (true, false) => 0,
                    };
                    assert_eq!(st.daily_pnl, Decimal::from(expected));
                }
                s.resume_review();
                s.resume_affected();
            }
        }
    }

    #[test]
    fn a_delayed_overnight_callback_still_precedes_the_first_reduction() {
        for larger in [false, true] {
            let mut s = Session::new(None, None);
            let old = if larger {
                s.btc_order("B", OrderSide::Buy, "75.00", "1.0000")
            } else {
                s.btc_order("S", OrderSide::Sell, "105.00", "1.0000")
            };
            let size = if larger { "2.0000" } else { "1.0000" };
            let x = s.btc_order(
                "X",
                OrderSide::Sell,
                if larger { "86.00" } else { "81.00" },
                size,
            );
            let c = s.btc_order("C", OrderSide::Buy, "78.00", "1.0000");
            let eq = if larger { 1007 } else { 1005 };
            s.start_review(eq);
            let prior = s.write_btc(&old, "1.0000", DAY_NS - MS, false);
            let close = s.write_btc(&x, size, DAY_NS + MS, false);
            s.gate.on_live_fill(&s.cache, &close);
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                Some("recovery_in_progress")
            );
            s.cached_btc(&c, DAY_NS + 2 * MS);
            for _ in 0..2 {
                s.gate.on_cached_fill(&s.cache, &prior);
            }
            s.verify(DAY_NS + 3 * MS, eq + 3);
            assert_eq!(s.gate.status().current_equity, Some((eq + 3).into()));
            s.resume_review();
            s.resume_affected();
        }
    }

    #[test]
    fn a_reported_close_in_the_previous_cycle_needs_its_own_source() {
        for source in ["report", "inferred", "unknown", "error"] {
            let mut s = Session::new(None, None);
            let b = s.btc_order("B", OrderSide::Buy, "75.00", "1.0000");
            let z = s.btc_order("S", OrderSide::Sell, "105.00", "1.0000");
            let x = s.btc_order("X", OrderSide::Sell, "81.00", "1.0000");
            let c = s.btc_order("C", OrderSide::Buy, "78.00", "1.0000");
            s.start_review(1021);
            s.cached_btc(&b, DAY_NS - 2 * MS);
            s.cached_btc(&z, DAY_NS - MS);
            let close = s.write_btc(&x, "1.0000", DAY_NS + MS, true);
            let reopened = s.write_btc(&c, "1.0000", DAY_NS + 2 * MS, false);
            for f in [&reopened, &close, &reopened] {
                if source == "unknown" {
                    s.gate.on_cached_fill(&s.cache, f);
                } else {
                    s.gate.on_fill_with_reports(
                        &s.cache,
                        f,
                        true,
                        None,
                        match source {
                            "report" => |_| Ok(Vec::new()),
                            "inferred" => {
                                |order| Ok(order.trade_ids().into_iter().copied().collect())
                            }
                            _ => |_| anyhow::bail!("source unavailable"),
                        },
                    );
                }
                let st = &s.gate.status().per_strategy[SID];
                if source == "report" {
                    assert!(s.gate.status().recovering && !st.paused);
                } else if f.reconciliation || st.paused {
                    assert!(st.paused);
                    assert!(
                        st.halt_reason
                            .as_ref()
                            .unwrap()
                            .contains("cannot be verified")
                    );
                }
            }
            s.verify(DAY_NS + 4 * MS, 1024);
            s.resume_review();
            assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
            if source == "report" {
                assert_eq!(s.gate.status().current_equity, Some(1024.into()));
                s.resume_affected();
            }
        }
    }

    #[test]
    fn an_unsettled_cross_day_batch_requires_both_reviews() {
        for blocked in [false, true] {
            for reverse in [false, true] {
                for late in [false, true] {
                    for sample in [false, true] {
                        let mut s = Session::new(Some(10), Some(10));
                        let [a, b] = [s.order("A", SID), s.order("B", SID)];
                        if sample || !late {
                            s.verify(DAY_NS, 991);
                        }
                        if blocked {
                            s.gate.set_reconcile_blocking(true);
                        }
                        let first =
                            s.write_eth(&a, if late { DAY_NS - 3 * MS } else { DAY_NS + MS }, 1);
                        let second = s.write_eth(&b, DAY_NS + 2 * MS, 1);
                        let mut fills = [first, second];
                        if reverse {
                            fills.reverse();
                        }
                        for f in &fills {
                            s.gate.on_live_fill(&s.cache, f);
                            s.gate.on_cached_fill(&s.cache, f);
                            let status = s.gate.status();
                            assert!(status.recovering);
                            assert!(!status.paused);
                            assert_eq!(
                                opening_result(&s.gate).as_deref(),
                                Some("recovery_in_progress")
                            );
                        }
                        for i in [3, 4] {
                            s.verify(DAY_NS + i * MS, 989);
                            let st = s.gate.status();
                            assert!(!st.recovering);
                            assert_eq!(st.current_equity, Some(989.into()));
                            assert_eq!(st.paused, late);
                            assert!(st.per_strategy[SID].paused);
                            assert!(
                                st.per_strategy[SID]
                                    .halt_reason
                                    .as_ref()
                                    .unwrap()
                                    .contains("Review")
                            );
                            assert_eq!(
                                opening_for(&s.gate, BTC, OTHER).as_deref(),
                                late.then_some("risk_breach_halted")
                            );
                        }
                        if late {
                            s.gate.set_paused(false, None).unwrap();
                        }
                        s.resume_affected();
                        for f in &fills {
                            s.gate.on_live_fill(&s.cache, f);
                        }
                        assert_eq!(opening_result(&s.gate), None);
                    }
                }
            }
        }
    }

    impl Session {
        fn write_eth(&mut self, o: &ProposedRiskOrder, ns: u64, fee: i64) -> OrderFilled {
            self.write_report(o, ns, fee, false)
        }
        fn write_report(
            &mut self,
            o: &ProposedRiskOrder,
            ns: u64,
            fee: i64,
            reported: bool,
        ) -> OrderFilled {
            let pos = PositionId::from("BATCH");
            let f = cache_execution(
                &mut self.cache,
                &self.eth,
                self.btc.account_id,
                o,
                (
                    Quantity::from("1.0000"),
                    Some(Money::new(fee as f64, Currency::USDC())),
                    reported,
                ),
                ns.into(),
                pos,
            );
            if self.cache.position(&pos).is_some() {
                self.cache.update_position_from_fill(pos, &f).unwrap();
            } else {
                self.cache
                    .add_position(&Position::new(&self.eth, f.clone()), OmsType::Netting)
                    .unwrap();
            }
            f
        }
    }

    #[test]
    fn a_proven_prefix_and_a_replayed_report_cannot_swallow_the_next_fee() {
        for report in [false, true] {
            for split in [false, true] {
                for fee in [0, 9, 10, 11] {
                    let mut s = Session::new(None, Some(10));
                    let a = s.order("A", SID);
                    let b = s.order("B", SID);
                    s.verify(DAY_NS, 991);
                    s.gate.set_reconcile_blocking(true);
                    let first = s.write_report(&a, DAY_NS + MS, 0, report);
                    s.gate
                        .on_fill_with_reports(&s.cache, &first, true, None, |_| Ok(Vec::new()));
                    let last = s.write_eth(&b, DAY_NS + 2 * MS, fee);
                    let order = if split {
                        [&first, &last]
                    } else {
                        [&last, &first]
                    };
                    for event in order.into_iter().cycle().take(4) {
                        s.gate.on_fill_with_reports(
                            &s.cache,
                            event,
                            true,
                            None,
                            |_| Ok(Vec::new()),
                        );
                    }
                    for i in [3, 4] {
                        s.verify(DAY_NS + i * MS, 991 - fee);
                        assert_valuation(&s.gate, 991, fee, -fee, false, fee >= 10);
                        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                    }
                }
            }
        }
    }

    #[test]
    fn a_split_close_retires_yesterdays_mark_only_after_the_last_leg() {
        for sizes in [&["0.5000", "0.5000"][..], &["0.2500", "0.2500", "0.5000"]] {
            for reopen in [false, true] {
                for order in ["each", "forward", "reverse"] {
                    let mut s = Session::new(Some(10), Some(10));
                    let mut orders: Vec<_> = sizes
                        .iter()
                        .enumerate()
                        .map(|(i, &size)| {
                            (
                                s.btc_order(&format!("SELL-{i}"), OrderSide::Sell, "90.00", size),
                                size,
                            )
                        })
                        .collect();
                    if reopen {
                        orders.push((
                            s.btc_order("NEW", OrderSide::Buy, "78.00", "1.0000"),
                            "1.0000",
                        ));
                    }
                    s.verify(DAY_NS, 991);
                    let mut fills = Vec::new();
                    for (i, (o, size)) in orders.iter().enumerate() {
                        let f =
                            s.write_btc(o, size, DAY_NS - (orders.len() - i) as u64 * MS, false);
                        if order == "each" {
                            s.gate.on_live_fill(&s.cache, &f);
                        } else {
                            fills.push(f);
                        }
                    }
                    if order == "reverse" {
                        fills.reverse();
                    }
                    for f in &fills {
                        s.gate.on_live_fill(&s.cache, f);
                    }
                    let gain = if reopen { 13 } else { 0 };
                    s.verify(DAY_NS + MS, 990 + gain);
                    let st = s.gate.status();
                    if order == "each" {
                        assert_eq!(
                            st.day_start_equity,
                            Some(990.into()),
                            "{order} {sizes:?} {reopen}"
                        );
                        assert_eq!(st.per_strategy[SID].daily_pnl, Decimal::from(gain));
                    } else {
                        assert_eq!(st.current_equity, Some((990 + gain).into()));
                        assert!(st.halt_reason.as_ref().unwrap().contains("Review"));
                    }
                    assert!(st.paused && st.per_strategy[SID].paused && !st.recovering);
                }
            }
        }
    }

    #[test]
    fn published_native_inventory_is_a_prefix_even_without_an_opening_callback() {
        for late in [true, false] {
            let mut s = Session::new(None, late.then_some(10));
            let a = s.order("A", SID);
            if late {
                s.verify(DAY_NS, 991);
                s.gate.reset_drawdown_watermarks().unwrap();
            }
            let a = s.write_eth(&a, DAY_NS - MS, 0);
            if late {
                s.gate.on_live_fill(&s.cache, &a);
            }
            s.verify(DAY_NS + MS, 991);
            if late {
                s.resume_review();
                s.resume_affected();
            } else {
                edit(&s.gate, Some(SID), 10);
            }
            let [b, c] = s.pair(SID, "101.00");
            let b = s.write_eth(&b, DAY_NS + 2 * MS, 0);
            let c = s.write_eth(&c, DAY_NS + 3 * MS, 11);
            for f in [&c, &a, &b, &c] {
                s.gate.on_live_fill(&s.cache, f);
            }
            assert!(s.gate.status().recovering);
            s.verify(DAY_NS + 4 * MS, 981);
            assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
        }
    }

    #[test]
    fn non_tail_partial_fill_settles_once_after_account_publication() {
        let mut failures = Vec::new();
        for cancel in [false, true] {
            for reported in [false, true] {
                for fee in [9, 10, 12] {
                    let mut s = Session::new(None, None);
                    let close = s.btc_order("CLOSE", OrderSide::Sell, "105.00", "1.0000");
                    let order = s.eth_partial_order();
                    s.start_review(1005);
                    let old = s.write_btc(&close, "1.0000", DAY_NS - MS, false);
                    s.gate.on_live_fill(&s.cache, &old);
                    let f = s.write_report(&order, DAY_NS + MS, fee, reported);
                    let equity = 1005 - fee;
                    s.verify(DAY_NS + 2 * MS, equity);
                    if cancel {
                        s.cancel_remainder(&f, DAY_NS + 3 * MS);
                    }
                    for _ in 0..3 {
                        s.gate
                            .on_fill_with_reports(&s.cache, &f, true, None, |_| Ok(Vec::new()));
                    }
                    for ms in [4, 5] {
                        s.verify(DAY_NS + ms * MS, equity);
                    }
                    s.resume_review();
                    let st = s.gate.status();
                    assert_eq!(st.current_equity, Some(equity.into()));
                    assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                    assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
                    let pnl = st.per_strategy[SID].daily_pnl;
                    let resumed = s.gate.set_strategy_paused(SID, false).is_ok();
                    let opening = opening_result(&s.gate);
                    if pnl != Decimal::from(-fee)
                        || resumed != (fee < 10)
                        || opening.as_deref() != (fee >= 10).then_some("strategy_halted")
                    {
                        failures.push((cancel, reported, fee, pnl, resumed, opening));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:?}");
    }

    impl Session {
        fn cancel_remainder(&mut self, f: &OrderFilled, ns: u64) {
            use nautilus_model::events::{OrderCanceled, OrderEventAny};
            let t = ns.into();
            self.cache
                .update_order(&OrderEventAny::Canceled(OrderCanceled::new(
                    f.trader_id,
                    f.strategy_id,
                    f.instrument_id,
                    f.client_order_id,
                    UUID4::new(),
                    t,
                    t,
                    false,
                    Some(f.venue_order_id),
                    Some(f.account_id),
                    None,
                )))
                .unwrap();
            self.gate.on_order_canceled(&f.client_order_id);
        }

        fn eth_partial_order(&self) -> ProposedRiskOrder {
            let o = prop(
                "PART",
                ETH,
                Some(SID),
                OrderSide::Buy,
                "100.00",
                "3.0000",
                false,
            );
            self.gate.admit(std::slice::from_ref(&o)).unwrap();
            o
        }

        fn next_partial(&mut self, first: &OrderFilled, id: &str, ns: u64) -> OrderFilled {
            let mut f = first.clone();
            f.trade_id = TradeId::from(id);
            f.event_id = UUID4::new();
            f.ts_event = ns.into();
            f.ts_init = f.ts_event;
            self.cache
                .update_order(&nautilus_model::events::OrderEventAny::Filled(f.clone()))
                .unwrap();
            self.cache
                .update_position_from_fill(f.position_id.unwrap(), &f)
                .unwrap();
            f
        }

        fn reversed_partials(&mut self, same_order: bool, publish_first: bool, reset: bool) {
            let a = self.eth_partial_order();
            let b = self.order("B", SID);
            let c = self.order("C", SID);
            if reset {
                self.start_review(991);
            } else {
                self.verify(DAY_NS, 991);
                self.gate.set_reconcile_blocking(true);
            }
            let yesterday = DAY_NS - MS;
            let today = DAY_NS + MS;
            let first = self.write_eth(&a, if publish_first { yesterday } else { today }, 0);
            if publish_first {
                self.verify(today, 991);
            }
            let second_time = if publish_first { today + MS } else { yesterday };
            let second = if same_order {
                self.next_partial(&first, "SECOND", second_time)
            } else {
                self.write_eth(&b, second_time, 0)
            };
            if !publish_first {
                let third = if same_order {
                    self.next_partial(&first, "THIRD", today + MS)
                } else {
                    self.write_eth(&c, today + MS, 0)
                };
                self.gate.on_live_fill(&self.cache, &third);
            }
            self.gate.on_live_fill(&self.cache, &second);
            self.gate.on_live_fill(&self.cache, &first);
            for ms in [3, 4] {
                self.verify(DAY_NS + ms * MS, 991);
            }
            let st = self.gate.status();
            assert!(
                !st.recovering && st.paused && st.per_strategy[SID].paused,
                "same_order={same_order} publish_first={publish_first} account={} strategy={}",
                st.paused,
                st.per_strategy[SID].paused
            );
            assert_eq!(
                opening_for(&self.gate, BTC, OTHER).as_deref(),
                Some("risk_breach_halted")
            );
            self.gate.set_paused(false, None).unwrap();
            assert_eq!(opening_for(&self.gate, BTC, OTHER), None);
            assert_eq!(
                opening_result(&self.gate).as_deref(),
                Some("strategy_halted")
            );
        }
    }

    #[test]
    fn non_tail_yesterday_fill_after_published_prefix_requires_both_reviews() {
        for same in [false, true] {
            Session::new(None, None).reversed_partials(same, true, true);
        }
        Session::new(None, Some(10)).reversed_partials(true, true, false);
    }

    #[test]
    fn non_tail_yesterday_fill_inside_reversed_batch_requires_both_reviews() {
        for same in [false, true] {
            Session::new(None, None).reversed_partials(same, false, true);
            Session::new(None, Some(10)).reversed_partials(same, false, false);
        }
    }

    #[test]
    fn non_tail_settled_replay_preserves_the_next_partial_fee() {
        let mut failures = Vec::new();
        for reported in [false, true] {
            for cancel in [false, true] {
                for fee in [9, 10, 12] {
                    for sequence in ["AB", "AAB", "BAA"] {
                        let mut s = Session::new(None, Some(10));
                        let order = s.eth_partial_order();
                        s.verify(DAY_NS, 991);
                        let a = s.write_report(&order, DAY_NS + MS, 0, reported);
                        s.verify(DAY_NS + 2 * MS, 991);
                        let notify =
                            |s: &Session, f: &OrderFilled| {
                                s.gate.on_fill_with_reports(&s.cache, f, true, None, |_| {
                                    Ok(Vec::new())
                                });
                            };
                        if sequence != "BAA" {
                            notify(&s, &a);
                        }
                        let mut b = a.clone();
                        b.commission = Some(Money::new(fee as f64, Currency::USDC()));
                        let b = s.next_partial(&b, "SECOND", DAY_NS + 3 * MS);
                        if cancel {
                            s.cancel_remainder(&b, DAY_NS + 4 * MS);
                        }
                        if sequence == "AAB" {
                            notify(&s, &a);
                        }
                        notify(&s, &b);
                        if sequence == "BAA" {
                            notify(&s, &a);
                            notify(&s, &a);
                        }
                        for ms in [5, 6] {
                            s.verify(DAY_NS + ms * MS, 991 - fee);
                        }
                        let st = s.gate.status();
                        assert_eq!(st.current_equity, Some((991 - fee).into()));
                        assert!(!st.recovering);
                        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                        let pnl = st.per_strategy[SID].daily_pnl;
                        let resumed = s.gate.set_strategy_paused(SID, false).is_ok();
                        let opening = opening_result(&s.gate);
                        if pnl != Decimal::from(-fee)
                            || resumed != (fee < 10)
                            || opening.as_deref() != (fee >= 10).then_some("strategy_halted")
                        {
                            failures.push((sequence, reported, cancel, fee, pnl, resumed, opening));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:?}");
    }

    #[test]
    fn non_tail_published_partial_keeps_its_fee_after_a_later_execution() {
        for reported in [false, true] {
            let mut s = Session::new(None, Some(10));
            let o = s.eth_partial_order();
            s.verify(DAY_NS, 991);
            let a = s.write_report(&o, DAY_NS + MS, 10, reported);
            s.verify(DAY_NS + 2 * MS, 981);
            let mut b = a.clone();
            b.commission = None;
            let b = s.next_partial(&b, "SECOND", DAY_NS + 3 * MS);
            for f in [&b, &a, &a] {
                s.gate
                    .on_fill_with_reports(&s.cache, f, true, None, |_| Ok(Vec::new()));
            }
            s.verify(DAY_NS + 4 * MS, 981);
            assert_eq!(s.gate.status().per_strategy[SID].daily_pnl, -Decimal::TEN);
            assert!(s.gate.set_strategy_paused(SID, false).is_err());
            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
        }
    }

    #[test]
    fn revoking_an_image_cannot_consume_an_unreported_fee() {
        let mut s = Session::new(None, None);
        let old = s.btc_order("CLOSE", OrderSide::Sell, "105.00", "1.0000");
        let new = s.order("NEW", SID);
        s.start_review(1005);
        let old = s.write_btc(&old, "1.0000", DAY_NS - MS, false);
        s.gate.on_live_fill(&s.cache, &old);
        let new = s.write_eth(&new, DAY_NS + MS, 10);
        s.revoke_image(DAY_NS + 2 * MS, 995);
        s.gate.on_live_fill(&s.cache, &new);
        assert_eq!(
            s.gate.status().per_strategy[SID].daily_pnl,
            Decimal::from(-10)
        );
        s.stage_image(DAY_NS + 3 * MS, 995, 91);
        s.gate.on_live_fill(&s.cache, &new);
        s.gate.set_reconcile_blocking(false);
        s.resume_review();
        assert!(s.gate.set_strategy_paused(SID, false).is_err());
    }

    #[test]
    fn reopening_a_netting_position_keeps_the_previous_cycles_close_fee() {
        let mut s = Session::new(Some(10), Some(10));
        let [a, x] = s.pair(SID, "101.00");
        let b = s.order("B", SID);
        let a = s.write_eth(&a, DAY_NS - 3 * MS, 0);
        s.gate.on_live_fill(&s.cache, &a);
        s.verify(DAY_NS, 991);
        s.gate.set_reconcile_blocking(true);
        let x = s.write_report(&x, DAY_NS - MS, 2, true);
        let b = s.write_eth(&b, DAY_NS + MS, 1);
        for f in [&b, &x, &b] {
            s.gate
                .on_fill_with_reports(&s.cache, f, true, None, |_| Ok(Vec::new()));
        }
        s.verify(DAY_NS + 2 * MS, 989);
        let st = s.gate.status();
        assert_eq!(st.current_equity, Some(989.into()));
        assert!(st.paused && st.per_strategy[SID].paused && !st.recovering);
    }

    #[test]
    fn a_batch_never_invents_a_marked_intraday_path() {
        for mode in ["live", "recovering", "stale"] {
            let mut s = Session::new(Some(10), Some(10));
            let a = s.order("A", SID);
            let b = s.order("B", SID);
            s.verify(DAY_NS, 991);
            if mode == "recovering" {
                s.gate.set_reconcile_blocking(true);
            }
            if mode == "stale" {
                let mut guard = s.gate.inner.lock().unwrap();
                guard
                    .ledger
                    .mark_market(s.eth.id(), 100.into(), DAY_NS + 2 * MS);
                guard.ledger.position_mark_px.remove(&s.eth.id());
            }
            let a = s.write_report(&a, DAY_NS + MS, 1, true);
            let b = s.write_report(&b, DAY_NS + MS, 0, true);
            let mut q = test_book(s.eth.id(), "94.00", "96.00").quote.unwrap();
            q.ts_event = a.ts_event;
            q.ts_init = q.ts_event;
            for f in [&b, &a] {
                s.gate
                    .on_fill_with_reports(&s.cache, f, true, Some(&q), |_| Ok(Vec::new()));
            }
            let st = s.gate.status();
            assert!(st.recovering);
            assert!(!st.paused);
            s.verify(DAY_NS + 3 * MS, 990);
            assert_eq!(s.gate.status().current_equity, Some(990.into()));
            s.resume_affected();
        }
    }

    #[test]
    fn late_batches_retire_even_without_configured_limits() {
        let mut s = Session::new(None, None);
        let first = s.pair(SID, "101.00");
        let second = s.pair(OTHER, "101.00");
        s.verify(DAY_NS, 993);
        s.gate.reset_drawdown_watermarks().unwrap();
        s.replay_pair(&first, DAY_NS - 5 * MS, 0);
        s.verify(DAY_NS + MS, 993);
        s.resume_review();
        edit(&s.gate, Some(SID), 10);
        edit(&s.gate, Some(OTHER), 10);
        s.replay_pair(&second, DAY_NS - 3 * MS, 0);
        s.verify(DAY_NS + 2 * MS, 993);
        s.resume_review();
        assert_eq!(opening_result(&s.gate), None);
        assert_eq!(
            opening_for(&s.gate, BTC, OTHER).as_deref(),
            Some("strategy_halted")
        );

        let mut s = Session::new(None, Some(10));
        let a = s.order("A", SID);
        let b = s.order("B", SID);
        s.mark(91, DAY_NS);
        supersede_clear(&s.gate, Some(SID), 1);
        let f = s.fill(&a, 1, false);
        s.verify(DAY_NS + MS, 990);
        assert!(!s.gate.config().per_strategy.contains_key(SID));
        let halt = s.gate.inner.lock().unwrap().strategy_state[SID]
            .breach
            .clone();
        assert!(halt.is_some());
        s.gate.reset_drawdown_watermarks().unwrap();
        s.execute(&b, 0, true, Some(&f));
        s.verify(DAY_NS + 2 * MS, 990);
        s.resume_review();
        assert_eq!(
            s.gate.inner.lock().unwrap().strategy_state[SID].breach,
            halt
        );
        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
    }

    #[test]
    fn flat_turnover_uses_only_the_published_image_and_never_the_principal() {
        for short in [false, true] {
            for price in [0, 100] {
                let mut s = Session::new(None, Some(10));
                let [buy, sell] = s.pair(SID, "101.00");
                s.verify(DAY_NS, 992);
                s.gate.reset_drawdown_watermarks().unwrap();
                let pair = if short { [sell, buy] } else { [buy, sell] };
                s.replay_pair(&pair, DAY_NS - MS, 0);
                s.gate.set_reconcile_blocking(true);
                s.submit_image(DAY_NS + MS, 999, 91, 150);
                s.gate.set_reconcile_blocking(true);
                s.gate.set_reconcile_blocking(false);
                assert_eq!(s.recovery_flags(), (false, true));
                assert_eq!(s.gate.status().per_strategy[SID].daily_pnl, Decimal::ZERO);
                s.gate.set_reconcile_blocking(true);
                s.submit_image(DAY_NS + 2 * MS, 992, 91, price);
                s.gate.set_reconcile_blocking(false);
                let expected = if short || price == 0 { 0 } else { 1 };
                let status = s.gate.status();
                assert_eq!(status.current_equity, Some(992.into()));
                assert_eq!(status.per_strategy[SID].daily_pnl, Decimal::from(expected));
                if price == 0 {
                    assert!(
                        status.per_strategy[SID]
                            .halt_reason
                            .as_ref()
                            .unwrap()
                            .contains("cannot be verified")
                    );
                }
                {
                    let guard = s.gate.inner.lock().unwrap();
                    assert!(!guard.ledger.position_mark_px.contains_key(&s.eth.id()));
                    assert!(!guard.ledger.net_position_qty.contains_key(&s.eth.id()));
                }
                s.resume_review();
                s.resume_affected();
                s.mark(80, DAY_NS + 3 * MS);
                assert_eq!(
                    s.gate.status().per_strategy[SID].daily_pnl,
                    Decimal::from(expected - 11)
                );
                assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
            }
        }
    }

    #[test]
    fn a_late_market_does_not_block_other_markets_execution_fees() {
        for owner in [SID, OTHER] {
            for fee in [0, 10] {
                for ahead in [false, true] {
                    let mut s = Session::new(None, None);
                    let old = s.btc_order("S", OrderSide::Sell, "105.00", "1.0000");
                    let a = s.order("A", owner);
                    let b = s.order("B", owner);
                    s.start_review(1005);
                    edit(&s.gate, Some(OTHER), 10);
                    let old = s.write_btc(&old, "1.0000", DAY_NS - MS, false);
                    s.gate.on_cached_fill(&s.cache, &old);
                    let one = s.write_eth(&a, DAY_NS + MS, 0);
                    if !ahead {
                        s.gate.on_cached_fill(&s.cache, &one);
                    }
                    let two = s.write_eth(&b, DAY_NS + 2 * MS, fee);
                    for f in [&two, &one, &two] {
                        s.gate.on_cached_fill(&s.cache, f);
                    }
                    s.verify(DAY_NS + 3 * MS, 1005 - fee);
                    s.resume_review();
                    if ahead {
                        assert_eq!(
                            opening_for(&s.gate, BTC, owner).as_deref(),
                            Some("strategy_halted")
                        );
                        assert_eq!(s.gate.status().current_equity, Some((1005 - fee).into()));
                        continue;
                    }
                    assert_eq!(
                        s.gate.status().per_strategy[owner].daily_pnl,
                        Decimal::from(-fee)
                    );
                    assert_eq!(
                        opening_for(&s.gate, BTC, owner).as_deref(),
                        (owner == SID || fee >= 10).then_some("strategy_halted")
                    );
                    assert_eq!(s.gate.set_strategy_paused(owner, false).is_ok(), fee < 10);
                }
            }
        }
    }

    #[test]
    fn a_prior_day_batch_stops_both_levels_even_at_zero_net_change() {
        for previous in [false, true] {
            let mut s = Session::new(Some(10), Some(10));
            let [buy, sell] = s.pair(SID, "101.00");
            let a = s.order("A", SID);
            let b = s.order("B", SID);
            if previous {
                let p = s.order("P", SID);
                for (i, order) in [&p, &buy, &sell].into_iter().enumerate() {
                    let f = s.write_eth(order, DAY_NS - (6 - i as u64) * MS, i64::from(i == 2));
                    s.gate.on_live_fill(&s.cache, &f);
                }
            }
            s.verify(DAY_NS, 991);
            s.gate.set_reconcile_blocking(true);
            let (one, two, fee) = if previous {
                (&a, &b, 1)
            } else {
                (&buy, &sell, 2)
            };
            let f = s.write_report(one, DAY_NS - 2 * MS, i64::from(previous), true);
            let g = s.write_eth(two, DAY_NS - MS, fee);
            for e in [&g, &f, &g] {
                s.gate
                    .on_fill_with_reports(&s.cache, e, true, None, |_| Ok(Vec::new()));
            }
            let close = 990 - i64::from(previous);
            for i in [1, 2] {
                s.verify(DAY_NS + i * MS, close);
                let st = s.gate.status();
                assert_eq!(st.current_equity, Some(close.into()));
                assert!(!st.recovering && st.paused && st.per_strategy[SID].paused);
            }
        }
    }

    #[test]
    fn connected_reports_use_the_same_opening_quote_and_execution_proof_as_streams() {
        for report in [false, true] {
            let mut s = Session::new(Some(10), Some(10));
            let order = s.order("PRICE", SID);
            s.verify(DAY_NS, 991);
            let f = s.write_report(&order, DAY_NS + MS, 1, report);
            let mut q = test_book(s.eth.id(), "89.00", "91.00").quote.unwrap();
            q.ts_event = f.ts_event;
            q.ts_init = f.ts_event;
            for _ in 0..2 {
                s.gate
                    .on_fill_with_reports(&s.cache, &f, true, Some(&q), |_| Ok(Vec::new()));
                assert_valuation(&s.gate, 991, 11, -11, true, true);
            }
            for prior in [false, true] {
                let mut s = Session::new(None, Some(10));
                let a = s.order("A", SID);
                let b = s.order("B", SID);
                s.verify(DAY_NS, 991);
                s.gate.set_reconcile_blocking(prior);
                let first = s.write_report(&a, DAY_NS + MS, 0, report);
                s.gate
                    .on_fill_with_reports(&s.cache, &first, true, None, |_| Ok(Vec::new()));
                if prior {
                    s.verify(DAY_NS + 2 * MS, 991);
                }
                let last = s.write_eth(&b, DAY_NS + 3 * MS, 10);
                for e in [&first, &last, &first] {
                    s.gate
                        .on_fill_with_reports(&s.cache, e, true, None, |_| Ok(Vec::new()));
                }
                s.verify(DAY_NS + 4 * MS, 981);
                assert_valuation(&s.gate, 991, 10, -10, false, true);
            }
        }
    }

    #[test]
    fn only_the_configured_owners_of_each_late_batch_must_resume_separately() {
        let mut s = Session::new(None, Some(10));
        s.gate
            .configure(
                RiskLimitUpdate {
                    strategy: Some("SECOND-2".into()),
                    max_consecutive_rejections: Some(1),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let first = s.pair(SID, "101.00");
        let second = s.pair("SECOND-2", "101.00");
        let pending = s.order("STALE", SID);
        let epoch = s.gate.dispatch_epoch();
        s.verify(DAY_NS, 991);
        s.gate.reset_drawdown_watermarks().unwrap();
        s.replay_pair(&first, DAY_NS - 6 * MS, 0);
        s.replay_pair(&second, DAY_NS - 4 * MS, 0);
        s.revoke_image(DAY_NS + MS, 995);
        assert_eq!(
            opening_result(&s.gate).as_deref(),
            Some("recovery_in_progress")
        );
        for sid in [SID, "SECOND-2"] {
            assert!(!s.gate.status().per_strategy[sid].paused);
        }
        s.verify(DAY_NS + 2 * MS, 991);
        s.resume_review();
        for sid in [SID, "SECOND-2"] {
            assert_eq!(
                opening_for(&s.gate, BTC, sid).as_deref(),
                Some("strategy_halted")
            );
            assert!(
                s.gate.status().per_strategy[sid]
                    .halt_reason
                    .as_ref()
                    .unwrap()
                    .contains("manual reset")
            );
        }
        s.resume_affected();
        assert_eq!(
            opening_for(&s.gate, BTC, "SECOND-2").as_deref(),
            Some("strategy_halted")
        );
        s.gate.set_strategy_paused("SECOND-2", false).unwrap();
        assert_eq!(opening_for(&s.gate, BTC, "SECOND-2"), None);
        let later = s.order("LATER", SID);
        let fill = s.write_eth(&later, DAY_NS - MS, 0);
        s.gate.on_cached_fill(&s.cache, &fill);
        s.verify(DAY_NS + 3 * MS, 991);
        s.resume_review();
        assert_eq!(opening_for(&s.gate, BTC, "SECOND-2"), None);
        s.resume_affected();
        s.gate.on_cached_fill(&s.cache, &fill);
        assert_eq!(opening_result(&s.gate), None);
        assert!(!s.gate.can_dispatch(&pending.client_order_id, epoch));
        s.mark(81, DAY_NS + 4 * MS);
        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
        let reject = s.order("REJ", "SECOND-2");
        s.gate.on_order_rejected(&reject.client_order_id);
        assert_eq!(
            opening_for(&s.gate, BTC, "SECOND-2").as_deref(),
            Some("strategy_halted")
        );
        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
    }

    #[test]
    fn a_local_opening_batch_needs_review_even_without_fees() {
        for old in [false, true] {
            for fee in [0, 1, 5] {
                for reverse in [false, true] {
                    let mut s = Session::new(Some(10), Some(10));
                    let orders = [s.order("A", SID), s.order("B", SID)];
                    s.verify(DAY_NS, 991);
                    s.gate.set_reconcile_blocking(true);
                    let t = if old { DAY_NS - 3 * MS } else { DAY_NS + MS };
                    let mut fills = [
                        s.write_eth(&orders[0], t, fee),
                        s.write_eth(&orders[1], t + MS, fee),
                    ];
                    if reverse {
                        fills.reverse();
                    }
                    for f in &fills {
                        s.gate.on_live_fill(&s.cache, f);
                        s.gate.on_cached_fill(&s.cache, f);
                    }
                    let end = 991 - 2 * fee;
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("recovery_in_progress")
                    );
                    let breached = old || fee >= 5;
                    for i in [3, 4] {
                        s.verify(DAY_NS + i * MS, end);
                        let st = s.gate.status();
                        assert!(!st.recovering && st.per_strategy[SID].paused);
                        assert_eq!(st.current_equity, Some(end.into()));
                        assert_eq!(
                            opening_for(&s.gate, BTC, OTHER).as_deref(),
                            breached.then_some("risk_breach_halted")
                        );
                    }
                    if fee >= 5 {
                        assert!(s.gate.set_paused(false, None).is_err());
                        assert!(s.gate.set_paused(false, None).is_err());
                    }
                }
            }
        }
    }

    #[test]
    fn even_a_flat_new_batch_revokes_an_image_but_replay_keeps_its_replacement() {
        for limit in [None, Some(10)] {
            let mut s = Session::new(None, limit);
            let old = s.order("OLD", SID);
            let [buy, sell] = s.pair(SID, "101.00");
            s.verify(DAY_NS, 991);
            s.gate.reset_drawdown_watermarks().unwrap();
            let f = s.write_eth(&old, DAY_NS - MS, 0);
            s.gate.on_cached_fill(&s.cache, &f);
            s.stage_image(DAY_NS + MS, 991, 91);
            let b = s.write_eth(&buy, DAY_NS + 2 * MS, 0);
            let z = s.write_eth(&sell, DAY_NS + 3 * MS, 13);
            for f in [&z, &b] {
                s.gate.on_cached_fill(&s.cache, f);
            }
            let stamp = DAY_NS / MS;
            s.gate.confirm_reset_publication(stamp + 1, stamp + 4);
            s.gate.set_reconcile_blocking(false);
            assert!(s.gate.status().recovering);
            assert!(s.gate.set_paused(false, None).is_err());
            assert_eq!(
                opening_for(&s.gate, BTC, OTHER).as_deref(),
                Some("recovery_in_progress")
            );
            s.stage_image(DAY_NS + 5 * MS, 979, 91);
            for f in [&b, &z] {
                s.gate.on_cached_fill(&s.cache, f);
            }
            s.gate.confirm_reset_publication(stamp + 5, stamp + 6);
            s.gate.set_reconcile_blocking(false);
            s.assert_review();
            assert_eq!(s.gate.status().current_equity, Some(979.into()));
            s.resume_review();
            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                limit.map(|_| "strategy_halted")
            );
        }
    }

    #[test]
    fn the_confirmed_overnight_size_resolves_only_the_disputed_close() {
        for (bigger, paired, independent) in [
            (false, false, false),
            (false, true, false),
            (false, false, true),
            (true, false, false),
        ] {
            for reverse in [false, true] {
                let mut s = Session::new(None, None);
                let trade = |name, side, px, qty| {
                    let o = prop(name, BTC, Some(SID), side, px, qty, false);
                    s.gate.admit(std::slice::from_ref(&o)).unwrap();
                    o
                };
                let buy = trade("B", OrderSide::Buy, "75.00", "1.0000");
                let sell = trade("S", OrderSide::Sell, "105.00", "1.0000");
                let size = if bigger { "2.0000" } else { "1.0000" };
                let x = trade(
                    "X",
                    OrderSide::Sell,
                    if bigger { "86.00" } else { "81.00" },
                    size,
                );
                let c = trade("C", OrderSide::Buy, "78.00", "1.0000");
                let other = s.order("ETH", SID);
                let eq = if bigger {
                    1007
                } else if paired {
                    1021
                } else {
                    1005
                };
                s.verify(DAY_NS, eq);
                s.gate.reset_drawdown_watermarks().unwrap();
                edit(&s.gate, Some(SID), 10);
                s.gate.set_reconcile_blocking(true);
                if !bigger {
                    s.cached_btc(&sell, DAY_NS - MS);
                }
                if paired || bigger {
                    s.cached_btc(&buy, DAY_NS - 2 * MS);
                }
                let fee = if independent { 11 } else { 0 };
                if independent {
                    let f = s.write_eth(&other, DAY_NS + MS / 2, fee);
                    s.gate.on_cached_fill(&s.cache, &f);
                }
                let instrument = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
                let pid = s.btc.position_id.unwrap();
                let mut append = |o, qty: &str, t| {
                    let f = cache_order_fill(
                        &mut s.cache,
                        &instrument,
                        s.btc.account_id,
                        o,
                        Quantity::from(qty),
                        UnixNanos::from(t),
                        pid,
                    );
                    s.cache.update_position_from_fill(pid, &f).unwrap();
                    f
                };
                let close = append(&x, size, DAY_NS + MS);
                let reopen = append(&c, "1.0000", DAY_NS + 2 * MS);
                let mut batch = [close, reopen];
                if reverse {
                    batch.reverse();
                }
                for e in &batch {
                    s.gate.on_cached_fill(&s.cache, e);
                    let state = &s.gate.status().per_strategy[SID];
                    assert_eq!(state.daily_pnl, Decimal::from(-fee));
                    assert_eq!(state.paused, independent);
                    assert!(s.gate.status().recovering);
                }
                for i in [4, 5] {
                    s.verify(DAY_NS + i * MS, eq + 3 - fee);
                    s.assert_review();
                    let state = &s.gate.status().per_strategy[SID];
                    assert_eq!(state.daily_pnl, Decimal::from(-fee));
                    assert!(state.paused);
                }
                s.resume_review();
                assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                if independent {
                    assert!(s.gate.set_strategy_paused(SID, false).is_err());
                } else {
                    s.resume_affected();
                }
            }
        }
    }

    #[test]
    fn a_real_close_trips_before_reopening_even_if_late_inventory_went_flat() {
        for live in [false, true] {
            for seq in ["BSXC", "SBXC", "SXBC"] {
                for sold in [82, 81, 79] {
                    let mut s = Session::new(None, None);
                    let trade = |name, side, px| {
                        let o = prop(
                            name,
                            BTC,
                            Some(SID),
                            side,
                            &format!("{px}.00"),
                            "1.0000",
                            false,
                        );
                        s.gate.admit(std::slice::from_ref(&o)).unwrap();
                        o
                    };
                    let buy = trade("OLD-B", OrderSide::Buy, 75);
                    let sell = trade("OLD-S", OrderSide::Sell, 105);
                    let close = trade("CLOSE", OrderSide::Sell, sold);
                    let reopen = trade("NEW", OrderSide::Buy, 78);
                    s.verify(DAY_NS, 1021);
                    s.gate.reset_drawdown_watermarks().unwrap();
                    edit(&s.gate, Some(SID), 10);
                    s.gate.set_reconcile_blocking(true);
                    for op in seq.chars() {
                        match op {
                            'B' => s.btc_execution(&buy, DAY_NS - 2 * MS, live),
                            'S' => s.btc_execution(&sell, DAY_NS - MS, live),
                            'X' => {
                                s.btc_execution(&close, DAY_NS + MS, live);
                                assert_eq!(
                                    opening_result(&s.gate).as_deref(),
                                    Some("recovery_in_progress")
                                );
                            }
                            _ => s.btc_execution(&reopen, DAY_NS + 2 * MS, live),
                        }
                    }
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("recovery_in_progress")
                    );
                    for ms in [4, 5] {
                        s.verify(DAY_NS + ms * MS, 1021 + sold - 78);
                        s.assert_review();
                        let sid = &s.gate.status().per_strategy[SID];
                        assert_eq!(sid.daily_pnl, Decimal::from(sold - 78));
                        assert!(sid.paused);
                    }
                    s.resume_review();
                    s.resume_affected();
                    assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                }
            }
        }
    }

    #[test]
    fn recovery_quotes_cannot_mark_an_unpublished_increase_at_the_old_price() {
        for price in [101, 102] {
            let mut s = Session::new(None, None);
            let buy = s.yesterday_add();
            let sell = prop(
                "Y-EXIT",
                BTC,
                Some(SID),
                OrderSide::Sell,
                "110.00",
                "1.0000",
                false,
            );
            let today = prop(
                "ADD",
                BTC,
                Some(SID),
                OrderSide::Buy,
                &format!("{price}.00"),
                "1.0000",
                false,
            );
            for o in [&sell, &today] {
                s.gate.admit(std::slice::from_ref(o)).unwrap();
            }
            s.verify(DAY_NS, 1021);
            s.gate.reset_drawdown_watermarks().unwrap();
            edit(&s.gate, Some(SID), 10);
            s.gate.set_reconcile_blocking(true);
            s.cached_btc(&buy, DAY_NS - 2 * MS);
            s.cached_btc(&sell, DAY_NS - MS);
            s.mark(price, DAY_NS + MS);
            s.cached_btc(&today, DAY_NS + 2 * MS);
            s.mark(price, DAY_NS + 3 * MS);
            assert!(!s.gate.status().per_strategy[SID].paused);
            s.verify_at(DAY_NS + 4 * MS, 1021 + price - 91, price);
            s.resume_review();
            assert_eq!(
                s.gate.status().per_strategy[SID].daily_pnl,
                Decimal::from(price - 91)
            );
            s.resume_affected();
            s.mark(90, DAY_NS + 5 * MS);
            assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
        }
    }

    #[test]
    fn reviewed_batches_do_not_predict_realized_results_from_cached_turnover() {
        for (reset, blocked, fee) in [
            (false, false, None),
            (false, true, None),
            (true, true, None),
            (true, true, Some(10)),
            (true, true, Some(11)),
            (true, true, Some(13)),
        ] {
            for reverse in [false, true] {
                let mut s = Session::new(None, Some(10));
                let old = s.order("OLD", SID);
                let [buy, sell] = s.pair(SID, "101.00");
                s.verify(DAY_NS, 991);
                if reset {
                    s.gate.reset_drawdown_watermarks().unwrap();
                }
                s.gate.set_reconcile_blocking(blocked);
                let pos = PositionId::from("AHEAD");
                let mut batch = Vec::new();
                for (i, o) in [&old, &buy, &sell]
                    .into_iter()
                    .take(if fee.is_some() { 3 } else { 2 })
                    .enumerate()
                {
                    let ns = if reset {
                        [DAY_NS - MS, DAY_NS + MS, DAY_NS + 2 * MS][i]
                    } else {
                        DAY_NS - (2 - i as u64) * MS
                    };
                    let cost = if i == 2 { fee.unwrap_or_default() } else { 0 };
                    let f = cache_trade(
                        &mut s.cache,
                        &s.eth,
                        s.btc.account_id,
                        o,
                        (
                            Quantity::from("1.0000"),
                            Some(Money::new(f64::from(cost), Currency::USDC())),
                        ),
                        ns.into(),
                        pos,
                    );
                    if i == 0 {
                        s.cache
                            .add_position(&Position::new(&s.eth, f.clone()), OmsType::Netting)
                            .unwrap();
                    } else {
                        s.cache.update_position_from_fill(pos, &f).unwrap();
                    }
                    batch.push(f);
                }
                if reverse {
                    batch.reverse();
                }
                for f in &batch {
                    s.gate.on_cached_fill(&s.cache, f);
                }
                let pnl = fee.map_or(0, |v| 1 - v);
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some("recovery_in_progress")
                );
                for f in &batch {
                    s.gate.on_live_fill(&s.cache, f);
                }
                for ms in [3, 4] {
                    s.verify(DAY_NS + ms * MS, 991 + i64::from(pnl));
                    let st = s.gate.status();
                    assert_eq!(st.current_equity, Some((991 + i64::from(pnl)).into()));
                    assert!(st.paused && st.per_strategy[SID].paused && !st.recovering);
                    if reset {
                        s.assert_review();
                    }
                }
                s.gate.set_paused(false, None).unwrap();
                s.resume_affected();
            }
        }
    }

    #[test]
    fn account_receipt_keeps_the_strategy_loss_on_confirmed_inventory_and_today_trades() {
        for (buy, mark, loss) in [(None, 81, 10), (Some(85), 82, 12), (Some(100), 91, 9)] {
            for sequence in ["SBC", "SCB", "CBS", "BSC"] {
                let mut s = Session::new(None, None);
                let order = |name, side, price, reduce| {
                    let o = prop(
                        name,
                        BTC,
                        Some(SID),
                        side,
                        &format!("{price}.00"),
                        "1.0000",
                        reduce,
                    );
                    s.gate.admit(std::slice::from_ref(&o)).unwrap();
                    o
                };
                let old_buy = order("OLD-B", OrderSide::Buy, 80, false);
                let old_sell = order("OLD-S", OrderSide::Sell, 110, true);
                let today = buy.map(|p| order("NOW", OrderSide::Buy, p, false));
                s.verify(DAY_NS, 1021);
                s.gate.reset_drawdown_watermarks().unwrap();
                edit(&s.gate, Some(SID), 10);
                s.gate.set_reconcile_blocking(true);
                for op in sequence.chars() {
                    match op {
                        'S' => s.cached_btc(&old_sell, DAY_NS - MS),
                        'B' => s.cached_btc(&old_buy, DAY_NS - 2 * MS),
                        _ => {
                            if let Some(o) = &today {
                                s.cached_btc(o, DAY_NS + MS);
                            }
                        }
                    }
                }
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some("recovery_in_progress")
                );
                for ms in [2, 3] {
                    s.verify_at(DAY_NS + ms * MS, 1021 - loss, mark);
                    s.assert_review();
                    assert_eq!(
                        s.gate.status().per_strategy[SID].daily_pnl,
                        Decimal::from(-loss)
                    );
                }
                s.resume_review();
                assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
                if loss >= 10 {
                    assert!(s.gate.set_strategy_paused(SID, false).is_err());
                } else {
                    s.resume_affected();
                }
                assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
            }
        }
    }

    #[test]
    fn cache_ahead_executions_keep_identity_across_reset_and_netting_reopen() {
        for early in [false, true] {
            for reopen in [false, true] {
                let mut s = Session::new(None, Some(10));
                let pos = PositionId::from("BATCH");
                let mut orders = if reopen {
                    s.pair(SID, "101.00").to_vec()
                } else {
                    vec![s.order("A", SID), s.order("B", SID)]
                };
                if reopen {
                    orders.push(s.order("NEW", SID));
                }
                s.verify(DAY_NS, 991);
                if !early {
                    s.gate.reset_drawdown_watermarks().unwrap();
                }
                let mut batch = Vec::new();
                for (i, o) in orders.iter().enumerate() {
                    let ns = if i == 2 {
                        DAY_NS + MS
                    } else {
                        DAY_NS - (3 - i as u64) * MS
                    };
                    let f = cache_trade(
                        &mut s.cache,
                        &s.eth,
                        s.btc.account_id,
                        o,
                        (
                            Quantity::from("1.0000"),
                            Some(Money::new(0., Currency::USDC())),
                        ),
                        ns.into(),
                        pos,
                    );
                    if s.cache.position(&pos).is_some() {
                        s.cache.update_position_from_fill(pos, &f).unwrap();
                    } else {
                        s.cache
                            .add_position(&Position::new(&s.eth, f.clone()), OmsType::Netting)
                            .unwrap();
                    }
                    batch.push(f);
                }
                if reopen {
                    assert_eq!(s.cache.position(&pos).unwrap().events.len(), 1);
                }
                for f in &batch {
                    s.gate.on_cached_fill(&s.cache, f);
                }
                if !early {
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("recovery_in_progress")
                    );
                }
                s.verify(DAY_NS + 2 * MS, 991);
                if early {
                    assert_eq!(
                        opening_result(&s.gate).as_deref(),
                        Some("risk_breach_halted")
                    );
                    s.gate.set_paused(false, None).unwrap();
                    s.resume_affected();
                    s.gate.reset_drawdown_watermarks().unwrap();
                } else {
                    s.assert_review();
                    s.resume_review();
                    s.resume_affected();
                }
                for f in &batch {
                    s.gate.on_live_fill(&s.cache, f);
                    assert_eq!(opening_result(&s.gate), None);
                }
                s.verify(DAY_NS + 3 * MS, 991);
                assert_eq!(s.gate.status().per_strategy[SID].daily_pnl, Decimal::ZERO);
                assert_eq!(opening_result(&s.gate), None);
                assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
            }
        }
    }

    #[test]
    fn a_verified_balance_does_not_pay_the_strategys_fee() {
        for report in [false, true] {
            for fee in [9, 10, 12] {
                let mut s = Session::new(None, None);
                let prior = s.btc_order("PRIOR", OrderSide::Sell, "105.00", "1.0000");
                let new = s.order("NEXT", SID);
                s.start_review(1005);
                s.cached_btc(&prior, DAY_NS - MS);
                let trade = s.write_report(&new, DAY_NS + MS, fee, report);
                s.verify(DAY_NS + 2 * MS, 1005 - fee);
                for i in 3..=4 {
                    s.gate
                        .on_fill_with_reports(&s.cache, &trade, true, None, |_| Ok(Vec::new()));
                    let st = s.gate.status();
                    assert_eq!(st.current_equity, Some((1005 - fee).into()));
                    assert_eq!(st.per_strategy[SID].daily_pnl, Decimal::from(-fee));
                    s.verify(DAY_NS + i * MS, 1005 - fee);
                }
                s.resume_review();
                assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
                assert_eq!(s.gate.set_strategy_paused(SID, false).is_ok(), fee < 10);
                assert_eq!(opening_result(&s.gate).is_none(), fee < 10);
            }
        }
    }

    #[test]
    fn only_a_connected_first_quote_can_reprice_a_late_single_opening() {
        for report in [false, true] {
            for mode in ["live", "recovering", "stale"] {
                let mut s = Session::new(Some(10), Some(10));
                let order = s.order("OPEN", SID);
                s.verify(DAY_NS, 991);
                if mode == "recovering" {
                    s.gate.set_reconcile_blocking(true);
                }
                let f = s.write_report(&order, DAY_NS - MS, 0, report);
                let mut q = test_book(s.eth.id(), "89.00", "91.00").quote.unwrap();
                q.ts_event = UnixNanos::from(if mode == "stale" {
                    DAY_NS - 2 * MS
                } else {
                    DAY_NS + MS
                });
                q.ts_init = q.ts_event;
                s.gate
                    .on_fill_with_reports(&s.cache, &f, true, Some(&q), |_| Ok(Vec::new()));
                let st = s.gate.status();
                let live = mode == "live";
                assert_eq!(st.paused, live);
                assert_eq!(
                    st.per_strategy[SID].daily_pnl,
                    if live { -Decimal::TEN } else { Decimal::ZERO }
                );
                assert_eq!(st.day_start_equity, Some(991.into()));
                s.verify(DAY_NS + 2 * MS, 991);
                assert_valuation(&s.gate, 991, 0, 0, live, live);
            }
        }
    }

    #[test]
    fn two_sequential_native_inferences_do_not_form_a_late_report_batch() {
        for preblocked in [false, true] {
            let mut s = Session::new(Some(10), None);
            let legs = s.pair(SID, "101.00");
            s.verify(DAY_NS, 991);
            s.gate.reset_drawdown_watermarks().unwrap();
            if preblocked {
                s.gate.set_reconcile_blocking(true);
            }
            for (i, order) in legs.iter().enumerate() {
                let f = s.write_report(order, DAY_NS - (2 - i as u64) * MS, 0, true);
                s.gate.on_fill_with_reports(&s.cache, &f, true, None, |o| {
                    Ok(vec![*o.trade_ids()[0]])
                });
            }
            s.verify(DAY_NS + MS, 991);
            assert_eq!(opening_result(&s.gate), None);
        }
    }

    #[test]
    fn a_flat_batch_needs_review_even_if_its_balance_was_published_first() {
        for before in [false, true] {
            let mut s = Session::new(None, Some(10));
            let [a, b] = s.pair(SID, "101.00");
            let old = s.order("QUEUED", SID);
            s.verify(DAY_NS, 991);
            let epoch = s.gate.dispatch_epoch();
            let a = s.write_eth(&a, DAY_NS + MS, 0);
            let b = s.write_eth(&b, DAY_NS + 2 * MS, 11);
            if before {
                s.verify(DAY_NS + 3 * MS, 981);
            }
            for f in [&b, &a, &b] {
                s.gate.on_live_fill(&s.cache, f);
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some(if before {
                        "strategy_halted"
                    } else {
                        "recovery_in_progress"
                    })
                );
            }
            s.verify(DAY_NS + 4 * MS, 981);
            assert_eq!(s.gate.status().current_equity, Some(981.into()));
            s.resume_affected();
            assert!(!s.gate.can_dispatch(&old.client_order_id, epoch));
            for f in [&a, &b] {
                s.gate.on_live_fill(&s.cache, f);
            }
            s.verify(DAY_NS + 5 * MS, 981);
            assert_eq!(opening_result(&s.gate), None);
            let next = s.order("LATER", SID);
            let new = s.write_eth(&next, DAY_NS + 6 * MS, 10);
            s.gate.on_live_fill(&s.cache, &new);
            assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
            assert!(s.gate.set_strategy_paused(SID, false).is_err());
        }
    }

    #[test]
    fn only_first_seen_pre_reset_day_executions_require_review() {
        for mode in [
            "live",
            "cached",
            "raw-cache",
            "older",
            "first-day",
            "no-late",
        ] {
            let mut s = Session::new(None, None);
            let pair = s.pair(SID, "101.00");
            let day = if mode == "older" { 2 * DAY_NS } else { DAY_NS };
            if mode != "first-day" {
                s.verify(DAY_NS, 990);
            }
            if day > DAY_NS {
                s.verify(day, 990);
            }
            if mode == "first-day" {
                let mut g = s.gate.inner.lock().unwrap();
                g.ledger.day_utc_index = Some(1);
                g.ledger.prior_close = None;
            }
            s.gate.reset_drawdown_watermarks().unwrap();
            if mode == "cached" || mode == "older" || mode == "first-day" {
                s.gate.set_reconcile_blocking(true);
            }
            if mode == "raw-cache" {
                s.cached_eth_lot(&pair[0], 1, DAY_NS - 2 * MS, PositionId::from("OLD"));
                s.cached_eth_lot(&pair[1], 1, DAY_NS - MS, PositionId::from("OLD"));
            } else if mode != "no-late" {
                s.replay_pair(&pair, DAY_NS - 2 * MS, 1);
            }
            let pre = opening_result(&s.gate);
            s.verify(day + MS, 990);
            let st = s.gate.status();
            let first = opening_result(&s.gate);
            if mode == "no-late" {
                assert_eq!(first, None);
                assert!(!st.paused && !st.recovering);
                continue;
            }
            assert_eq!(pre.as_deref(), Some("recovery_in_progress"));
            assert_eq!(first.as_deref(), Some("risk_breach_halted"));
            assert_eq!(st.current_equity, Some(990.into()));
            s.resume_review();
            assert_eq!(opening_result(&s.gate), None);
            s.verify(day + 2 * MS, 990);
            assert_eq!(opening_result(&s.gate), None);
        }
    }

    #[test]
    fn a_balance_alone_cannot_confirm_a_late_execution_or_revive_an_order() {
        let mut s = Session::new(None, Some(10));
        let old = s.order("OLD", SID);
        let waiting = s.order("WAIT", OTHER);
        let epoch = s.gate.dispatch_epoch();
        s.verify(DAY_NS, 991);
        s.gate.reset_drawdown_watermarks().unwrap();
        let fill = s.fill(&old, 1, false);
        s.gate.set_reconcile_blocking(false);
        s.gate.on_equity_at(980.into(), DAY_NS / MS + 1);
        assert!(
            !s.gate
                .on_account_valuation(980.into(), DAY_NS + MS, &HashMap::new())
        );
        assert!(!s.gate.on_account_valuation(
            980.into(),
            DAY_NS - MS,
            &HashMap::from([(s.btc.instrument_id, 91.into()), (s.eth.id(), 100.into())])
        ));
        assert_eq!(s.gate.status().current_equity, Some(991.into()));
        assert_eq!(
            opening_result(&s.gate).as_deref(),
            Some("recovery_in_progress")
        );
        assert!(!s.gate.can_dispatch(&waiting.client_order_id, epoch));
        s.verify(DAY_NS + 2 * MS, 990);
        s.resume_review();
        assert!(!s.gate.on_live_fill(&s.cache, &fill));
        s.gate.on_cached_fill(&s.cache, &fill);
        s.resume_affected();
        assert!(!s.gate.can_dispatch(&waiting.client_order_id, epoch));
        s.mark(80, DAY_NS + 3 * MS);
        assert_eq!(opening_result(&s.gate).as_deref(), Some("strategy_halted"));
        assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
    }

    #[test]
    fn a_clean_rollover_ends_the_manual_reset_window() {
        let mut s = Session::new(None, None);
        let today = s.pair(SID, "101.00");
        let old = s.pair(OTHER, "101.00");
        s.verify(DAY_NS, 991);
        s.gate.reset_drawdown_watermarks().unwrap();
        s.replay_pair(&today, DAY_NS, 0);
        s.verify(DAY_NS + 2 * MS, 992);
        assert_eq!(opening_result(&s.gate), None);
        assert!(s.gate.inner.lock().unwrap().ledger.reset.is_some());
        s.verify(2 * DAY_NS, 992);
        assert!(s.gate.inner.lock().unwrap().ledger.reset.is_none());
        s.replay_pair(&old, DAY_NS - 2 * MS, 1);
        s.verify(2 * DAY_NS + MS, 991);
        assert_eq!(opening_result(&s.gate), None);
    }

    #[test]
    fn a_previously_projected_native_trade_is_not_new_after_reset() {
        let mut s = Session::new(None, None);
        let order = s.order("PAID", SID);
        let fill = s.fill(&order, 1, false);
        s.verify(DAY_NS, 990);
        for _ in 0..2 {
            s.gate.reset_drawdown_watermarks().unwrap();
            // A rebuilt projection can present the original delta again.
            s.gate
                .sync_from_snapshot(&[(s.btc.instrument_id, Decimal::ONE, 91.into())], &[]);
            s.gate.set_reconcile_blocking(true);
            s.gate.on_cached_fill(&s.cache, &fill);
            assert!(!s.gate.inner.lock().unwrap().ledger.pending_reset());
            s.verify(DAY_NS + MS, 990);
            assert_eq!(opening_result(&s.gate), None);
            assert_eq!(s.gate.status().day_start_equity, Some(990.into()));
        }
    }

    #[test]
    fn a_covered_round_trip_is_independent_of_another_open_position() {
        for owner in [SID, OTHER] {
            for extra_first in [false, true] {
                for initial in [990, 991] {
                    let mut s = Session::new(None, None);
                    let pair = s.pair(SID, "101.00");
                    let extra = s.order("EXTRA", owner);
                    s.verify(DAY_NS, initial);
                    s.gate.reset_drawdown_watermarks().unwrap();
                    s.gate.set_reconcile_blocking(true);
                    if extra_first {
                        s.fill(&extra, 0, true);
                    }
                    s.replay_pair(&pair, DAY_NS - 3 * MS, 1);
                    if !extra_first {
                        s.fill(&extra, 0, true);
                    }
                    for (step, wrong) in [(1, 989), (2, 991)] {
                        s.verify(DAY_NS + step * MS, wrong);
                        s.assert_review();
                        assert_eq!(s.gate.status().current_equity, Some(wrong.into()));
                    }
                    s.verify(DAY_NS + 3 * MS, 990);
                    assert_eq!(s.gate.status().current_equity, Some(990.into()));
                    assert_eq!(s.gate.status().day_start_equity, Some(initial.into()));
                    s.resume_review();
                    s.verify(DAY_NS + 4 * MS, 990);
                    assert_eq!(opening_result(&s.gate), None);
                }
            }
        }
    }

    #[test]
    fn late_fees_already_in_the_previous_balance_cannot_be_charged_again() {
        for prior in [990, 991] {
            for reverse in [false, true] {
                let mut s = Session::new(Some(11), None);
                let mut orders = s.pair(SID, "101.00");
                s.verify(DAY_NS - 4 * MS, 991);
                s.verify(DAY_NS - MS, prior);
                s.verify(DAY_NS, 990);
                s.gate.reset_drawdown_watermarks().unwrap();
                s.gate.set_reconcile_blocking(true);
                if reverse {
                    orders.reverse();
                }
                s.replay_pair(&orders, DAY_NS - 3 * MS, 1);
                assert!(!s.gate.status().paused);
                s.verify(DAY_NS + MS, 989);
                let st = s.gate.status();
                s.assert_review();
                assert_eq!(st.current_equity, Some(989.into()));
                s.resume_review();
                for n in [2, 3] {
                    s.verify(DAY_NS + n * MS, 990);
                    s.check(990, false, false);
                    assert_eq!(
                        s.gate
                            .inner
                            .lock()
                            .unwrap()
                            .ledger
                            .prior_close
                            .as_ref()
                            .unwrap()
                            .end,
                        Decimal::from(prior)
                    );
                }
            }
        }
    }

    #[test]
    fn independent_batches_require_two_receipts_even_at_the_same_stamp() {
        for first in [SID, OTHER] {
            let mut s = Session::new(None, None);
            let a = s.pair(SID, "101.00");
            let b = s.pair(OTHER, "101.00");
            s.verify(DAY_NS, 989);
            s.gate.reset_drawdown_watermarks().unwrap();
            s.gate.set_reconcile_blocking(true);
            let mut trips = [(&a, 4), (&b, 2)];
            if first == OTHER {
                trips.reverse();
            }
            for (orders, stamp) in trips {
                s.replay_pair(orders, DAY_NS - stamp * MS, 1);
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some("recovery_in_progress")
                );
                s.verify(DAY_NS + MS, 990);
                assert_eq!(s.gate.status().current_equity, Some(990.into()));
                s.resume_review();
                assert_eq!(opening_result(&s.gate), None);
                s.gate.set_reconcile_blocking(true);
            }
            s.verify(DAY_NS + 2 * MS, 989);
            s.check(989, false, false);
        }
    }

    #[test]
    fn a_delayed_reset_with_offsetting_cash_still_needs_review() {
        let mut s = Session::new(None, None);
        let gain = s.pair(OTHER, "101.00");
        let loss = s.pair(SID, "101.00");
        s.verify(DAY_NS + 3 * MS, 991);
        s.gate.reset_drawdown_watermarks().unwrap();
        s.gate.set_reconcile_blocking(true);
        s.replay_pair(&gain, DAY_NS + MS, 0);
        s.replay_pair(&loss, DAY_NS - 2 * MS, 1);
        s.verify(DAY_NS + 4 * MS, 991);
        assert_eq!(s.gate.status().current_equity, Some(991.into()));
        s.resume_review();
        s.verify(DAY_NS + 5 * MS, 991);
        assert_eq!(opening_result(&s.gate), None);
    }

    impl Session {
        fn cached_eth_lot(
            &mut self,
            order: &ProposedRiskOrder,
            fee: i64,
            time: u64,
            pos: PositionId,
        ) {
            let fill = cache_trade(
                &mut self.cache,
                &self.eth,
                self.btc.account_id,
                order,
                (
                    Quantity::from_decimal(order.quantity).unwrap(),
                    Some(Money::new(fee as f64, Currency::USDC())),
                ),
                time.into(),
                pos,
            );
            if self.cache.position(&pos).is_some() {
                self.cache.update_position_from_fill(pos, &fill).unwrap();
            } else {
                self.cache
                    .add_position(&Position::new(&self.eth, fill.clone()), OmsType::Netting)
                    .unwrap();
            }
            for _ in 0..2 {
                self.gate.on_cached_fill(&self.cache, &fill);
            }
        }
    }

    #[test]
    fn split_and_equal_native_fills_keep_their_own_cash_before_a_net_add() {
        // Fee-bearing trades and zero-fee splits can share the same timestamp.
        for (buys, sells, paid) in [(2, 1, 1), (1, 2, 1), (2, 2, 1), (2, 2, 2)] {
            for reverse in [true, false] {
                let mut s = Session::new(None, None);
                let mut lots = Vec::new();
                for (side, count, price, time) in [
                    (OrderSide::Buy, buys, "100.00", 3),
                    (OrderSide::Sell, sells, "101.00", 2),
                ] {
                    for part in 0..count {
                        let size = if count == paid { "1.0000" } else { "0.5000" };
                        let o = prop(
                            &format!("PART-{}", lots.len()),
                            ETH,
                            Some(SID),
                            side,
                            price,
                            size,
                            false,
                        );
                        s.gate.admit(std::slice::from_ref(&o)).unwrap();
                        lots.push((o, i64::from(part < paid), time));
                    }
                }
                lots.push((s.order("NET", SID), 0, 1));
                if reverse {
                    lots.reverse();
                }
                let real = 991 - paid;
                s.verify(DAY_NS, real);
                s.gate.reset_drawdown_watermarks().unwrap();
                s.gate.set_reconcile_blocking(true);
                for (o, fee, time) in lots {
                    s.cached_eth_lot(&o, fee, DAY_NS - time * MS, PositionId::from("ONE-LOT"));
                }
                s.verify(DAY_NS + MS, real - paid);
                s.assert_review();
                assert_eq!(s.gate.status().current_equity, Some((real - paid).into()));
                for i in [2, 3] {
                    s.verify(DAY_NS + i * MS, real);
                    assert_eq!(s.gate.status().current_equity, Some(real.into()));
                    s.assert_review();
                }
                s.resume_review();
                s.verify(DAY_NS + 4 * MS, real);
                assert_eq!(opening_result(&s.gate), None);
            }
        }
    }

    #[test]
    fn an_unrelated_flat_round_trip_cannot_mark_a_new_position() {
        for sold in [80, 82] {
            let mut s = Session::new(None, Some(10));
            let old = [
                prop(
                    "OLD-B",
                    ETH,
                    Some(OTHER),
                    OrderSide::Buy,
                    "130.00",
                    "1.0000",
                    false,
                ),
                prop(
                    "OLD-S",
                    ETH,
                    Some(OTHER),
                    OrderSide::Sell,
                    "131.00",
                    "1.0000",
                    false,
                ),
            ];
            for order in &old {
                s.gate.admit(std::slice::from_ref(order)).unwrap();
            }
            let add = s.order("NEW", SID);
            let sell = prop(
                "SELL",
                BTC,
                Some(SID),
                OrderSide::Sell,
                &format!("{sold}.00"),
                "1.0000",
                true,
            );
            s.gate.admit(std::slice::from_ref(&sell)).unwrap();
            s.verify(DAY_NS, 992);
            s.gate.reset_drawdown_watermarks().unwrap();
            edit(&s.gate, None, 10);
            s.gate.set_reconcile_blocking(true);
            s.replay_pair(&old, DAY_NS - 2 * MS, 0);
            s.cached_eth_lot(&add, 0, DAY_NS + MS, PositionId::from("NEW"));
            assert_eq!(
                s.gate.inner.lock().unwrap().ledger.position_mark_px[&s.eth.id()],
                Decimal::from(100)
            );
            s.cached_btc(&sell, DAY_NS + 2 * MS);
            let hit = sold == 80;
            let st = s.gate.status();
            assert_eq!(st.paused, hit);
            assert_eq!(st.per_strategy[SID].paused, hit);
            s.submit_image(DAY_NS + 3 * MS, 992, 91, 191 - sold);
            s.gate.set_reconcile_blocking(false);
            let end = s.gate.status();
            assert!(!end.recovering);
            assert_eq!(end.peak_equity, Some(992.into()));
            assert_eq!(end.current_equity, Some(992.into()));
            assert_eq!(end.per_strategy[SID].paused, hit);
            assert_eq!(end.per_strategy[SID].daily_pnl, Decimal::ZERO);
            s.resume_review();
            assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
            assert_eq!(
                opening_result(&s.gate).as_deref(),
                hit.then_some("strategy_halted")
            );
        }
    }

    #[test]
    fn a_real_close_retires_the_verified_price_even_with_pending_fills() {
        let mut s = Session::new(None, None);
        let buy = s.yesterday_add();
        let old = prop(
            "OLD",
            BTC,
            Some(SID),
            OrderSide::Sell,
            "92.00",
            "1.0000",
            true,
        );
        let sell = prop(
            "CLOSE",
            BTC,
            Some(SID),
            OrderSide::Sell,
            "100.00",
            "1.0000",
            true,
        );
        let open = prop(
            "REOPEN",
            BTC,
            Some(SID),
            OrderSide::Buy,
            "83.00",
            "1.0000",
            false,
        );
        for order in [&old, &sell, &open] {
            s.gate.admit(std::slice::from_ref(order)).unwrap();
        }
        s.verify_at(DAY_NS, 1001, 100);
        s.gate.reset_drawdown_watermarks().unwrap();
        s.gate.set_reconcile_blocking(true);
        for (order, t) in [
            (&buy, DAY_NS - 2 * MS),
            (&old, DAY_NS - MS),
            (&sell, DAY_NS + MS),
            (&open, DAY_NS + 2 * MS),
        ] {
            s.cached_btc(order, t);
        }
        assert_eq!(
            s.gate.inner.lock().unwrap().ledger.position_mark_px[&s.btc.instrument_id],
            Decimal::from(83)
        );
        s.verify_at(DAY_NS + 3 * MS, 1001, 83);
        assert_eq!(s.gate.status().peak_equity, Some(1001.into()));
        s.resume_review();
        s.check(1001, false, false);
    }

    #[test]
    fn netting_one_position_preserves_the_evidence_of_a_paid_pair() {
        for extra_first in [true, false] {
            let mut s = Session::new(None, None);
            let [buy, sell] = s.pair(SID, "101.00");
            let extra = s.order("EXTRA", SID);
            s.verify(DAY_NS, 990);
            s.gate.reset_drawdown_watermarks().unwrap();
            let first = if extra_first {
                s.fill(&extra, 0, true)
            } else {
                s.fill(&buy, 1, true)
            };
            let second = if extra_first {
                s.execute(&buy, 1, true, Some(&first))
            } else {
                s.execute(&extra, 0, true, Some(&first))
            };
            s.execute(&sell, 1, true, Some(&second));
            s.verify(DAY_NS + MS, 989);
            s.assert_review();
            assert_eq!(s.gate.status().current_equity, Some(989.into()));
            s.verify(DAY_NS + 2 * MS, 990);
            s.resume_review();
            s.verify(DAY_NS + 3 * MS, 990);
            assert_eq!(opening_result(&s.gate), None);
        }
    }

    #[test]
    fn a_pending_flat_does_not_turn_yesterdays_price_into_a_verified_mark() {
        for (px, sale, hit) in [(100, "90.00", true), (80, "80.00", false)] {
            for reverse in [false, true] {
                let mut s = Session::new(None, None);
                let add = s.yesterday_add();
                let close = prop(
                    "EXIT",
                    BTC,
                    Some(SID),
                    OrderSide::Sell,
                    "92.00",
                    "1.0000",
                    true,
                );
                s.gate.admit(std::slice::from_ref(&close)).unwrap();
                let gain = s.pair(OTHER, "102.00");
                s.verify_at(DAY_NS, 901 + px, px);
                s.gate.reset_drawdown_watermarks().unwrap();
                edit(&s.gate, None, 10);
                s.gate.set_reconcile_blocking(true);
                s.cached_btc(&close, DAY_NS - if reverse { MS } else { 2 * MS });
                s.cached_btc(&add, DAY_NS - if reverse { 2 * MS } else { MS });
                let sell = prop(
                    "TODAY",
                    BTC,
                    Some(SID),
                    OrderSide::Sell,
                    sale,
                    "1.0000",
                    true,
                );
                s.gate.admit(std::slice::from_ref(&sell)).unwrap();
                s.cached_btc(&sell, DAY_NS + MS);
                assert_eq!(
                    opening_result(&s.gate).as_deref(),
                    Some("recovery_in_progress")
                );
                assert!(!s.gate.status().paused);
                if hit {
                    s.replay_pair(&gain, DAY_NS + 2 * MS, 0);
                }
                s.verify_at(DAY_NS + 4 * MS, if hit { 993 } else { 981 }, px);
                assert!(!s.gate.status().recovering);
                assert_eq!(s.gate.status().peak_equity, Some((901 + px).into()));
                s.resume_review();
                s.verify_at(2 * DAY_NS, if hit { 993 } else { 981 }, px);
                assert_eq!(opening_result(&s.gate), None);
                assert!(
                    !s.gate
                        .inner
                        .lock()
                        .unwrap()
                        .ledger
                        .position_mark_px
                        .contains_key(&s.btc.instrument_id)
                );
            }
        }
    }

    #[test]
    fn pending_overnight_size_cannot_trip_or_mask_a_strategy_limit() {
        for buy_first in [true, false] {
            for sell_today in [true, false] {
                let mut s = Session::new(None, Some(10));
                let add = s.yesterday_add();
                let close = prop(
                    "EXIT",
                    BTC,
                    Some(SID),
                    OrderSide::Sell,
                    "92.00",
                    "1.0000",
                    true,
                );
                s.gate.admit(std::slice::from_ref(&close)).unwrap();
                s.verify_at(DAY_NS, 986, 85);
                s.gate.reset_drawdown_watermarks().unwrap();
                s.gate.set_reconcile_blocking(true);
                let legs = if buy_first {
                    [&add, &close]
                } else {
                    [&close, &add]
                };
                for (i, leg) in legs.into_iter().enumerate() {
                    s.cached_btc(leg, DAY_NS - (2 - i as u64) * MS);
                    let st = s.gate.status();
                    assert!(st.recovering && !st.per_strategy[SID].paused);
                    assert_eq!(st.per_strategy[SID].daily_pnl, Decimal::from(-6));
                }
                if !buy_first && sell_today {
                    // The old sell flattened the market. Establish a real mark before
                    // measuring the independent sale, without clearing any strategy halt.
                    s.verify_at(DAY_NS, 986, 85);
                    s.resume_review();
                    s.resume_affected();
                    s.gate.set_reconcile_blocking(true);
                }
                if sell_today {
                    let sell = prop(
                        "TODAY",
                        BTC,
                        Some(SID),
                        OrderSide::Sell,
                        "80.00",
                        "1.0000",
                        true,
                    );
                    s.gate.admit(std::slice::from_ref(&sell)).unwrap();
                    s.cached_btc(&sell, DAY_NS + MS);
                    if !buy_first {
                        assert!(s.gate.status().per_strategy[SID].paused);
                    } else {
                        assert!(s.gate.status().recovering);
                    }
                }
                s.verify_at(DAY_NS + 2 * MS, if sell_today { 981 } else { 986 }, 85);
                if buy_first || !sell_today {
                    s.resume_review();
                    if !sell_today {
                        s.resume_affected();
                    }
                }
                assert_eq!(opening_for(&s.gate, BTC, OTHER), None);
                assert_eq!(
                    opening_for(&s.gate, BTC, SID).as_deref(),
                    sell_today.then_some("strategy_halted")
                );
            }
        }
    }

    #[test]
    fn independent_strategy_limits_follow_their_own_executions() {
        for clear_first in [false, true] {
            let mut s = Session::new(None, Some(10));
            edit(&s.gate, Some(OTHER), 1);
            let a = s.order("A", SID);
            let b = s.order("B", OTHER);
            s.mark(91, DAY_NS);
            if clear_first {
                s.gate.clear_strategy_limits(SID).unwrap();
            }
            edit(&s.gate, Some(SID), 19);
            edit(&s.gate, Some(OTHER), 19);
            s.fill(&a, 1, false);
            s.check(990, false, !clear_first);
            s.fill(&b, 1, false);
            let status = s.gate.status();
            assert_eq!(status.day_start_equity, Some(989.into()));
            assert_eq!(status.current_equity, Some(989.into()));
            assert_eq!(status.per_strategy[SID].paused, !clear_first);
            assert!(status.per_strategy[OTHER].paused);
            assert_eq!(
                opening_for(&s.gate, BTC, OTHER).as_deref(),
                Some("strategy_halted")
            );
        }
    }
}

#[test]
fn rollover_new_strategy_limit_only_counts_days_when_loss_tracking_was_enabled() {
    use nautilus_model::{
        enums::OmsType,
        types::{Currency, Money},
    };

    #[derive(Clone, Copy)]
    enum Enable {
        BeforeSample,
        AfterSample,
        AfterMidnight,
        RejectionsUntilMidnight,
    }

    let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
    for enable in [
        Enable::BeforeSample,
        Enable::AfterSample,
        Enable::AfterMidnight,
        Enable::RejectionsUntilMidnight,
    ] {
        for fee in [0, 1, 2] {
            for mark_first in [false, true] {
                let gate = VeloRiskGuard::in_memory();
                let set_limit = || {
                    gate.configure(
                        RiskLimitUpdate {
                            strategy: Some(SID.into()),
                            max_daily_loss: Some(Decimal::ONE),
                            ..Default::default()
                        },
                        None,
                    )
                    .unwrap();
                };
                if matches!(enable, Enable::BeforeSample) {
                    set_limit();
                }
                if matches!(enable, Enable::RejectionsUntilMidnight) {
                    gate.configure(
                        RiskLimitUpdate {
                            strategy: Some(SID.into()),
                            max_consecutive_rejections: Some(2),
                            ..Default::default()
                        },
                        None,
                    )
                    .unwrap();
                }
                gate.on_equity_at(1000.into(), 500);
                if matches!(enable, Enable::AfterSample) {
                    set_limit();
                }
                let mut cache = Cache::default();
                let btc = open_long(&gate, &mut cache, BTC);
                gate.on_mark(btc.instrument_id, 100.into(), DAY_NS - 3_000_000);
                cache.add_instrument(inst.clone()).unwrap();
                let entry = prop(
                    "OPEN",
                    ETH,
                    Some(SID),
                    OrderSide::Buy,
                    "100.00",
                    "1.0000",
                    false,
                );
                gate.admit(std::slice::from_ref(&entry)).unwrap();
                let fill = cache_trade(
                    &mut cache,
                    &inst,
                    btc.account_id,
                    &entry,
                    (
                        Quantity::from("1.0000"),
                        Some(Money::new(fee as f64, Currency::USDC())),
                    ),
                    UnixNanos::from(DAY_NS - 1_000_000),
                    PositionId::from("OPEN"),
                );
                cache
                    .add_position(&Position::new(&inst, fill.clone()), OmsType::Netting)
                    .unwrap();
                let tracked = matches!(enable, Enable::BeforeSample | Enable::AfterSample);
                let roll = || {
                    gate.on_mark(btc.instrument_id, 100.into(), DAY_NS);
                    if !tracked {
                        set_limit();
                    }
                };
                if mark_first {
                    roll();
                }
                assert!(!gate.on_live_fill(&cache, &fill));
                if !mark_first {
                    roll();
                }
                assert!(!gate.on_live_fill(&cache, &fill));
                let start = 1000 - fee;
                assert!(gate.on_account_valuation(
                    start.into(),
                    DAY_NS + 1_000_000,
                    &HashMap::from([(btc.instrument_id, 100.into()), (inst.id(), 100.into())]),
                ));
                assert_valuation(&gate, start, 0, 0, false, tracked && fee != 0);
            }
        }
    }
}

#[test]
fn rollover_new_limit_preserves_existing_strategy_pnl() {
    let gate = rollover_guard(None);
    gate.on_equity_at(1000.into(), 500);
    let btc = open_long(&gate, &mut Cache::default(), BTC);
    gate.on_mark(btc.instrument_id, 98.into(), DAY_NS - 1_000_000);
    gate.configure(
        RiskLimitUpdate {
            strategy: Some(SID.into()),
            max_daily_loss: Some(2.into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    assert_valuation(&gate, 1000, 2, -2, false, true);
    gate.on_mark(btc.instrument_id, 98.into(), DAY_NS);
    assert_valuation(&gate, 998, 0, 0, false, true);
}

#[test]
fn rollover_new_account_image_saves_the_close_without_any_strategy_limit() {
    for unrelated_limit in [false, true] {
        for rebuild in [false, true] {
            let mut config = PersistedRiskConfig {
                max_daily_loss: Some(Decimal::TEN),
                ..Default::default()
            };
            if unrelated_limit {
                config.per_strategy.insert(
                    "OTHER-2".into(),
                    StrategyRiskLimit {
                        max_daily_loss: Some(Decimal::TEN),
                        ..Default::default()
                    },
                );
            }
            let gate = VeloRiskGuard::in_memory_with_config(config).unwrap();
            gate.on_equity_at(1000.into(), 500);
            let mut cache = Cache::default();
            let first = open_long(&gate, &mut cache, ETH);
            let id = first.instrument_id;
            gate.on_mark(id, 110.into(), DAY_NS - 3_000_000);
            let order = prop(
                "ADD",
                ETH,
                Some(SID),
                OrderSide::Buy,
                "105.00",
                "1.0000",
                false,
            );
            gate.admit(std::slice::from_ref(&order)).unwrap();
            let sync = |cache: &Cache, ns, equity| {
                let t = UnixNanos::from(ns);
                let mark = MarkPriceUpdate::new(id, Price::from("104.00"), t, t);
                gate.sync_verified_account(
                    cache,
                    &id.venue,
                    &first.account_id,
                    t.as_millis(),
                    equity,
                    &[mark],
                )
            };
            if rebuild {
                gate.set_reconcile_blocking(true);
                assert!(
                    gate.sync_verified_account(
                        &cache,
                        &id.venue,
                        &first.account_id,
                        DAY_NS / 1_000_000,
                        0.into(),
                        &[]
                    )
                    .is_err()
                );
                assert!(sync(&cache, DAY_NS - 4_000_000, 0.into()).is_err());
            } else {
                assert!(!gate.on_account_valuation(0.into(), DAY_NS, &HashMap::new()));
            }
            assert_eq!(gate.status().current_equity, Some(1010.into()));
            assert_eq!(gate.status().day_start_equity, Some(1000.into()));
            assert_eq!(gate.inner.lock().unwrap().ledger.day_utc_index, Some(0));
            assert!(gate.inner.lock().unwrap().ledger.prior_close.is_none());
            if rebuild {
                sync(&cache, DAY_NS, 1004.into()).unwrap();
                gate.set_reconcile_blocking(false);
            } else {
                assert!(gate.on_account_valuation(
                    1004.into(),
                    DAY_NS,
                    &HashMap::from([(id, 104.into())])
                ));
            }
            assert_eq!(gate.status().day_start_equity, Some(1010.into()));
            assert_eq!(gate.status().current_equity, Some(1004.into()));
            // The first matched image really held only one lot in Cache.
            let inst = cache.instrument(&id).unwrap().clone();
            let add = add_execution(&mut cache, &inst, &order, Some(&first), DAY_NS - 1_000_000);
            assert!(gate.on_live_fill(&cache, &add));
            assert!(gate.reconcile_blocking());
            assert_eq!(gate.status().current_equity, Some(1004.into()));
            assert_eq!(
                opening_result(&gate).as_deref(),
                Some("recovery_in_progress")
            );
            for ms in [1, 1, 2] {
                gate.set_reconcile_blocking(true);
                sync(&cache, DAY_NS + ms * 1_000_000, 1003.into()).unwrap();
                gate.set_reconcile_blocking(false);
                assert!(!gate.on_live_fill(&cache, &add));
                let s = gate.status();
                // Yesterday's extra lot earned 110 - 105. Both lots
                // lose 110 - 104 today, independent of strategy settings.
                assert_eq!(s.day_start_equity, Some(1015.into()));
                assert_eq!(s.peak_equity, Some(1015.into()));
                assert_eq!(s.current_equity, Some(1003.into()));
                assert!(!s.recovering);
                assert!(s.paused);
                assert_eq!(opening_result(&gate).as_deref(), Some("risk_breach_halted"));
            }
        }
    }
}

#[test]
fn a_proven_previous_day_fee_can_latch_either_limit_without_debiting_today() {
    use nautilus_model::types::{Currency, Money};
    for (account, strategy) in [(true, true), (true, false), (false, true)] {
        for fee in [0, 1, 2] {
            for late in [false, true] {
                let mut config = rollover_config(account.then_some(Decimal::TEN));
                if !strategy {
                    config.per_strategy.get_mut(SID).unwrap().max_daily_loss = Some(20.into());
                }
                let gate = VeloRiskGuard::in_memory_with_config(config).unwrap();
                gate.on_equity_at(1_000.into(), 500);
                let mut cache = Cache::default();
                let first = open_long(&gate, &mut cache, BTC);
                let btc = first.instrument_id;
                gate.on_mark(btc, 91.into(), DAY_NS - 3_000_000);
                let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
                cache.add_instrument(inst.clone()).unwrap();
                let entry = prop(
                    "OPEN",
                    ETH,
                    Some(SID),
                    OrderSide::Buy,
                    "100.00",
                    "1.0000",
                    false,
                );
                gate.admit(std::slice::from_ref(&entry)).unwrap();
                let mut fill = add_execution(&mut cache, &inst, &entry, None, DAY_NS - 1_000_000);
                fill.commission = Some(Money::new(fee as f64, Currency::USDC()));
                if late {
                    gate.on_mark(btc, 91.into(), DAY_NS);
                }
                assert_eq!(gate.on_live_fill(&cache, &fill), account && fee != 0);
                if !late {
                    gate.on_mark(btc, 91.into(), DAY_NS);
                }
                let check = || {
                    assert_eq!(gate.inner.lock().unwrap().ledger.day_utc_index, Some(1));
                    assert_valuation(
                        &gate,
                        991 - fee,
                        0,
                        0,
                        account && fee != 0,
                        strategy && fee != 0,
                    );
                    assert_eq!(
                        opening_for(&gate, BTC, "OTHER-2").is_some(),
                        account && fee != 0
                    );
                };
                check();
                let t = UnixNanos::from(DAY_NS + 2_000_000);
                let marks = [
                    MarkPriceUpdate::new(btc, Price::from("91.00"), t, t),
                    MarkPriceUpdate::new(inst.id(), Price::from("100.00"), t, t),
                ];
                for _ in 0..2 {
                    assert!(!gate.on_live_fill(&cache, &fill));
                    gate.set_reconcile_blocking(true);
                    gate.sync_verified_account(
                        &cache,
                        &btc.venue,
                        &first.account_id,
                        t.as_millis(),
                        (991 - fee).into(),
                        &marks,
                    )
                    .unwrap();
                    gate.set_reconcile_blocking(false);
                    check();
                }
            }
        }
    }
}

#[test]
fn recovery_books_each_native_fee_on_the_execution_day_while_cash_stays_frozen() {
    use nautilus_model::{
        enums::OmsType,
        types::{Currency, Money},
    };
    let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
    for (account, strategy) in [(true, true), (true, false), (false, true)] {
        for fee in [0, 1, 2] {
            // Place the UTC boundary before the callback, after it, or
            // outside recovery altogether. Also test a loss only on day two.
            for (rolled, same_day, old_loss) in [
                (true, false, 9),
                (false, false, 9),
                (false, true, 9),
                (false, false, 0),
            ] {
                let mut cfg = rollover_config(account.then_some(Decimal::TEN));
                if !strategy {
                    cfg.per_strategy.clear();
                }
                let g = VeloRiskGuard::in_memory_with_config(cfg).unwrap();
                let mut cache = Cache::default();
                g.on_equity_at(1000.into(), 500);
                let btc = open_long(&g, &mut cache, BTC);
                let px = 100 - old_loss;
                g.on_mark(btc.instrument_id, px.into(), DAY_NS - 4_000_000);
                cache.add_instrument(inst.clone()).unwrap();
                let order = prop(
                    "ENTRY",
                    ETH,
                    Some(SID),
                    OrderSide::Buy,
                    "100.00",
                    "1.0000",
                    false,
                );
                g.admit(std::slice::from_ref(&order)).unwrap();
                if rolled {
                    g.on_mark(btc.instrument_id, px.into(), DAY_NS);
                }
                g.set_reconcile_blocking(true);
                let f = cache_trade(
                    &mut cache,
                    &inst,
                    btc.account_id,
                    &order,
                    (
                        Quantity::from("1.0000"),
                        Some(Money::new(fee as f64, Currency::USDC())),
                    ),
                    UnixNanos::from(DAY_NS - 2_000_000),
                    PositionId::from("ENTRY"),
                );
                cache
                    .add_position(&Position::new(&inst, f.clone()), OmsType::Netting)
                    .unwrap();
                let crossed = old_loss + fee >= 10;
                for _ in 0..2 {
                    g.on_cached_fill(&cache, &f);
                    assert_eq!(g.status().current_equity, Some((1000 - old_loss).into()));
                    assert!(g.reconcile_blocking());
                    assert!(opening_for(&g, BTC, "OTHER-2").is_some());
                }
                let ts = UnixNanos::from(if same_day {
                    DAY_NS - 1_000_000
                } else {
                    DAY_NS + 2_000_000
                });
                let marks = [
                    MarkPriceUpdate::new(btc.instrument_id, Price::new(px as f64, 2), ts, ts),
                    MarkPriceUpdate::new(inst.id(), Price::new((91 + old_loss) as f64, 2), ts, ts),
                ];
                for _ in 0..2 {
                    g.set_reconcile_blocking(true);
                    g.sync_verified_account(
                        &cache,
                        &inst.id().venue,
                        &f.account_id,
                        ts.as_millis(),
                        (991 - fee).into(),
                        &marks,
                    )
                    .unwrap();
                    g.set_reconcile_blocking(false);
                    assert!(!g.on_live_fill(&cache, &f));
                    let start = if same_day {
                        1000
                    } else {
                        1000 - old_loss - fee
                    };
                    let s = g.status();
                    assert_eq!(s.current_equity, Some((991 - fee).into()));
                    assert_eq!(s.day_start_equity, Some(start.into()));
                    assert_eq!(s.paused, account && crossed);
                    if strategy {
                        assert_eq!(s.per_strategy[SID].paused, crossed);
                        assert_eq!(s.per_strategy[SID].daily_pnl, (991 - fee - start).into());
                    }
                    assert_eq!(opening_result(&g).is_some(), crossed);
                    assert_eq!(
                        opening_for(&g, BTC, "OTHER-2").is_some(),
                        account && crossed
                    );
                }
            }
        }
    }
}

fn netting_flip(
    cache: &mut Cache,
    inst: &InstrumentAny,
    first: &OrderFilled,
    order: &ProposedRiskOrder,
    fee: i64,
    linked: bool,
) -> OrderFilled {
    use nautilus_model::{
        enums::OmsType,
        types::{Currency, Money},
    };
    let pos = first.position_id.unwrap();
    let fill = cache_trade(
        cache,
        inst,
        first.account_id,
        order,
        (
            Quantity::from_decimal(order.quantity).unwrap(),
            Some(Money::new(fee as f64, Currency::USDC())),
        ),
        UnixNanos::from(DAY_NS - 2_000_000),
        pos,
    );
    let (close, mut open) = fill
        .split_for_position_flip(first.last_qty, Some(pos), UUID4::new())
        .unwrap();
    assert_eq!(open.causation_id, Some(fill.event_id));
    if !linked {
        open.causation_id = Some(UUID4::new());
    }
    cache.update_position_from_fill(pos, &close).unwrap();
    cache
        .replace_position(&Position::new(inst, open), OmsType::Netting, true, false)
        .unwrap();
    fill
}

#[test]
fn a_netting_flip_settles_the_original_trade_once_and_marks_only_the_remainder() {
    use nautilus_model::types::Currency;
    let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
    let id = inst.id();
    for (side, opposite, adverse) in [
        (OrderSide::Buy, OrderSide::Sell, 106),
        (OrderSide::Sell, OrderSide::Buy, 94),
    ] {
        for (qty, remainder) in [("2.0000", 1), ("3.0000", 2)] {
            for fee in [0, 1] {
                for (overnight, cached, covered) in [
                    (false, false, false),
                    (true, false, false),
                    (true, true, false),
                    (true, true, true),
                ] {
                    let g = rollover_guard(Some(Decimal::TEN));
                    let mut cache = Cache::default();
                    cache.add_instrument(inst.clone()).unwrap();
                    g.on_equity_at(1000.into(), 500);
                    let orig = prop("ORIG", ETH, Some(SID), side, "100.00", "1.0000", false);
                    g.admit(std::slice::from_ref(&orig)).unwrap();
                    let first = add_execution(&mut cache, &inst, &orig, None, 2_000_000_000);
                    g.on_live_fill(&cache, &first);
                    let order = prop("FLIP", ETH, Some(SID), opposite, "100.00", qty, false);
                    g.admit(std::slice::from_ref(&order)).unwrap();
                    let f = netting_flip(&mut cache, &inst, &first, &order, fee, true);
                    let price = if overnight { adverse } else { 100 };
                    let loss = if overnight { 6 * remainder } else { fee };
                    let start = if overnight { 1000 - fee } else { 1000 };
                    let eq = (start - loss).into();
                    if covered {
                        assert!(g.on_account_valuation(
                            eq,
                            DAY_NS,
                            &HashMap::from([(id, price.into())])
                        ));
                    } else if overnight {
                        g.on_mark(id, price.into(), DAY_NS);
                    }
                    if cached {
                        g.set_reconcile_blocking(true);
                        g.on_cached_fill(&cache, &f);
                        g.on_cached_fill(&cache, &f);
                    } else {
                        g.on_live_fill(&cache, &f);
                        assert!(!g.on_live_fill(&cache, &f));
                        assert!(!g.reconcile_blocking());
                        assert_valuation(&g, start, loss, -loss, loss >= 10, loss >= 10);
                    }
                    let ts = UnixNanos::from(if overnight {
                        DAY_NS + 2_000_000
                    } else {
                        DAY_NS - 1_000_000
                    });
                    let mark = MarkPriceUpdate::new(id, Price::new(price as f64, 2), ts, ts);
                    g.set_reconcile_blocking(true);
                    g.sync_verified_account(
                        &cache,
                        &id.venue,
                        &f.account_id,
                        ts.as_millis(),
                        eq,
                        &[mark],
                    )
                    .unwrap();
                    g.set_reconcile_blocking(false);
                    assert!(!g.on_live_fill(&cache, &f));
                    assert_valuation(&g, start, loss, -loss, loss >= 10, loss >= 10);
                }
            }
        }
    }
}

#[test]
fn a_matching_net_reversal_needs_the_same_parent_event_and_fee() {
    use nautilus_model::types::Currency;
    for linked in [false, true] {
        let g = rollover_guard(Some(Decimal::TEN));
        g.on_equity_at(1000.into(), 500);
        let mut cache = Cache::default();
        let first = open_long(&g, &mut cache, ETH);
        let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
        let order = prop(
            "FLIP",
            ETH,
            Some(SID),
            OrderSide::Sell,
            "100.00",
            "2.0000",
            false,
        );
        g.admit(std::slice::from_ref(&order)).unwrap();
        let mut f = netting_flip(&mut cache, &inst, &first, &order, 1, linked);
        if linked {
            f.commission = None;
        }
        assert!(g.on_live_fill(&cache, &f));
        assert!(g.reconcile_blocking());
        assert!(g.status().per_strategy[SID].paused);
        assert_eq!(g.status().current_equity, Some(1000.into()));
        assert!(opening_result(&g).is_some());
    }
}

#[test]
fn two_cached_executions_keep_the_peak_and_charge_a_partial_exit_to_its_day() {
    use nautilus_model::types::{Currency, Money};
    for next_day in [false, true] {
        let g = rollover_guard(Some(Decimal::TEN));
        let mut cache = Cache::default();
        g.on_equity_at(1000.into(), 500);
        let entry = open_long(&g, &mut cache, ETH);
        let pos = entry.position_id.unwrap();
        let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
        let id = inst.id();
        g.on_mark(id, 110.into(), DAY_NS - 4_000_000);
        let add = prop(
            "ADD",
            ETH,
            Some(SID),
            OrderSide::Buy,
            "105.00",
            "1.0000",
            false,
        );
        let trim = prop(
            "TRIM",
            ETH,
            Some(SID),
            OrderSide::Sell,
            "108.00",
            "0.5000",
            true,
        );
        g.admit(std::slice::from_ref(&add)).unwrap();
        g.admit(std::slice::from_ref(&trim)).unwrap();
        g.set_reconcile_blocking(true);
        let exit = if next_day {
            DAY_NS + 1_000_000
        } else {
            DAY_NS - 1_000_000
        };
        for (order, time) in [(&add, DAY_NS - 2_000_000), (&trim, exit)] {
            let f = cache_trade(
                &mut cache,
                &inst,
                entry.account_id,
                order,
                (
                    Quantity::from_decimal(order.quantity).unwrap(),
                    Some(Money::new(1.0, Currency::USDC())),
                ),
                UnixNanos::from(time),
                pos,
            );
            assert_eq!(
                cache.order(&f.client_order_id).unwrap().is_reduce_only(),
                order.reduce_only
            );
            cache.update_position_from_fill(pos, &f).unwrap();
            g.on_cached_fill(&cache, &f);
            g.on_cached_fill(&cache, &f);
            assert_eq!(g.status().current_equity, Some(1010.into()));
            assert!(opening_result(&g).is_some());
        }
        let t = UnixNanos::from(DAY_NS + 2_000_000);
        let mark = MarkPriceUpdate::new(id, Price::from("104.00"), t, t);
        g.sync_verified_account(
            &cache,
            &id.venue,
            &entry.account_id,
            t.as_millis(),
            1003.into(),
            &[mark],
        )
        .unwrap();
        g.set_reconcile_blocking(false);
        // At mark 110 the add makes 4 net, the trim costs 2. The remaining
        // 1.5 contracts then lose 9 on the first complete valuation.
        let loss = if next_day { 11 } else { 9 };
        assert_valuation(&g, 1003 + loss, loss, -loss, next_day, next_day);
        assert_eq!(g.status().peak_equity, Some(1014.into()));
    }
}

#[test]
fn a_duplicate_cannot_settle_another_positions_trade_or_its_strategy() {
    use nautilus_model::types::Currency;
    for (owner, previous_day, cached, same_position) in [
        ("EXTERNAL", true, false, false),
        ("OTHER-1", true, false, false),
        (SID, false, true, true),
        (SID, false, false, true),
        (SID, false, false, false),
    ] {
        for replay in [false, true] {
            let gate = rollover_guard(None);
            gate.on_equity_at(1_000.into(), 500);
            let mut cache = Cache::default();
            let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
            cache.add_instrument(inst.clone()).unwrap();
            let id = inst.id();
            let first = prop(
                "OLD",
                ETH,
                Some(owner),
                OrderSide::Buy,
                "100.00",
                "1.0000",
                false,
            );
            let price = if previous_day { "100.00" } else { "112.00" };
            let next = prop(
                "REAL",
                ETH,
                Some(SID),
                OrderSide::Buy,
                price,
                "1.0000",
                false,
            );
            gate.admit(std::slice::from_ref(&next)).unwrap();
            let ts = if previous_day || cached {
                DAY_NS - 2_000_000
            } else {
                DAY_NS
            };
            let old = add_execution(&mut cache, &inst, &first, None, ts);
            assert!(!gate.on_live_fill(&cache, &old));
            let (mark, at, end, pnl) = if previous_day {
                (89, DAY_NS - 1_000_000, 978, -11)
            } else {
                (100, DAY_NS + 1_000_000, 988, -12)
            };
            gate.on_mark(id, mark.into(), DAY_NS);
            let actual = add_execution(&mut cache, &inst, &next, same_position.then_some(&old), at);
            if cached {
                gate.set_reconcile_blocking(true);
            }
            if replay {
                if cached {
                    gate.on_cached_fill(&cache, &old);
                } else {
                    assert!(gate.on_live_fill(&cache, &old));
                }
                assert_eq!(
                    opening_result(&gate).as_deref(),
                    Some("recovery_in_progress")
                );
                assert!(gate.status().per_strategy[SID].paused);
            }
            for _ in 0..2 {
                if gate.reconcile_blocking() {
                    gate.on_cached_fill(&cache, &actual);
                } else {
                    gate.on_live_fill(&cache, &actual);
                }
            }
            assert_eq!(gate.status().per_strategy[SID].daily_pnl, pnl.into());
            let t = UnixNanos::from(DAY_NS + 4_000_000);
            let m = MarkPriceUpdate::new(id, Price::new(f64::from(mark), 2), t, t);
            gate.sync_verified_account(
                &cache,
                &id.venue,
                &actual.account_id,
                t.as_millis(),
                end.into(),
                &[m],
            )
            .unwrap();
            gate.set_reconcile_blocking(false);
            assert!(!gate.on_live_fill(&cache, &actual));
            assert_valuation(&gate, 1_000, 1_000 - end, pnl, false, true);
            assert!(opening_for(&gate, BTC, "OTHER-2").is_none());
        }
    }
}

#[test]
fn a_real_fill_extending_an_unattributed_position_releases_its_own_reservation() {
    use nautilus_model::{enums::OmsType, types::Currency};
    for tracked in [false, true] {
        let gate = if tracked {
            rollover_guard(None)
        } else {
            VeloRiskGuard::in_memory()
        };
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let inst = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
        let id = inst.id();
        cache.add_instrument(inst.clone()).unwrap();
        let order = prop(
            "LIMIT",
            BTC,
            Some(SID),
            OrderSide::Buy,
            "100.00",
            "1.0000",
            false,
        );
        gate.admit(std::slice::from_ref(&order)).unwrap();
        let mut source = Cache::default();
        source.add_instrument(inst.clone()).unwrap();
        let prior = prop(
            "OLD",
            BTC,
            Some(SID),
            OrderSide::Buy,
            "100.00",
            "1.0000",
            false,
        );
        let mut old = add_execution(&mut source, &inst, &prior, None, 1_000_000_000);
        old.reconciliation = true;
        cache
            .add_position_without_order(&Position::new(&inst, old.clone()), OmsType::Netting)
            .unwrap();
        gate.sync_account_from_cache(&cache, &id.venue, &old.account_id)
            .unwrap();
        assert_eq!(gate.status().total_open_notional, 100.into());
        let add = add_execution(&mut cache, &inst, &order, Some(&old), 2_000_000_000);
        for _ in 0..2 {
            assert!(!gate.on_live_fill(&cache, &add));
            assert!(!gate.reconcile_blocking());
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            assert_eq!(opening_for(&gate, ETH, SID).is_some(), tracked);
            let inner = gate.inner.lock().unwrap();
            assert!(inner.ledger.unattributed.contains(&id));
            assert_eq!(inner.ledger.net_position_qty[&id], 2.into());
        }
    }
}

#[test]
fn an_unrelated_rollover_never_charges_yesterdays_fee_to_today() {
    use nautilus_model::types::{Currency, Money};
    for early in [false, true] {
        let gate = rollover_guard(Some(Decimal::TEN));
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let btc = open_long(&gate, &mut cache, BTC).instrument_id;
        gate.on_mark(btc, 110.into(), DAY_NS - 2_000_000);
        let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
        cache.add_instrument(inst.clone()).unwrap();
        let entry = prop(
            "ADD",
            ETH,
            Some(SID),
            OrderSide::Buy,
            "100.00",
            "1.0000",
            false,
        );
        gate.admit(std::slice::from_ref(&entry)).unwrap();
        if early {
            gate.on_mark(btc, 110.into(), DAY_NS);
        }
        let mut fill = add_execution(&mut cache, &inst, &entry, None, DAY_NS - 1_000_000);
        fill.commission = Some(Money::new(1.0, Currency::USDC()));
        let mut quote = test_book(inst.id(), "90.00", "92.00").quote.unwrap();
        quote.ts_event = UnixNanos::from(DAY_NS + 1_000_000);
        quote.ts_init = quote.ts_event;
        gate.on_quote(&quote);
        assert!(!gate.on_live_fill_with_quote(&cache, &fill, Some(&quote)));
        assert_valuation(&gate, 1_009, 9, -9, false, false);
        let marks = HashMap::from([(btc, 110.into()), (inst.id(), 91.into())]);
        assert!(gate.on_account_valuation(1_000.into(), DAY_NS + 2_000_000, &marks));
        assert!(!gate.on_live_fill(&cache, &fill));
        assert_valuation(&gate, 1_009, 9, -9, false, false);
    }
}

#[test]
fn unpriced_offsetting_holders_use_their_own_execution_clock() {
    for own_fill in [false, true] {
        let fill_at = DAY_NS + 2_000_000;
        let (gate, mut cache, short) =
            offsetting_btc_at(if own_fill { fill_at } else { 1_000_000_000 });
        let btc = short.instrument_id;
        let mut marks = HashMap::from([(btc, Decimal::ZERO)]);
        if !own_fill {
            let inst = crate::test_support::test_perp_instrument(
                ETH,
                nautilus_model::types::Currency::USDC(),
            );
            cache.add_instrument(inst.clone()).unwrap();
            let entry = prop(
                "ETH-ADD",
                ETH,
                Some(SID),
                OrderSide::Buy,
                "100.00",
                "1.0000",
                false,
            );
            gate.admit(std::slice::from_ref(&entry)).unwrap();
            let fill = add_execution(&mut cache, &inst, &entry, None, fill_at);
            assert!(!gate.on_live_fill(&cache, &fill));
            marks.insert(inst.id(), 100.into());
        }
        assert!(!gate.on_account_valuation(990.into(), fill_at - 1_000_000, &marks));
        assert!(gate.on_account_valuation(1_000.into(), fill_at + 1_000_000, &marks));
        gate.on_mark(btc, 50.into(), DAY_NS - 1);
        gate.on_mark(btc, 111.into(), fill_at - 1_000_000);
        let expected = if own_fill { 0 } else { 11 };
        assert_valuation(&gate, 1_000, 0, expected, false, false);
        assert_eq!(
            gate.status().per_strategy["SHORT-2"].daily_pnl,
            (-expected).into()
        );
        assert_eq!(
            opening_for(&gate, BTC, "SHORT-2").as_deref(),
            (!own_fill).then_some("strategy_halted")
        );
        gate.on_mark(btc, 111.into(), fill_at);
        gate.on_mark(btc, 80.into(), fill_at - 1);
        assert_valuation(&gate, 1_000, 0, 11, false, false);
        assert_eq!(
            opening_for(&gate, BTC, "SHORT-2").as_deref(),
            Some("strategy_halted")
        );
    }
}

#[test]
fn late_increases_require_matching_quantities_and_preserve_strategy_evidence() {
    use nautilus_model::types::{Currency, Money};
    for (price, fee, overnight) in [
        ("100.00", 1, false),
        ("101.00", 0, false),
        ("100.00", 1, true),
    ] {
        for lag in [0, 1_000_000] {
            let gate = rollover_guard((!overnight).then_some(9.into()));
            gate.on_equity_at(1_000.into(), 500);
            let mut cache = Cache::default();
            let entry = open_long(&gate, &mut cache, BTC);
            let id = entry.instrument_id;
            let inst = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
            let add = prop(
                "ADD",
                BTC,
                Some(SID),
                OrderSide::Buy,
                price,
                "1.0000",
                false,
            );
            gate.admit(std::slice::from_ref(&add)).unwrap();
            let (base, mark) = if overnight { (994, 94) } else { (1_000, 100) };
            assert!(gate.on_account_valuation(
                base.into(),
                DAY_NS + lag,
                &HashMap::from([(id, mark.into())])
            ));
            let fill_time = if overnight {
                DAY_NS - 1_000_000
            } else {
                DAY_NS
            };
            let mut fill = add_execution(&mut cache, &inst, &add, Some(&entry), fill_time);
            fill.commission = Some(Money::new(fee as f64, Currency::USDC()));
            let blocked = overnight || lag != 0;
            assert_eq!(gate.on_live_fill(&cache, &fill), blocked);
            assert!(!gate.on_live_fill(&cache, &fill));
            let (equity, px) = if overnight { (987, 94) } else { (991, 96) };
            let t = UnixNanos::from(DAY_NS + 3_000_000);
            gate.on_mark(id, px.into(), t.as_u64() - 1_000_000);
            if blocked {
                assert_eq!(
                    opening_for(&gate, ETH, SID).as_deref(),
                    Some("recovery_in_progress")
                );
                assert_eq!(gate.status().current_equity, Some(base.into()));
                assert_eq!(
                    gate.status().per_strategy[SID].daily_pnl,
                    if overnight { -12 } else { -1 }.into()
                );
                assert!(!gate.on_account_valuation(
                    equity.into(),
                    t.as_u64(),
                    &HashMap::from([(id, px.into())])
                ));
                assert!(gate.reconcile_blocking());
                let mark = MarkPriceUpdate::new(id, Price::new(f64::from(px), 2), t, t);
                for _ in 0..2 {
                    gate.sync_verified_account(
                        &cache,
                        &id.venue,
                        &fill.account_id,
                        t.as_millis(),
                        equity.into(),
                        &[mark],
                    )
                    .unwrap();
                }
                gate.set_reconcile_blocking(false);
            }
            assert!(!gate.on_live_fill(&cache, &fill));
            assert!(!gate.reconcile_blocking());
            if overnight {
                // A private sample already covered the first lot. A later
                // contradictory change must not rewrite the verified basis.
                assert_valuation(&gate, 1_000, 13, -12, false, true);
                assert_eq!(
                    opening_for(&gate, ETH, SID).as_deref(),
                    Some("strategy_halted")
                );
            } else {
                assert_valuation(&gate, 1_000, 9, -9, true, false);
            }
        }
    }
}

#[test]
fn a_late_overnight_reduction_uses_the_close_and_only_reprices_the_remainder() {
    use nautilus_model::types::{Currency, Money};
    for quoted in [false, true] {
        let gate = rollover_guard(Some(Decimal::TEN));
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let entry = open_long(&gate, &mut cache, BTC);
        let inst = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
        let id = inst.id();
        gate.on_mark(id, 102.into(), DAY_NS - 2_000_000);
        let mut q = test_book(id, "97.00", "99.00").quote.unwrap();
        q.ts_event = UnixNanos::from(DAY_NS + 1_000_000);
        q.ts_init = q.ts_event;
        if quoted {
            gate.on_quote(&q);
        }
        let order = prop(
            "TRIM",
            BTC,
            Some(SID),
            OrderSide::Sell,
            "100.00",
            "0.5000",
            true,
        );
        let pos = entry.position_id.unwrap();
        let mut fill = cache_order_fill(
            &mut cache,
            &inst,
            entry.account_id,
            &order,
            Quantity::from("0.5000"),
            UnixNanos::from(DAY_NS - 1_000_000),
            pos,
        );
        fill.commission = Some(Money::new(1.0, Currency::USDC()));
        cache.update_position_from_fill(pos, &fill).unwrap();
        for _ in 0..2 {
            assert!(!gate.on_live_fill_with_quote(&cache, &fill, Some(&q)));
            assert!(!gate.reconcile_blocking());
            // Yesterday sold half two below the mark and paid 1.
            // Today the remaining half moved 102 -> 98.
            assert_valuation(&gate, 1_000, 2, -2, false, false);
            assert_eq!(gate.status().peak_equity, Some(1_002.into()));
        }
    }
}

#[test]
fn a_late_execution_and_rebound_do_not_erase_a_real_intermediate_breach() {
    let gate = rollover_guard(Some(Decimal::TEN));
    gate.on_equity_at(1_000.into(), 500);
    let mut cache = Cache::default();
    let entry = open_long(&gate, &mut cache, BTC);
    let inst =
        crate::test_support::test_perp_instrument(BTC, nautilus_model::types::Currency::USDC());
    let add = prop(
        "MORE",
        BTC,
        Some(SID),
        OrderSide::Buy,
        "100.00",
        "1.0000",
        false,
    );
    gate.admit(std::slice::from_ref(&add)).unwrap();
    assert!(gate.on_mark(inst.id(), 89.into(), DAY_NS));
    assert_valuation(&gate, 1_000, 11, -11, true, true);
    let fill = add_execution(&mut cache, &inst, &add, Some(&entry), DAY_NS - 1_000_000);
    assert!(!gate.on_live_fill(&cache, &fill));
    assert_valuation(&gate, 1_000, 22, -22, true, true);
    gate.on_mark(inst.id(), 99.into(), DAY_NS + 1_000_000);
    assert!(!gate.on_live_fill(&cache, &fill));
    assert_valuation(&gate, 1_000, 2, -2, true, true);
}

#[test]
fn newer_account_before_overnight_projection_is_never_debited_twice() {
    use nautilus_model::types::{Currency, Money};
    for fee in [0, 1] {
        let gate = rollover_guard(Some(Decimal::TEN));
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
        cache.add_instrument(inst.clone()).unwrap();
        let id = inst.id();
        let order = prop(
            "LATE",
            ETH,
            Some(SID),
            OrderSide::Buy,
            "100.00",
            "1.0000",
            false,
        );
        gate.admit(std::slice::from_ref(&order)).unwrap();
        let mut fill = add_execution(&mut cache, &inst, &order, None, DAY_NS - 1_000_000);
        fill.commission = Some(Money::new(fee as f64, Currency::USDC()));
        let equity = (994 - fee).into();
        // Cache includes the trade but the gate has yet to see the callback.
        assert!(gate.on_account_valuation(equity, DAY_NS, &HashMap::from([(id, 94.into())])));
        let mut quote = test_book(id, "93.00", "95.00").quote.unwrap();
        quote.ts_event = UnixNanos::from(DAY_NS + 1_000_000);
        quote.ts_init = quote.ts_event;
        assert!(gate.on_live_fill_with_quote(&cache, &fill, Some(&quote)));
        assert_eq!(
            opening_result(&gate).as_deref(),
            Some("recovery_in_progress")
        );
        assert_eq!(gate.status().current_equity, Some(equity));
        let t = UnixNanos::from(DAY_NS + 2_000_000);
        let mark = MarkPriceUpdate::new(id, Price::from("94.00"), t, t);
        gate.sync_verified_account(
            &cache,
            &id.venue,
            &fill.account_id,
            t.as_millis(),
            equity,
            &[mark],
        )
        .unwrap();
        gate.set_reconcile_blocking(false);
        assert!(!gate.on_live_fill_with_quote(&cache, &fill, Some(&quote)));
        assert_valuation(&gate, 1_000, 6 + fee, -6, false, false);
    }
}

#[test]
fn a_replayed_trade_cannot_claim_another_overnight_lot_of_the_same_size() {
    let gate = rollover_guard(None);
    gate.on_equity_at(1_000.into(), 500);
    let mut cache = Cache::default();
    let inst =
        crate::test_support::test_perp_instrument(ETH, nautilus_model::types::Currency::USDC());
    cache.add_instrument(inst.clone()).unwrap();
    let id = inst.id();
    let order = prop(
        "PARTS",
        ETH,
        Some(SID),
        OrderSide::Buy,
        "100.00",
        "2.0000",
        false,
    );
    gate.admit(std::slice::from_ref(&order)).unwrap();
    let first = add_execution(&mut cache, &inst, &order, None, DAY_NS - 2_000_000);
    assert!(!gate.on_live_fill(&cache, &first));
    gate.on_mark(id, 94.into(), DAY_NS);
    let second = add_execution(&mut cache, &inst, &order, Some(&first), DAY_NS - 1_000_000);
    assert_ne!(first.trade_id, second.trade_id);
    // A positive delta is visible but belongs to the second trade.
    assert!(gate.on_live_fill(&cache, &first));
    assert!(gate.reconcile_blocking());
    assert_eq!(
        opening_result(&gate).as_deref(),
        Some("recovery_in_progress")
    );
    assert!(!gate.on_live_fill(&cache, &second));
    let t = UnixNanos::from(DAY_NS + 2_000_000);
    let mark = MarkPriceUpdate::new(id, Price::from("94.00"), t, t);
    gate.sync_verified_account(
        &cache,
        &id.venue,
        &first.account_id,
        t.as_millis(),
        988.into(),
        &[mark],
    )
    .unwrap();
    gate.set_reconcile_blocking(false);
    assert_eq!(gate.status().current_equity, Some(988.into()));
    assert!(gate.status().per_strategy[SID].paused);
    assert_eq!(opening_result(&gate).as_deref(), Some("strategy_halted"));
}

#[test]
fn a_new_fill_behind_a_matched_account_requires_verification_without_a_second_fee() {
    use nautilus_model::types::{Currency, Money};
    for lag in [0, 1_000_000, DAY_NS] {
        let gate = rollover_guard(Some(9.into()));
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let inst = crate::test_support::test_perp_instrument(ETH, Currency::USDC());
        cache.add_instrument(inst.clone()).unwrap();
        let entry = prop(
            "FEE",
            ETH,
            Some(SID),
            OrderSide::Buy,
            "100.00",
            "1.0000",
            false,
        );
        gate.admit(std::slice::from_ref(&entry)).unwrap();
        assert!(gate.on_account_valuation(1_000.into(), DAY_NS + lag, &HashMap::new()));
        let mut fill = cache_opening_fill_at(
            &mut cache,
            &inst,
            AccountId::from("HYPERLIQUID-001"),
            &entry,
            Quantity::from("1.0000"),
            UnixNanos::from(DAY_NS),
        );
        fill.commission = Some(Money::new(1.0, Currency::USDC()));
        assert_eq!(gate.on_live_fill(&cache, &fill), lag == 1_000_000);
        assert!(!gate.on_live_fill(&cache, &fill));
        if lag == DAY_NS {
            // The newer account has already established a later UTC day.
            // Do not reopen a closed day or debit its fee to today's P&L.
            assert!(!gate.reconcile_blocking());
            assert_valuation(&gate, 1_000, 0, 0, false, false);
            gate.on_mark(inst.id(), 98.into(), 2 * DAY_NS + 1);
            assert_valuation(&gate, 1_000, 2, -2, false, false);
            continue;
        }
        let ts = UnixNanos::from(DAY_NS + 2_000_000);
        if lag == 0 {
            assert!(!gate.reconcile_blocking());
            assert!(gate.on_mark(inst.id(), 92.into(), ts.as_u64()));
        } else {
            assert_eq!(
                opening_result(&gate).as_deref(),
                Some("recovery_in_progress")
            );
            assert_eq!(gate.status().current_equity, Some(1_000.into()));
            let mark = MarkPriceUpdate::new(inst.id(), Price::from("92.00"), ts, ts);
            gate.sync_verified_account(
                &cache,
                &inst.id().venue,
                &fill.account_id,
                ts.as_millis(),
                991.into(),
                &[mark],
            )
            .unwrap();
            gate.set_reconcile_blocking(false);
        }
        assert!(!gate.on_live_fill(&cache, &fill));
        assert!(!gate.reconcile_blocking());
        assert_valuation(&gate, 1_000, 9, -9, true, false);
    }
}

#[test]
fn a_late_partial_reduction_keeps_the_confirmed_account_and_exit_path() {
    let gate = rollover_guard(Some(Decimal::TEN));
    gate.on_equity_at(1_000.into(), 500);
    let mut cache = Cache::default();
    let entry = open_long(&gate, &mut cache, BTC);
    let position = entry.position_id.unwrap();
    let inst =
        crate::test_support::test_perp_instrument(BTC, nautilus_model::types::Currency::USDC());
    let marks = HashMap::from([(inst.id(), 100.into())]);
    assert!(gate.on_account_valuation(1_000.into(), DAY_NS + 1_000_000, &marks));
    let exit = prop(
        "EXIT",
        BTC,
        Some(SID),
        OrderSide::Sell,
        "98.00",
        "0.5000",
        true,
    );
    let fill = cache_order_fill(
        &mut cache,
        &inst,
        entry.account_id,
        &exit,
        Quantity::from("0.5000"),
        UnixNanos::from(DAY_NS),
        position,
    );
    cache.update_position_from_fill(position, &fill).unwrap();
    for _ in 0..2 {
        assert!(!gate.on_live_fill(&cache, &fill));
        assert!(!gate.reconcile_blocking());
    }
    assert!(gate.on_account_valuation(999.into(), DAY_NS + 2_000_000, &marks));
    assert_valuation(&gate, 1_000, 1, -1, false, false);
}

#[test]
fn rollover_checkpoint_restores_watermarks_but_cannot_infer_offline_pnl() {
    for same_day in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RiskConfigStore::new(dir.path().join("risk.json")));
        store.save(&rollover_config(Some(Decimal::TEN))).unwrap();
        let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
        gate.on_equity_at(1_000.into(), 500);
        let mut cache = Cache::default();
        let fill = open_long(&gate, &mut cache, BTC);
        let id = fill.instrument_id;
        gate.on_mark(id, 105.into(), 2_000_000_000);
        gate.on_mark(id, 99.into(), DAY_NS);
        assert_valuation(&gate, 1_005, 6, -6, false, false);
        gate.flush_risk_state().unwrap();
        drop(gate);

        let gate = VeloRiskGuard::with_store(store, None).unwrap();
        assert_eq!(gate.status().current_equity, None);
        assert_eq!(gate.status().day_start_equity, Some(1_005.into()));
        assert_eq!(gate.status().per_strategy[SID].daily_pnl, Decimal::from(-6));
        assert_eq!(
            opening_result(&gate).as_deref(),
            Some("recovery_in_progress")
        );
        gate.set_reconcile_blocking(true);
        let ts = UnixNanos::from(if same_day {
            DAY_NS + 1_000_000
        } else {
            DAY_NS * 2
        });
        let mark = MarkPriceUpdate::new(id, Price::from("89.00"), ts, ts);
        gate.sync_verified_account(
            &cache,
            &id.venue,
            &fill.account_id,
            ts.as_millis(),
            989.into(),
            &[mark],
        )
        .unwrap();
        gate.set_reconcile_blocking(false);
        assert_eq!(gate.status().peak_equity, Some(1_005.into()));
        if same_day {
            assert_valuation(&gate, 1_005, 16, -6, true, false);
        } else {
            assert_valuation(&gate, 989, 0, 0, false, false);
            gate.on_mark(id, 88.into(), ts.as_u64() + 1);
            assert_valuation(&gate, 989, 1, -1, false, false);
        }
        gate.flush_risk_state().unwrap();
    }
}

#[test]
fn cache_projection_matches_fill_deltas_and_ignores_duplicate_callbacks() {
    use nautilus_model::{
        enums::{LiquiditySide, OmsType, OrderType},
        identifiers::{TraderId, VenueOrderId},
        types::Currency,
    };
    let market = "BTC-USD-PERP.HYPERLIQUID";
    let inst = crate::test_support::test_perp_instrument(market, Currency::USDC());
    let account = AccountId::from("HYPERLIQUID-001");
    let mut cache = Cache::default();
    cache.add_instrument(inst.clone()).unwrap();
    let current = VeloRiskGuard::in_memory();
    let reference = VeloRiskGuard::in_memory();
    let live = VeloRiskGuard::in_memory();
    // A matched flat image was published in the same millisecond as the
    // following fills. Each new trade must be accounted for exactly once.
    assert!(live.on_account_valuation(100.into(), 2_000_000, &HashMap::new()));
    let mut expected_equity = Decimal::from(100);
    for (key, side, qty) in [
        ("1", OrderSide::Buy, 3),
        ("2", OrderSide::Sell, 2),
        ("3", OrderSide::Sell, 1),
        ("4", OrderSide::Sell, 2),
    ] {
        let ts = UnixNanos::from(2_000_000u64);
        let mut fill = OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("EXTERNAL"),
            inst.id(),
            ClientOrderId::from(key),
            VenueOrderId::from(key),
            account,
            TradeId::from(key),
            side,
            OrderType::Limit,
            Quantity::new(f64::from(qty), 4),
            Price::from("10.00"),
            Currency::USDC(),
            LiquiditySide::Maker,
            UUID4::new(),
            ts,
            ts,
            false,
            Some(PositionId::from(key)),
            None,
            None,
        );
        cache
            .add_position_without_order(&Position::new(&inst, fill.clone()), OmsType::Hedging)
            .unwrap();
        reference.on_order_filled(
            &fill.client_order_id,
            inst.id(),
            side,
            Decimal::from(qty),
            Decimal::TEN,
            true,
        );
        fill.commission = Some(nautilus_model::types::Money::new(0.25, Currency::USDC()));
        expected_equity -= Decimal::new(25, 2);
        for _ in 0..2 {
            assert!(!live.on_live_fill(&cache, &fill));
            assert!(!live.reconcile_blocking());
            assert_eq!(live.status().current_equity, Some(expected_equity));
            current.on_cached_fill(&cache, &fill);
            let a = reference.inner.lock().unwrap();
            let b = current.inner.lock().unwrap();
            assert_eq!(a.ledger.account_exposure(), b.ledger.account_exposure());
            assert_eq!(a.ledger.unattributed, b.ledger.unattributed);
            assert!(b.ledger.holders.is_empty());
        }
        current
            .sync_account_from_cache(&cache, &inst.id().venue, &account)
            .unwrap();
        assert_eq!(
            current.inner.lock().unwrap().ledger.account_exposure(),
            reference.inner.lock().unwrap().ledger.account_exposure()
        );
        if key == "4" {
            // A distinct execution without a corresponding cache movement
            // must not be mistaken for the duplicate above.
            fill.trade_id = TradeId::from("MISSING");
            assert!(live.on_live_fill(&cache, &fill));
            assert!(live.reconcile_blocking());
            let next = prop("NEXT", market, None, OrderSide::Buy, "10", "1", false);
            assert_eq!(
                live.admit(&[next]).unwrap_err().code,
                "recovery_in_progress"
            );
        }
    }
}

#[test]
fn cache_rebuild_preserves_pre_dispatch_reservations() {
    let gate = VeloRiskGuard::in_memory();
    let order = prop(
        "O1",
        "BTC-USD-PERP.HYPERLIQUID",
        Some("STRAT-1"),
        OrderSide::Buy,
        "10",
        "2",
        false,
    );
    gate.admit(std::slice::from_ref(&order)).unwrap();
    let cid = order.client_order_id;
    let cache = Cache::default();
    for _ in 0..2 {
        gate.sync_from_cache(&cache);
        assert_eq!(gate.status().open_orders_count, 1);
        assert_eq!(gate.status().total_open_notional, Decimal::from(20));
    }
    gate.release(&cid);
    gate.sync_from_cache(&cache);
    assert_eq!(gate.status().open_orders_count, 0);
}

#[test]
fn account_equity_and_marks_rebase_as_one_sample_in_both_arrival_orders() {
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    for quote_first in [false, true] {
        for (initial, next, halt) in [(94, 94, false), (106, 89, true)] {
            let g = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
                max_daily_loss: Some(10.into()),
                ..Default::default()
            })
            .unwrap();
            g.sync_from_snapshot(&[(btc, 1.into(), 100.into())], &[]);
            g.on_equity_at(100.into(), 1);
            if quote_first {
                g.on_mark(btc, initial.into(), 2_000_000);
            }
            let marks = HashMap::from([(btc, initial.into())]);
            assert!(g.on_account_valuation(initial.into(), 3_000_000, &marks));
            g.on_mark(btc, next.into(), 4_000_000);
            assert_eq!(g.status().current_equity, Some(next.into()));
            assert_eq!(g.status().peak_equity, Some(initial.max(100).into()));
            assert_eq!(g.is_paused(), halt);
            assert!(!g.on_account_valuation(120.into(), 3_999_999, &marks));
            assert_eq!(g.status().current_equity, Some(next.into()));
        }
    }
}

#[test]
fn delayed_account_debit_preserves_newer_marks_for_each_side_and_strategy() {
    let gate = VeloRiskGuard::in_memory();
    let sid = "STRAT-1";
    gate.configure(
        RiskLimitUpdate {
            strategy: Some(sid.into()),
            max_daily_loss: Some(10.into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let btc = "BTC-USD-PERP.HYPERLIQUID";
    let eth = "ETH-USD-PERP.HYPERLIQUID";
    gate.on_equity_at(1000.into(), 1);
    for (market, side) in [(btc, OrderSide::Buy), (eth, OrderSide::Sell)] {
        let entry = prop(market, market, Some(sid), side, "100", "1", false);
        gate.admit(std::slice::from_ref(&entry)).unwrap();
        gate.on_order_filled(
            &entry.client_order_id,
            entry.instrument_id,
            side,
            1.into(),
            100.into(),
            true,
        );
    }
    let btc = InstrumentId::from(btc);
    let eth = InstrumentId::from(eth);
    gate.on_mark(btc, 96.into(), 4_000_000);
    gate.on_mark(eth, 98.into(), 3_000_000);
    // -5 funding, +10 BTC and +5 ETH at the earlier account marks. The
    // +15 is already in the report and must not create an artificial peak.
    let marks = HashMap::from([(btc, 110.into()), (eth, 95.into())]);
    assert!(gate.on_account_valuation(1010.into(), 2_000_000, &marks));
    let status = gate.status();
    assert_eq!(status.current_equity, Some(993.into()));
    assert_eq!(status.peak_equity, Some(1000.into()));
    assert_eq!(status.per_strategy[sid].daily_pnl, Decimal::from(-2));
    assert!(!status.per_strategy[sid].paused);
    assert!(!gate.on_account_valuation(1200.into(), 1_000_000, &marks));
    gate.on_mark(btc, 150.into(), 3_500_000);
    gate.on_mark(eth, 99.into(), 5_000_000);
    assert_eq!(gate.status().current_equity, Some(992.into()));
    assert_eq!(gate.status().per_strategy[sid].daily_pnl, Decimal::from(-3));
    // A second debit can use the same cached position image. Replaying the
    // previous balance at that timestamp must not refund the debit.
    assert!(gate.on_account_valuation(1009.into(), 2_000_000, &marks));
    assert!(!gate.on_account_valuation(1010.into(), 2_000_000, &marks));
    assert_eq!(gate.status().current_equity, Some(991.into()));
}

#[test]
fn complete_account_image_values_offsetting_strategy_positions_together() {
    let gate = VeloRiskGuard::in_memory();
    gate.configure(
        RiskLimitUpdate {
            strategy: Some("STRAT-1".into()),
            max_daily_loss: Some(10.into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    gate.on_equity_at(1_000.into(), 1);
    let btc = "BTC-USD-PERP.HYPERLIQUID";
    let eth = "ETH-USD-PERP.HYPERLIQUID";
    for (market, side) in [(btc, OrderSide::Buy), (eth, OrderSide::Sell)] {
        let entry = prop(market, market, Some("STRAT-1"), side, "100", "1", false);
        gate.admit(std::slice::from_ref(&entry)).unwrap();
        gate.on_order_filled(
            &entry.client_order_id,
            entry.instrument_id,
            side,
            1.into(),
            100.into(),
            true,
        );
    }
    let mut marks = HashMap::from([(InstrumentId::from(btc), 80.into())]);
    assert!(!gate.on_account_valuation(980.into(), 2_000_000, &marks));
    assert_eq!(gate.status().current_equity, Some(1_000.into()));
    marks.insert(InstrumentId::from(eth), 81.into());
    assert!(gate.on_account_valuation(999.into(), 2_000_000, &marks));
    gate.on_mark(InstrumentId::from(btc), 80.into(), 3_000_000);
    gate.on_mark(InstrumentId::from(eth), 81.into(), 3_000_000);
    let status = gate.status();
    assert_eq!(status.current_equity, Some(999.into()));
    assert_eq!(status.per_strategy["STRAT-1"].daily_pnl, -Decimal::ONE);
    assert!(!status.per_strategy["STRAT-1"].paused);
}

fn cache_opening_fill(
    cache: &mut Cache,
    inst: &InstrumentAny,
    account: AccountId,
    entry: &ProposedRiskOrder,
    fill_qty: Quantity,
) -> OrderFilled {
    cache_opening_fill_at(
        cache,
        inst,
        account,
        entry,
        fill_qty,
        UnixNanos::from(1_000_000_000u64),
    )
}

fn cache_opening_fill_at(
    cache: &mut Cache,
    inst: &InstrumentAny,
    account: AccountId,
    entry: &ProposedRiskOrder,
    fill_qty: Quantity,
    ts: UnixNanos,
) -> OrderFilled {
    let fill = cache_order_fill(
        cache,
        inst,
        account,
        entry,
        fill_qty,
        ts,
        PositionId::from(entry.client_order_id.as_str()),
    );
    cache
        .add_position(
            &Position::new(inst, fill.clone()),
            nautilus_model::enums::OmsType::Netting,
        )
        .unwrap();
    fill
}

fn cache_order_fill(
    cache: &mut Cache,
    inst: &InstrumentAny,
    account: AccountId,
    entry: &ProposedRiskOrder,
    fill_qty: Quantity,
    ts: UnixNanos,
    position_id: PositionId,
) -> OrderFilled {
    cache_trade(
        cache,
        inst,
        account,
        entry,
        (fill_qty, None),
        ts,
        position_id,
    )
}

fn cache_trade(
    cache: &mut Cache,
    inst: &InstrumentAny,
    account: AccountId,
    entry: &ProposedRiskOrder,
    (fill_qty, commission): (Quantity, Option<nautilus_model::types::Money>),
    ts: UnixNanos,
    position_id: PositionId,
) -> OrderFilled {
    cache_execution(
        cache,
        inst,
        account,
        entry,
        (fill_qty, commission, false),
        ts,
        position_id,
    )
}

fn cache_execution(
    cache: &mut Cache,
    inst: &InstrumentAny,
    account: AccountId,
    entry: &ProposedRiskOrder,
    (fill_qty, commission, reported): (Quantity, Option<nautilus_model::types::Money>, bool),
    ts: UnixNanos,
    position_id: PositionId,
) -> OrderFilled {
    use nautilus_model::{
        enums::{LiquiditySide, OrderType},
        events::{OrderEventAny, OrderSubmitted},
        identifiers::{TraderId, VenueOrderId},
        orders::limit::LimitOrder,
        types::Currency,
    };
    let trader = TraderId::from("TRADER-001");
    let sid = entry.strategy_id.unwrap();
    let id = inst.id();
    let cid = entry.client_order_id;
    let order = LimitOrder::new(
        trader,
        sid,
        id,
        cid,
        entry.side,
        Quantity::from_decimal(entry.quantity).unwrap(),
        entry.price,
        TimeInForce::Gtc,
        None,
        false,
        entry.reduce_only,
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
        ts,
    );
    cache
        .add_order(OrderAny::Limit(order), None, None, false)
        .unwrap();
    cache
        .update_order(&OrderEventAny::Submitted(OrderSubmitted::new(
            trader,
            sid,
            id,
            cid,
            account,
            UUID4::new(),
            ts,
            ts,
        )))
        .unwrap();
    let mut fill = OrderFilled::new(
        trader,
        sid,
        id,
        cid,
        VenueOrderId::from(cid.as_str()),
        account,
        TradeId::from(cid.as_str()),
        entry.side,
        OrderType::Limit,
        fill_qty,
        entry.price,
        Currency::USDC(),
        LiquiditySide::Maker,
        UUID4::new(),
        ts,
        ts,
        false,
        Some(position_id),
        commission,
        None,
    );
    if reported {
        fill.reconciliation = true;
    }
    cache
        .update_order(&OrderEventAny::Filled(fill.clone()))
        .unwrap();
    fill
}

#[test]
fn cold_and_incremental_projections_agree_on_offsetting_owners_and_partial_fills() {
    use crate::order_planner::StrategySizing;
    use nautilus_model::types::Currency;

    let market = "BTC-USD-PERP.HYPERLIQUID";
    let inst = crate::test_support::test_perp_instrument(market, Currency::USDC());
    let id = inst.id();
    let account = AccountId::from("HYPERLIQUID-001");
    let mut cache = Cache::default();
    cache.add_instrument(inst.clone()).unwrap();
    let current = VeloRiskGuard::in_memory();
    let long = prop(
        "BUY-1",
        market,
        Some("STRAT-1"),
        OrderSide::Buy,
        "100.00",
        "3.0000",
        false,
    );
    let short = prop(
        "SELL-2",
        market,
        Some("STRAT-2"),
        OrderSide::Sell,
        "101.00",
        "1.0000",
        false,
    );
    for entry in [&long, &short] {
        current.admit(std::slice::from_ref(entry)).unwrap();
        let fill = cache_opening_fill(&mut cache, &inst, account, entry, Quantity::from("1.0000"));
        current.on_cached_fill(&cache, &fill);
        current.on_cached_fill(&cache, &fill);
    }
    // Even when the account nets to zero, sizing sees the strategy's short
    // on both execution paths and never crosses an explicit account boundary.
    let sizing =
        |scope| StrategySizing::from_cache(&cache, short.strategy_id.unwrap(), &inst, scope);
    for scope in [None, Some((id.venue, account))] {
        let view = sizing(scope);
        assert_eq!(
            view.open_position_qty,
            Some((OrderSide::Sell, Decimal::ONE))
        );
        assert_eq!(view.position_id, Some(PositionId::from("SELL-2")));
    }
    let other = sizing(Some((id.venue, AccountId::from("HYPERLIQUID-002"))));
    assert_eq!(other.open_position_qty, None);
    assert_eq!(other.position_id, None);

    let ts = UnixNanos::from(2_000_000_000u64);
    cache
        .add_mark_price(MarkPriceUpdate::new(id, Price::from("105.00"), ts, ts))
        .unwrap();
    current.on_mark(id, 105.into(), ts.as_u64());

    // With net zero, only the remaining two lots count at account level.
    // Both strategy limits must still include their own marked positions.
    let rebuilt = VeloRiskGuard::in_memory();
    rebuilt
        .sync_account_from_cache(&cache, &id.venue, &account)
        .unwrap();
    for gate in [&current, &rebuilt] {
        assert!(gate.has_positions());
        let inner = gate.inner.lock().unwrap();
        let view = &inner.ledger;
        assert!(view.unattributed.is_empty());
        assert!(view.net_position_qty.is_empty());
        assert_eq!(view.reserve.open_orders_count, 1);
        assert_eq!(view.reserve.best_resting_buy(id), Some(long.price));
        assert_eq!(view.account_exposure(), Decimal::from(200));
        assert_eq!(view.market_exposure(id), Decimal::from(200));
        assert_eq!(
            view.strategy_exposure(long.strategy_id.unwrap()),
            Decimal::from(305)
        );
        assert_eq!(
            view.strategy_exposure(short.strategy_id.unwrap()),
            Decimal::from(105)
        );
    }

    // Reconciliation must keep an unconfirmed increase separate from the
    // confirmed native remainder and restore the latter on rejection.
    let cid = long.client_order_id;
    current
        .admit_amend(&cid, None, Some(Decimal::from(4)), None)
        .unwrap();
    for _ in 0..2 {
        current
            .sync_account_from_cache(&cache, &id.venue, &account)
            .unwrap();
        assert_eq!(current.status().total_open_notional, Decimal::from(400));
    }
    current.reject_amend(&cid, None);
    assert_eq!(
        current.status().total_open_notional,
        rebuilt.status().total_open_notional
    );
}

#[test]
fn recovery_closes_protect_the_previous_owner_across_midnight() {
    use nautilus_model::types::Currency;
    let inst = crate::test_support::test_perp_instrument(BTC, Currency::USDC());
    let id = inst.id();
    for ns in [2_000_000_000, DAY_NS + 2_000_000] {
        let t = UnixNanos::from(ns);
        for qty in ["1.0000", "0.5000"] {
            for (inferred, project) in [(true, false), (true, true), (false, true)] {
                let gate = rollover_guard(None);
                gate.on_equity_at(1_000.into(), 500);
                let mut cache = Cache::default();
                let entry = open_long(&gate, &mut cache, BTC);
                let position = entry.position_id.unwrap();
                gate.on_mark(id, 98.into(), 1_100_000_000);
                gate.set_reconcile_blocking(true);
                let price = if inferred { "86.00" } else { "97.00" };
                let exit = if inferred {
                    OrderFilled {
                        reconciliation: true,
                        order_side: OrderSide::Sell,
                        last_px: Price::from(price),
                        last_qty: Quantity::from(qty),
                        trade_id: TradeId::from("INFERRED-EXIT"),
                        client_order_id: ClientOrderId::from("UNKNOWN"),
                        ts_event: t,
                        ts_init: t,
                        ..entry.clone()
                    }
                } else {
                    let order = prop("EXIT", BTC, Some(SID), OrderSide::Sell, price, qty, true);
                    cache_order_fill(
                        &mut cache,
                        &inst,
                        entry.account_id,
                        &order,
                        Quantity::from(qty),
                        t,
                        position,
                    )
                };
                let closed = cache
                    .update_position_from_fill(position, &exit)
                    .unwrap()
                    .is_closed();
                assert_eq!(closed, qty == "1.0000");
                if project {
                    gate.on_cached_fill(&cache, &exit);
                    gate.on_cached_fill(&cache, &exit);
                    assert_eq!(gate.status().per_strategy[SID].paused, inferred);
                }
                let mark = MarkPriceUpdate::new(id, Price::from(price), t, t);
                let marks = if closed {
                    &[][..]
                } else {
                    std::slice::from_ref(&mark)
                };
                let equity = if inferred { 986 } else { 997 };
                for _ in 0..2 {
                    gate.sync_verified_account(
                        &cache,
                        &id.venue,
                        &entry.account_id,
                        t.as_millis() + 1,
                        equity.into(),
                        marks,
                    )
                    .unwrap();
                }
                gate.set_reconcile_blocking(false);
                let status = gate.status();
                let s = &status.per_strategy[SID];
                let prior = if ns >= DAY_NS { 0 } else { 2 };
                assert_eq!(status.day_start_equity, Some((998 + prior).into()));
                assert_eq!(status.current_equity, Some(equity.into()));
                assert_eq!(s.daily_pnl, Decimal::from(-prior - i32::from(!inferred)));
                assert_eq!(s.paused, inferred);
                assert_eq!(
                    s.halt_reason
                        .as_ref()
                        .is_some_and(|r| r.contains("cannot be verified")),
                    inferred
                );
                let expected = inferred.then_some("strategy_halted");
                assert_eq!(opening_for(&gate, ETH, SID).as_deref(), expected);
                let local = if inferred && !closed {
                    Some("strategy_position_unattributed")
                } else {
                    expected
                };
                assert_eq!(opening_result(&gate).as_deref(), local);
            }
        }
    }
}

#[test]
fn reconnect_settles_strategy_loss_before_replacing_verified_position_marks() {
    use nautilus_model::types::Currency;
    let market = "BTC-USD-PERP.HYPERLIQUID";
    let inst = crate::test_support::test_perp_instrument(market, Currency::USDC());
    let id = inst.id();
    let account = AccountId::from("HYPERLIQUID-001");
    let sid = StrategyId::from("STRAT-1");
    let entry = prop(
        "LONG-1",
        market,
        Some(sid.as_str()),
        OrderSide::Buy,
        "100.00",
        "1.0000",
        false,
    );
    let mut cache = Cache::default();
    cache.add_instrument(inst.clone()).unwrap();
    let fill = cache_opening_fill(&mut cache, &inst, account, &entry, Quantity::from("1.0000"));
    let ts = UnixNanos::from(2_000_000_000u64);
    let mark = MarkPriceUpdate::new(id, Price::from("89.00"), ts, ts);
    cache.add_mark_price(mark).unwrap();
    for sample_ms in [2_000, 2_001, 2_002, 86_400_001] {
        let gate = VeloRiskGuard::in_memory();
        gate.configure(
            RiskLimitUpdate {
                strategy: Some(sid.to_string()),
                max_daily_loss: Some(10.into()),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        gate.on_equity_at(1_000.into(), 500);
        gate.admit(std::slice::from_ref(&entry)).unwrap();
        gate.on_live_fill(&cache, &fill);
        gate.on_mark(id, 98.into(), 1_100_000_000);
        assert_eq!(
            gate.status().per_strategy[sid.as_str()].daily_pnl,
            Decimal::from(-2)
        );
        gate.set_reconcile_blocking(true);
        gate.on_mark(id, 89.into(), 1_999_000_000);
        assert!(
            gate.sync_verified_account(&cache, &id.venue, &account, 1_099, 989.into(), &[mark])
                .is_err()
        );
        assert!(
            gate.sync_verified_account(&cache, &id.venue, &account, sample_ms, 989.into(), &[])
                .is_err()
        );
        assert_eq!(gate.status().current_equity, Some(998.into()));
        assert_eq!(
            gate.status().per_strategy[sid.as_str()].daily_pnl,
            Decimal::from(-2)
        );
        if matches!(sample_ms, 2_001 | 2_002) {
            // No closing fill can be proved. A flat venue report cannot
            // silently release the daily strategy circuit breaker.
            if sample_ms == 2_002 {
                let mut inferred = fill.clone();
                inferred.reconciliation = true;
                inferred.order_side = OrderSide::Sell;
                gate.on_cached_fill(&Cache::default(), &inferred);
            }
            gate.sync_verified_account(
                &Cache::default(),
                &id.venue,
                &account,
                sample_ms,
                989.into(),
                &[],
            )
            .unwrap();
            gate.set_reconcile_blocking(false);
            assert!(gate.status().per_strategy[sid.as_str()].paused);
            continue;
        }
        for _ in 0..2 {
            gate.sync_verified_account(&cache, &id.venue, &account, sample_ms, 989.into(), &[mark])
                .unwrap();
        }
        gate.set_reconcile_blocking(false);
        gate.on_mark(id, 89.into(), sample_ms * 1_000_000 + 1);
        let strategy = &gate.status().per_strategy[sid.as_str()];
        let next = prop(
            "NEXT-1",
            market,
            Some(sid.as_str()),
            OrderSide::Buy,
            "89",
            "1",
            false,
        );
        if sample_ms == 2_000 {
            assert_eq!(strategy.daily_pnl, Decimal::from(-11));
            assert_eq!(gate.admit(&[next]).unwrap_err().code, "strategy_halted");
        } else {
            // The last verified pre-disconnect mark was 98, not entry 100.
            assert_eq!(strategy.daily_pnl, Decimal::from(-9));
            assert_eq!(gate.status().day_start_equity, Some(998.into()));
            gate.admit(&[next]).unwrap();
        }
        assert_eq!(gate.status().current_equity, Some(989.into()));
    }
}

#[test]
fn equity_on_mark_without_account_or_fill() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_daily_loss: Some(10.into()),
        ..Default::default()
    })
    .unwrap();
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    gate.sync_from_snapshot(&[(id, 1.into(), 100.into())], &[]);
    gate.on_equity_at(100.into(), 1000);
    assert!(!gate.is_paused());
    assert!(gate.on_mark(id, 80.into(), 2_000_000_000));
    assert!(!gate.on_mark(id, 80.into(), 2_000_000_000));
    let mark = gate.status();
    gate.on_equity_at(80.into(), 2000);
    let explicit = gate.status();
    assert_eq!(explicit.current_equity, Some(80.into()));
    assert!(explicit.paused);
    assert_eq!(mark.current_equity, explicit.current_equity);
    assert!(mark.paused);
}

#[test]
fn live_prices_rebase_ignore_stale_updates_and_freeze_during_recovery() {
    let gate = VeloRiskGuard::in_memory();
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let positions = [(btc, 1.into(), 100.into()), (eth, (-2).into(), 30.into())];
    gate.sync_from_snapshot(&positions, &[]);
    gate.on_equity_at(100.into(), 0);
    gate.on_quote(&test_book(btc, "101", "103").quote.unwrap());
    gate.on_mark(eth, 27.into(), 125);
    assert_eq!(gate.status().current_equity, Some(108.into()));
    gate.on_mark(eth, 32.into(), 120);
    gate.on_mark(eth, Decimal::ZERO, 130);
    gate.on_quote(&test_book(btc, "104", "103").quote.unwrap());
    assert_eq!(gate.status().current_equity, Some(108.into()));
    gate.on_equity_at(107.into(), 2);
    gate.on_equity_at(200.into(), 1);
    gate.on_mark(btc, 120.into(), 1_500_000);
    gate.on_mark(btc, 103.into(), 3_000_000);
    gate.on_equity_at(130.into(), 2);
    assert_eq!(gate.status().current_equity, Some(108.into()));
    gate.set_reconcile_blocking(true);
    gate.on_mark(btc, 110.into(), 4_000_000);
    assert_eq!(gate.status().current_equity, Some(108.into()));
    gate.sync_from_snapshot(&positions, &[]);
    gate.on_equity_at(99.into(), 5);
    gate.set_reconcile_blocking(false);
    gate.on_mark(btc, 102.into(), 6_000_000);
    assert_eq!(gate.status().current_equity, Some(101.into()));
    assert_eq!(gate.status().peak_equity, Some(108.into()));
    gate.sync_from_snapshot(&[], &[]);
    gate.on_mark(btc, 110.into(), 7_000_000);
    assert_eq!(gate.status().current_equity, Some(101.into()));
}

#[test]
fn simulated_prices_wait_for_joint_portfolio_valuation() {
    let gate = VeloRiskGuard::in_memory();
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    gate.begin_simulation(100.into(), 1);
    gate.sync_from_snapshot(&[(id, 1.into(), 100.into())], &[]);
    gate.on_mark(id, 125.into(), 2_000_000);
    assert_eq!(gate.status().peak_equity, Some(100.into()));
    gate.on_equity_at(103.into(), 2);
    assert_eq!(gate.status().peak_equity, Some(103.into()));
}

#[test]
fn strategy_state_version_tracks_revaluation_and_risk_controls() {
    let gate = VeloRiskGuard::in_memory();
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let version = gate.clone().state_version();
    let read = || version.load(Ordering::Acquire);
    gate.sync_from_snapshot(&[(id, 1.into(), 100.into())], &[]);
    gate.on_equity_at(100.into(), 0);
    let initial = read();
    gate.on_quote(&test_book(id, "101", "103").quote.unwrap());
    assert!(read() > initial);
    let quote = read();
    gate.on_mark(id, 80.into(), 2_000_000_000);
    assert!(read() > quote);
    let mark = read();
    gate.on_mark(id, 200.into(), 1_000_000_000);
    assert_eq!(read(), mark, "stale mark cannot advance the visible state");
    gate.set_paused_in_memory(true, None);
    assert!(read() > mark);
    let paused = read();
    gate.clear_limits(None).unwrap();
    assert!(read() > paused);
    let visible = read();
    let _ = gate.status();
    assert_eq!(read(), visible);
}

#[test]
fn old_recovery_never_acknowledges_a_newer_dirty_generation() {
    let gate = VeloRiskGuard::in_memory();
    let mut rx = gate.subscribe_reconcile_dirty();
    gate.mark_reconcile_dirty();
    let in_flight = gate.reconcile_dirty_seq();
    assert_eq!(*rx.borrow_and_update(), in_flight);
    gate.mark_reconcile_dirty();
    gate.confirm_reconcile_seq(in_flight);
    assert!(gate.reconcile_blocking());
    assert!(rx.has_changed().unwrap());
    let next = *rx.borrow_and_update();
    assert!(next > in_flight);
    gate.confirm_reconcile_seq(next);
    gate.confirm_reconcile_seq(in_flight);
    assert!(!gate.reconcile_blocking());
}
