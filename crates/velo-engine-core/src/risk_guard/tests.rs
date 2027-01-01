// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::types::Quantity;
use velo_command::StrategyRiskLimit;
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
fn one_basis_point_boundary_preserves_spread_and_midpoint() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let config = PersistedRiskConfig {
        max_spread_bps: Some(1),
        ..Default::default()
    };
    let check = OpeningPriceCheck {
        instrument_id: id,
        side: OrderSide::Buy,
        quantity: Decimal::ONE,
        worst_exec_price: Decimal::from(100),
        reduce_only: false,
    };
    let price = |bid: &str, ask: &str| {
        policy::check_opening_price_and_spread(&config, None, &[check], &test_book(id, bid, ask))
    };
    assert_eq!(
        price("99.996", "100.004").unwrap(),
        Some(Decimal::from(100))
    );
    assert_eq!(
        price("99.995", "100.005").unwrap(),
        Some(Decimal::from(100))
    );
    assert_eq!(
        price("99.994", "100.006").unwrap_err().code,
        "spread_too_wide"
    );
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

#[test]
fn external_hook_denial_does_not_reserve_an_order_or_spend_credit() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        max_open_orders: Some(1),
        max_order_submit_rate: Some("1/00:00:01".into()),
        ..Default::default()
    })
    .unwrap()
    .with_external_admission_hook(Arc::new(|_| Err(rerr("external", "blocked"))));
    gate.begin_simulation(100.into(), 0);
    let order = [prop(
        "A",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "10",
        "1",
        false,
    )];
    let version = gate.state_version();
    let before = version.load(Ordering::Acquire);
    assert_eq!(gate.admit(&order).unwrap_err().code, "external");
    assert_eq!(gate.status().open_orders_count, 0);
    assert_eq!(version.load(Ordering::Acquire), before);
    gate.clone()
        .set_external_admission_hook(Some(Arc::new(|orders| {
            assert_eq!(orders.len(), 1);
            Ok(())
        })));
    gate.admit(&order).unwrap();
    gate.release(&order[0].client_order_id);
    gate.set_external_admission_hook(None);
    assert_eq!(gate.admit(&order).unwrap_err().code, "order_denied");
}

#[test]
fn external_denial_precedes_quote_projection() {
    let gate = VeloRiskGuard::in_memory()
        .with_external_admission_hook(Arc::new(|_| Err(rerr("external", "blocked"))));
    let order = prop(
        "B",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "15",
        "1",
        false,
    );
    let id = order.instrument_id;
    gate.on_order_filled(
        &ClientOrderId::from("P"),
        id,
        OrderSide::Buy,
        Decimal::ONE,
        10.into(),
        true,
    );
    let check = OpeningPriceCheck {
        instrument_id: id,
        side: order.side,
        quantity: order.quantity,
        reduce_only: false,
        worst_exec_price: 15.into(),
    };
    let err = gate
        .admit_with_price_guard(&[order], &[check], Some(&test_book(id, "15", "15")), 1)
        .unwrap_err();
    assert_eq!(err.code, "external");
    assert_eq!(
        gate.inner.lock().unwrap().ledger.market_exposure(id),
        Decimal::TEN
    );
}

#[test]
fn required_reference_without_provider_blocks_only_openings() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        min_liquidation_buffer_bps: Some(100),
        ..Default::default()
    })
    .unwrap();
    let mut order = prop(
        "B",
        "BTC-USD-PERP.HYPERLIQUID",
        None,
        OrderSide::Buy,
        "10",
        "1",
        false,
    );
    gate.admit(std::slice::from_ref(&order)).unwrap();
    let epoch = gate.dispatch_epoch();
    gate.on_order_filled(
        &ClientOrderId::from("P"),
        order.instrument_id,
        order.side,
        Decimal::ONE,
        10.into(),
        true,
    );
    assert!(!gate.can_dispatch(&order.client_order_id, epoch));
    gate.release(&order.client_order_id);
    assert_eq!(
        gate.admit(std::slice::from_ref(&order)).unwrap_err().code,
        "liquidation_price_unavailable"
    );
    order.reduce_only = true;
    order.side = OrderSide::Sell;
    gate.admit(&[order]).unwrap();
}

#[test]
fn simulated_strategy_rejections_latch_once_per_order_and_reset_between_runs() {
    let gate = VeloRiskGuard::in_memory_with_config(PersistedRiskConfig {
        per_strategy: BTreeMap::from([(
            "STRAT-1".into(),
            StrategyRiskLimit {
                max_consecutive_rejections: Some(2),
                ..Default::default()
            },
        )]),
        ..Default::default()
    })
    .unwrap();
    gate.begin_simulation(1000.into(), 0);
    let order = |cid| {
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
    for cid in ["A", "B"] {
        let o = order(cid);
        gate.admit(std::slice::from_ref(&o)).unwrap();
        gate.on_order_rejected(&o.client_order_id);
        gate.on_order_denied(&o.client_order_id);
    }
    assert_eq!(
        gate.status().per_strategy["STRAT-1"].consecutive_rejections,
        2
    );
    assert_eq!(
        gate.admit(&[order("C")]).unwrap_err().code,
        "strategy_halted"
    );
    gate.begin_simulation(1000.into(), 0);
    gate.admit(&[order("C")]).unwrap();
}
