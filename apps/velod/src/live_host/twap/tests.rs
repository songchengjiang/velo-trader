use super::*;
use nautilus_model::types::{Price, Quantity};
use velo_live_core::LiveRiskSupervisor;
use velo_venues::HyperliquidAdapter;

fn quote(id: InstrumentId) -> QuoteTick {
    QuoteTick::new(
        id,
        Price::from("49950"),
        Price::from("50000"),
        Quantity::from("1"),
        Quantity::from("1"),
        1.into(),
        1.into(),
    )
}

#[test]
fn twap_validates_size_grid_notional_and_quote_deadline() {
    let instrument = velo_venues_core::default_decoder_for_venue(HyperliquidAdapter::venue_id())
        .unwrap()
        .instrument()
        .clone();
    let q = quote(instrument.id());
    let budget = Duration::from_nanos(100);
    assert_eq!(
        check_quote(q, instrument.id(), 51, budget).unwrap(),
        Duration::from_nanos(50)
    );
    assert_eq!(
        check_quote(q, instrument.id(), 101, budget)
            .unwrap_err()
            .code,
        "quote_stale"
    );
    assert!(check_quote(q, instrument.id(), 0, budget).is_err());
    let size = |amount| plan_size(&instrument, amount, q, OrderSide::Buy);
    assert_eq!(
        size(Amount::QuoteUsd(Decimal::from(100))).unwrap(),
        Decimal::new(2, 3)
    );
    assert!(size(Amount::QuoteUsd(Decimal::from(99))).is_err());
    assert!(size(Amount::Base(Decimal::new(2000001, 9))).is_err());
    assert!(size(Amount::Percent(Decimal::from(100))).is_err());
}

#[test]
fn twap_reduce_only_must_close_in_the_right_direction_and_size() {
    let pos = Some((OrderSide::Buy, Decimal::ONE));
    assert!(check_position(OrderSide::Buy, Decimal::ONE, pos).is_err());
    assert!(check_position(OrderSide::Sell, Decimal::TWO, pos).is_err());
    assert!(check_position(OrderSide::Sell, Decimal::ONE, None).is_err());
    check_position(OrderSide::Sell, Decimal::ONE, pos).unwrap();
}

#[test]
fn twap_reserves_the_entire_schedule_once_even_when_restored() {
    let q = quote(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"));
    let request = VenueTwapRequest {
        side: OrderSide::Buy,
        quantity: Decimal::new(2, 3),
        minutes: 5,
        reduce_only: false,
        randomize: false,
    };
    let guard = LiveRiskSupervisor::in_memory_with_config(velo_storage::PersistedRiskConfig {
        max_market_exposure: Some(Decimal::from(125)),
        ..Default::default()
    })
    .unwrap();
    let order = proposed(q, request).unwrap();
    guard.admit(std::slice::from_ref(&order)).unwrap();
    assert_eq!(guard.status().total_open_notional, Decimal::from(103));
    guard.restore_native_reservation(&order);
    assert_eq!(guard.status().open_orders_count, 1);
    assert_eq!(guard.status().total_open_notional, Decimal::from(103));
    assert_eq!(
        guard
            .admit(&[proposed(q, request).unwrap()])
            .unwrap_err()
            .code,
        "risk_market_limit"
    );
    guard.release(&order.client_order_id);
    assert_eq!(guard.status().total_open_notional, Decimal::ZERO);
    guard.admit(&[proposed(q, request).unwrap()]).unwrap();
}

fn pending(id: InstrumentId) -> PendingTwap {
    let request = VenueTwapRequest {
        side: OrderSide::Buy,
        quantity: Decimal::new(2, 3),
        minutes: 5,
        randomize: false,
        reduce_only: false,
    };
    PendingTwap {
        hold: TwapHold {
            order: proposed(quote(id), request).unwrap(),
            coin: "BTC".into(),
            minutes: request.minutes,
            randomize: request.randomize,
            start_window: None,
            last: None,
            source: HoldSource::Local,
        },
        before: HashSet::from([7]),
        submitted_ms: 1000,
        candidates: HashSet::new(),
        pre_ack_conflicts: HashSet::new(),
        unknown_ms: None,
        cancel_on_ack: false,
    }
}

fn active(id: u64) -> VenueTwap {
    VenueTwap {
        twap_id: id,
        coin: "BTC".into(),
        side: OrderSide::Buy,
        quantity: Decimal::new(2, 3),
        executed_quantity: Decimal::ZERO,
        executed_notional: Decimal::ZERO,
        reduce_only: false,
        minutes: 5,
        randomize: false,
        started_at_ms: 1050,
        updated_at_ms: 1000,
        status: "activated".into(),
        slices: Vec::new(),
        slices_truncated: false,
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_wait_observes_latched_terminal_before_ack_and_after_stale_read() {
    use std::cell::Cell;
    use tokio::sync::Notify;

    for early in [true, false] {
        let ack = Notify::new();
        let armed = Notify::new();
        let activity = Notify::new();
        let terminal = Cell::new(false);
        let start = Instant::now();
        let mut history = vec![active(42)];
        let (result, ()) = tokio::join!(
            async {
                ack.notified().await;
                sync::wait_for_cancel_history(
                    &activity,
                    &mut history,
                    |rows| {
                        assert!(rows[0].is_active());
                        armed.notify_one();
                        Ok(terminal.get())
                    },
                    || async { panic!("a latched terminal needs no second REST request") },
                )
                .await
            },
            async {
                if early {
                    terminal.set(true);
                    activity.notify_one();
                    activity.notified().await;
                    ack.notify_one();
                } else {
                    ack.notify_one();
                    armed.notified().await;
                    terminal.set(true);
                    activity.notify_one();
                }
            }
        );
        result.unwrap();
        assert_eq!(Instant::now(), start);
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_wait_without_private_terminal_or_rest_proof_fails_closed() {
    use tokio::sync::Notify;

    let armed = Notify::new();
    let activity = Notify::new();
    let mut history = vec![active(42)];
    let (result, ()) = tokio::join!(
        sync::wait_for_cancel_history(
            &activity,
            &mut history,
            |rows| {
                armed.notify_one();
                Ok(!rows[0].is_active())
            },
            || async { panic!("no event should trigger a REST refresh") },
        ),
        async {
            armed.notified().await;
            tokio::time::advance(crate::live_host::VENUE_QUERY_TIMEOUT).await;
        }
    );
    assert_eq!(
        result.unwrap_err().message,
        "TWAP cancellation terminal not confirmed"
    );
    assert!(history[0].is_active());
}

#[test]
fn opposing_summaries_need_a_new_unambiguous_boundary_in_either_delivery_order() {
    let one = Decimal::new(1, 3);
    let parent = |id, side| PlanProgress {
        parents: ParentBounds::default(),
        contradictory: false,
        highest: VenueTwap {
            side,
            executed_quantity: one * Decimal::TWO,
            ..active(id)
        },
        covered: Decimal::ZERO,
        verified_children: 0,
        archived: false,
        archived_last_ms: 0,
        archived_digest: [0; 32],
        archived_claims: Box::default(),
    };
    let buy = parent(42, OrderSide::Buy);
    let sell = parent(43, OrderSide::Sell);
    let mut ledger = SliceLedger::default();
    ledger.add(&buy.highest, None).unwrap();
    ledger.add(&sell.highest, None).unwrap();
    let key = FillKey {
        oid: 7,
        time: buy.highest.started_at_ms,
        tid: 1,
        side: OrderSide::Buy,
        qty: one,
    };
    let mut basis = PositionBasis {
        net: Decimal::ZERO,
        ordinary: OrdinaryFills::default(),
        folded: None,
        owner: None,
        local: None,
    };
    let check = |basis: &PositionBasis, ordinary: &OrdinaryFills, delta| {
        let changes = ledger.ordinary_changes(basis, ordinary);
        ledger.verify_summary_changes("BTC", &[&buy, &sell], basis, &changes, delta)
    };
    // Same oid, same time. The two buys prove a 0.002 -> 0.004
    // segment, irrespective of which trade the private stream delivered first.
    let mut now = OrdinaryFills {
        executions: vec![
            (key, one * Decimal::TWO),
            (FillKey { tid: 2, ..key }, one * Decimal::from(3)),
        ],
        ..Default::default()
    };
    check(&basis, &now, one * Decimal::TWO).unwrap();
    now.executions.reverse();
    check(&basis, &now, one * Decimal::TWO).unwrap();
    now.executions[0].1 += one;
    assert!(check(&basis, &now, one * Decimal::TWO).is_err());
    now.executions[0].1 -= one;
    basis.ordinary.executions.clone_from(&now.executions);
    assert!(check(&basis, &now, Decimal::ZERO).is_err());
}

#[test]
fn summary_amounts_are_eligible_once_and_only_after_venue_creation() {
    let unit = Decimal::new(1, 3);
    let parent = |id, side, start, covered| PlanProgress {
        parents: ParentBounds::default(),
        contradictory: false,
        highest: VenueTwap {
            side,
            started_at_ms: start,
            executed_quantity: unit * Decimal::TWO,
            ..active(id)
        },
        covered,
        verified_children: 0,
        archived: false,
        archived_last_ms: 0,
        archived_digest: [0; 32],
        archived_claims: Box::default(),
    };
    let buy1 = parent(11, OrderSide::Buy, 20, unit);
    let buy2 = parent(12, OrderSide::Buy, 40, unit);
    let sell = parent(13, OrderSide::Sell, 70, Decimal::ZERO);
    let basis = PositionBasis {
        net: Decimal::ZERO,
        ordinary: OrdinaryFills::default(),
        folded: None,
        owner: None,
        local: None,
    };
    let first = FillKey {
        oid: 7,
        tid: 1,
        time: 20,
        side: OrderSide::Buy,
        qty: unit,
    };
    let ledger = SliceLedger::default();
    let check = |time, start| {
        let current = OrdinaryFills {
            executions: vec![
                (
                    FillKey {
                        time,
                        tid: 2,
                        ..first
                    },
                    start,
                ),
                (first, unit),
            ],
            ..Default::default()
        };
        ledger.verify_summary_changes(
            "BTC",
            &[&sell, &buy2, &buy1],
            &basis,
            &ledger.ordinary_changes(&basis, &current),
            unit * Decimal::TWO,
        )
    };
    // The first group consumes all eligible buys. Neither its
    // previous draw nor the already covered quantity can be reused.
    assert!(check(39, unit * Decimal::from(3)).is_err());
    check(40, unit * Decimal::from(3)).unwrap();
    assert!(check(41, unit * Decimal::TWO).is_err());
    // The sell is still ineligible even when both buys have started.
    assert!(check(69, Decimal::ZERO).is_err());
    check(70, Decimal::ZERO).unwrap();
}

#[test]
fn overlap_is_per_trade_across_covered_boundaries_and_inference_replacement() {
    let fill = FillKey {
        oid: 43,
        time: 1700000001000,
        tid: 1,
        side: OrderSide::Buy,
        qty: Decimal::new(1, 3),
    };
    let other = FillKey { tid: 2, ..fill };
    let qty = fill.qty;
    let cid = ClientOrderId::from("43");
    let children = HashMap::from([(fill, 1), (other, 1)]);
    let mut basis = PositionBasis {
        net: qty * Decimal::TWO,
        ordinary: OrdinaryFills::default(),
        folded: None,
        owner: None,
        local: None,
    };
    // Both slices were covered before any ordinary report. The
    // first late trade and the next one on that OID cost zero.
    let mut now = OrdinaryFills::default();
    for key in [fill, other] {
        *now.totals.entry(cid).or_default() += qty;
        now.trades.insert(key, 1);
        now.match_slices(&children);
        assert_eq!(basis.ordinary_delta(&now).unwrap(), Decimal::ZERO);
    }
    basis.ordinary = now;
    let mut replay = OrdinaryFills::default();
    replay.totals.insert(cid, qty * Decimal::from(3));
    replay.trades.extend(basis.ordinary.trades.clone());
    replay.trades.insert(FillKey { tid: 3, ..fill }, 1);
    replay.match_slices(&children);
    assert_eq!(basis.ordinary_delta(&replay).unwrap(), qty);
    // An inference was included in the opening net. Real evidence
    // ties it to the first newly observed child, with no new order qty.
    basis.ordinary = OrdinaryFills::default();
    basis.ordinary.totals.insert(cid, qty);
    basis.ordinary.unidentified.insert(fill.oid);
    let mut real = OrdinaryFills::default();
    real.totals.insert(cid, qty);
    real.trades.insert(fill, 1);
    real.match_slices(&children);
    assert_eq!(basis.ordinary_delta(&real).unwrap() + qty, Decimal::ZERO);
    // Same order, same size, different trade or time is independent.
    for independent in [
        FillKey { tid: 4, ..fill },
        FillKey {
            time: fill.time + 1,
            ..fill
        },
        FillKey { oid: 44, ..fill },
        FillKey {
            side: OrderSide::Sell,
            ..fill
        },
        FillKey {
            qty: qty * Decimal::TWO,
            ..fill
        },
    ] {
        real.trades = HashMap::from([(independent, 1)]);
        real.match_slices(&children);
        assert!(real.overlap.is_zero());
    }
}

#[test]
fn an_execution_crossing_watermarks_keeps_one_cross_stream_identity() {
    let unit = Decimal::new(5, 4);
    let key = FillKey {
        oid: 842,
        tid: 942,
        time: 20,
        side: OrderSide::Buy,
        qty: unit * Decimal::from(4),
    };
    let mut ledger = SliceLedger::default();
    ledger.parents.insert(key, 42);
    ledger.counts.insert(key, 1);
    ledger.executions.push((key, Decimal::ZERO));
    let mut anchor = LocalBoundary {
        submissions: vec![Submission {
            at_ms: 10,
            net: Decimal::ZERO,
            cuts: 0,
            ordinary_tip: None,
        }],
        earlier: HashSet::new(),
        intervals: vec![],
    };
    let mut ordinary = OrdinaryFills::default();
    ordinary.trades.insert(key, 1);
    ordinary.executions.push((key, Decimal::ZERO));
    // Each shorter cumulative is a covered prefix of the same real
    // trade. There is no second copy for the still-uncovered suffix.
    for i in 0..4 {
        let from = unit * Decimal::from(i);
        anchor.intervals.push(CoveredInterval {
            from,
            to: from + unit,
            after_ms: None,
            predecessors: HashSet::new(),
            submitted_ms: 0,
            parents: vec![CoveredPart {
                id: 42,
                started_ms: 10,
                before: from,
                quantity: unit,
            }],
        });
        let replay = ledger
            .verify("BTC", &mut ordinary, Some(&anchor))
            .unwrap()
            .unwrap();
        assert_eq!(replay.net, key.qty);
        assert_eq!(ordinary.overlap, key.qty);
    }
    // A round trip by other parents cannot be inserted into that
    // execution even if the boundaries on either side both match.
    for (id, from, to) in [(43, unit, Decimal::ZERO), (44, Decimal::ZERO, unit)] {
        anchor.intervals.insert(
            (id - 42) as usize,
            CoveredInterval {
                from,
                to,
                after_ms: None,
                predecessors: HashSet::new(),
                submitted_ms: 0,
                parents: vec![CoveredPart {
                    id,
                    started_ms: 10,
                    before: Decimal::ZERO,
                    quantity: unit,
                }],
            },
        );
    }
    assert!(ledger.verify("BTC", &mut ordinary, Some(&anchor)).is_err());
}

#[test]
fn a_round_trip_must_agree_with_every_intermediate_submission() {
    let qty = Decimal::new(2, 3);
    let sale = FillKey {
        oid: 41,
        tid: 1,
        time: 20,
        side: OrderSide::Sell,
        qty,
    };
    let buy = FillKey {
        oid: 42,
        tid: 2,
        time: 40,
        side: OrderSide::Buy,
        qty,
    };
    let mut ledger = SliceLedger::default();
    ledger
        .executions
        .extend([(buy, -qty), (sale, Decimal::ZERO)]);
    let flat = |at_ms| Submission {
        at_ms,
        net: Decimal::ZERO,
        cuts: 0,
        ordinary_tip: None,
    };
    let mut anchor = LocalBoundary {
        submissions: vec![flat(10), flat(30), flat(50)],
        earlier: HashSet::from([41, 42]),
        intervals: vec![],
    };
    let ordinary = OrdinaryFills::default();
    // The first and last net, and even the signed total, agree.
    // The checkpoint between the trades is independently binding.
    let result = ledger.replay("BTC", &ordinary, Some(&anchor));
    assert!(result.unwrap_err().contains("submission at 30"));
    anchor.submissions[1].net = -qty;
    let path = ledger
        .replay("BTC", &ordinary, Some(&anchor))
        .unwrap()
        .unwrap();
    assert!(path.prefix.is_ok() && path.net.is_zero());
}

#[test]
fn a_submission_can_observe_the_private_part_of_a_shared_opening() {
    let qty = Decimal::new(1, 3);
    let private = FillKey {
        oid: 43,
        tid: 4301,
        time: 20,
        side: OrderSide::Buy,
        qty,
    };
    let peer = FillKey {
        tid: 4309,
        ..private
    };
    let tail = FillKey {
        oid: 44,
        tid: 4401,
        time: 40,
        qty: qty * Decimal::TWO,
        ..private
    };
    let mut ordinary = OrdinaryFills::default();
    ordinary.executions.push((private, Decimal::ZERO));
    ordinary.trades.insert(private, 1);
    let mut submissions = vec![
        Submission {
            at_ms: 10,
            net: Decimal::ZERO,
            cuts: 0,
            ordinary_tip: None,
        },
        Submission {
            at_ms: 30,
            net: qty,
            cuts: 0,
            ordinary_tip: ordinary.tip(qty),
        },
    ];
    let mut ledger = SliceLedger::default();
    ledger
        .executions
        .extend([(tail, qty * Decimal::TWO), (peer, Decimal::ZERO)]);
    ledger.counts.extend([(peer, 1), (tail, 1)]);
    let replay = |points: &[Submission]| {
        let anchor = LocalBoundary {
            submissions: points.to_vec(),
            earlier: HashSet::from([42]),
            intervals: vec![],
        };
        ledger.replay("BTC", &ordinary, Some(&anchor))
    };
    let path = replay(&submissions).unwrap().unwrap();
    assert_eq!(path.net, qty * Decimal::from(4));
    assert!(path.prefix.is_err(), "the other tid is incremental");
    // Both the identity and the opening have to match the actual
    // private execution in the account image at submission.
    for tip in [None, Some((peer, Decimal::ZERO)), Some((private, qty))] {
        submissions[1].ordinary_tip = tip;
        assert!(replay(&submissions).is_err());
    }
}

#[test]
fn a_cycle_requires_a_unique_start_before_the_group() {
    let qty = Decimal::new(2, 3);
    let sale = FillKey {
        oid: 41,
        tid: 1,
        time: 20,
        side: OrderSide::Sell,
        qty,
    };
    let buy = FillKey {
        oid: 42,
        tid: 2,
        side: OrderSide::Buy,
        ..sale
    };
    let mut ledger = SliceLedger::default();
    ledger
        .executions
        .extend([(buy, -qty), (sale, Decimal::ZERO)]);
    let ordinary = OrdinaryFills::default();
    let mut anchor = LocalBoundary {
        submissions: vec![Submission {
            at_ms: 30,
            net: Decimal::ZERO,
            cuts: 0,
            ordinary_tip: None,
        }],
        earlier: HashSet::from([41, 42]),
        intervals: vec![],
    };
    assert!(ledger.replay("BTC", &ordinary, None).is_err());
    assert!(ledger.replay("BTC", &ordinary, Some(&anchor)).is_err());
    anchor.submissions.insert(
        0,
        Submission {
            at_ms: 10,
            net: Decimal::ZERO,
            cuts: 0,
            ordinary_tip: None,
        },
    );
    assert!(ledger.replay("BTC", &ordinary, Some(&anchor)).is_ok());
    ledger
        .executions
        .extend([(buy, Decimal::ZERO), (sale, qty)]);
    assert!(ledger.replay("BTC", &ordinary, Some(&anchor)).is_err());
}

#[test]
fn cold_replay_verifies_start_positions_of_duplicate_and_opposite_trades() {
    let qty = Decimal::new(1, 3);
    let first = FillKey {
        oid: 42,
        tid: 1,
        time: 1,
        side: OrderSide::Buy,
        qty,
    };
    let second = FillKey {
        tid: 2,
        time: 2,
        ..first
    };
    let sell = FillKey {
        oid: 43,
        side: OrderSide::Sell,
        tid: 3,
        time: 3,
        ..first
    };
    let mut slices = SliceLedger::default();
    slices
        .executions
        .extend([(first, -qty), (second, Decimal::ZERO)]);
    slices.counts.extend([(first, 1), (second, 1)]);
    let mut ordinary = OrdinaryFills::default();
    ordinary.executions.extend([(sell, qty), (first, -qty)]);
    ordinary.trades.extend([(sell, 1), (first, 1)]);
    assert_eq!(
        slices.replay("BTC", &ordinary, None).unwrap().unwrap().net,
        Decimal::ZERO
    );
    ordinary.executions[1].1 = Decimal::ZERO;
    assert!(
        slices
            .replay("BTC", &ordinary, None)
            .unwrap_err()
            .contains("Conflicting TWAP start")
    );
}

#[test]
fn unresolved_parent_or_child_is_not_an_overlap() {
    let key = FillKey {
        oid: 43,
        time: 1700000001000,
        tid: 1,
        side: OrderSide::Buy,
        qty: Decimal::new(1, 3),
    };
    let mut ledger = SliceLedger::default();
    let cid = ClientOrderId::from("NEW");
    let mut ordinary = OrdinaryFills::default();
    ordinary.parent_hints.push((key, 42));
    ordinary.external.insert(cid);
    ordinary.totals.insert(cid, key.qty);
    ledger.missing.push((42, key.side, key.qty));
    let before = OrdinaryFills::default();
    assert!(ledger.check_parents("BTC", &ordinary).is_err());
    assert!(ledger.check_ambiguity("BTC", &ordinary, &before).is_err());
    ledger.parents.insert(key, 43);
    assert!(ledger.check_parents("BTC", &ordinary).is_err());
    ledger.parents.insert(key, 42);
    ledger.counts.insert(key, 1);
    ledger.missing.clear();
    ledger.check_parents("BTC", &ordinary).unwrap();
    ordinary.unidentified.insert(43);
    assert!(ledger.check_ambiguity("BTC", &ordinary, &before).is_err());
    ordinary.unidentified.clear();
    ledger.check_ambiguity("BTC", &ordinary, &before).unwrap();
}

fn paper() -> crate::live_host::LiveNodeHost {
    crate::live_host::LiveNodeHost::build_paper(
        nautilus_model::identifiers::TraderId::from("TRADER-TWAP"),
        HyperliquidAdapter::venue_id(),
        nautilus_model::types::Money::from("100000 USDC"),
        true,
        None,
        None,
        None,
    )
    .unwrap()
}

#[test]
fn an_idle_background_waiter_cannot_substitute_for_recovery() {
    let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(tokio::task::LocalSet::new().run_until(async {
        let host = paper();
        let ctx = &host.ctx;
        let gate = ctx.risk_gate();
        let prior = ctx.execution.reconcile_lock.lock().await;
        gate.set_reconcile_blocking(true);
        let mut background = std::pin::pin!(ctx.reconcile_account_recovery_if_needed());
        assert!(futures_util::poll!(&mut background).is_pending());
        gate.set_reconcile_blocking(false);
        drop(prior);

        // The background task owns the next FIFO permit, but the
        // previous request already cleared its reason to read.
        let mut next = std::pin::pin!(ctx.reconcile_account_recovery());
        assert!(futures_util::poll!(&mut next).is_pending());
        background.await.unwrap();
        // The paper recovery has one observable effect. It must run
        // despite the intervening permit handoff.
        gate.set_reconcile_blocking(true);
        next.await.unwrap();
        assert!(!gate.reconcile_blocking());
    }));
}

async fn stage_history(
    ctx: &LiveNodeContext,
    rows: Vec<VenueTwap>,
) -> Result<TwapSnapshot, CommandError> {
    ctx.record_twap_evidence(&rows);
    ctx.prepare_twap_snapshot(rows).await
}

#[test]
fn unknown_ack_reuses_original_reservation_until_verified_terminal_snapshot() {
    let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(tokio::task::LocalSet::new().run_until(async {
        let host = paper();
        let ctx = &host.ctx;
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let gate = ctx.risk_gate();
        let verify = |n: u32| {
            let status = gate.status();
            assert_eq!(status.total_open_notional, Decimal::from(103 * n));
            assert_eq!(status.open_orders_count as u32, n);
        };
        for (n, status) in [(8, "terminated"), (9, "finished")] {
            let mut attempt = pending(id);
            let cid = attempt.hold.order.client_order_id;
            gate.admit(std::slice::from_ref(&attempt.hold.order))
                .unwrap();
            attempt.unknown_ms = Some(1100);
            ctx.execution.twaps.borrow_mut().pending = Some(attempt);
            verify(1);
            let row = active(n);
            let staged = stage_history(ctx, vec![row.clone()]).await.unwrap();
            assert!(
                ctx.twap_in_flight(),
                "discarding a failed account sync must not consume the attempt"
            );
            drop(staged);
            for _ in 0..3 {
                let staged = stage_history(ctx, vec![row.clone()]).await.unwrap();
                gate.sync_account_from_cache(
                    &ctx.node.cache.borrow(),
                    &ctx.primary_venue,
                    &ctx.account_id,
                )
                .unwrap();
                ctx.apply_twap_snapshot(staged);
                assert!(!ctx.twap_in_flight());
                assert_eq!(
                    ctx.execution.twaps.borrow().live[&n].order.client_order_id,
                    cid
                );
                assert_eq!(ctx.tracked_twap_ids(None), [n]);
                verify(1);
            }
            ctx.apply_twap_snapshot(stage_history(ctx, vec![]).await.unwrap());
            verify(1);
            let end = VenueTwap {
                status: status.into(),
                updated_at_ms: 2000,
                ..row.clone()
            };
            for conflict in [
                VenueTwap {
                    started_at_ms: 1049,
                    ..end.clone()
                },
                VenueTwap {
                    randomize: true,
                    ..end.clone()
                },
                VenueTwap {
                    minutes: 10,
                    ..end.clone()
                },
            ] {
                assert!(stage_history(ctx, vec![conflict]).await.is_err());
                verify(1);
            }
            let terminal = stage_history(ctx, vec![end.clone()]).await.unwrap();
            assert!(terminal.needs_fresh_positions(Some(0), true, false));
            verify(1);
            ctx.apply_twap_snapshot(terminal);
            verify(0);
            for replay in [end, row] {
                ctx.apply_twap_snapshot(stage_history(ctx, vec![replay]).await.unwrap());
                verify(0);
                assert!(ctx.tracked_twap_ids(None).is_empty());
            }
        }
    }));
}

#[test]
fn recovery_does_not_merge_distinct_or_ambiguous_requests() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let mut book = TwapBook {
        pending: Some(pending(id)),
        ..Default::default()
    };
    let row = active(8);
    assert!(book.recovery_binding(std::slice::from_ref(&row)).is_none());
    book.pending.as_mut().unwrap().unknown_ms = Some(1100);
    for other in [
        active(7),
        VenueTwap {
            started_at_ms: 999,
            ..row.clone()
        },
        VenueTwap {
            started_at_ms: 1101,
            ..row.clone()
        },
        VenueTwap {
            quantity: Decimal::ONE,
            ..row.clone()
        },
        VenueTwap {
            coin: "ETH".into(),
            ..row.clone()
        },
        VenueTwap {
            side: OrderSide::Sell,
            ..row.clone()
        },
        VenueTwap {
            minutes: 10,
            ..row.clone()
        },
        VenueTwap {
            randomize: true,
            ..row.clone()
        },
        VenueTwap {
            reduce_only: true,
            ..row.clone()
        },
    ] {
        assert!(book.recovery_binding(&[other]).is_none());
    }
    assert_eq!(
        book.recovery_binding(&[row.clone(), active(7)]).unwrap().1,
        8
    );
    book.observe(&[row.clone(), active(9)]);
    assert!(book.recovery_binding(&[row, active(9)]).is_none());
    // Even a failed account read cannot erase prior ambiguity. Only C
    // remains in the bounded window and neither A nor B was committed.
    book.observe(&[active(10)]);
    assert!(book.recovery_binding(&[active(10)]).is_none());
}

fn assert_twap_mark_halt(daily: bool) {
    use nautilus_common::msgbus;
    use nautilus_model::{data::MarkPriceUpdate, enums::TradingState};
    use velo_live_core::risk_supervisor::RiskLimitUpdate;
    let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(tokio::task::LocalSet::new().run_until(async {
        let host = paper();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let gate = ctx.risk_gate();
            // Running can precede the host watcher installing its bus
            // subscriptions. Wait for that installation, not a fixed delay.
            tokio::time::timeout(Duration::from_secs(3), async {
                while !gate.has_global_event_sync() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            gate.configure(
                RiskLimitUpdate {
                    max_daily_loss: daily.then_some(Decimal::from(100)),
                    max_drawdown_pct: (!daily).then_some(Decimal::ONE),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            let t2 = get_atomic_clock_realtime().get_time_ns().as_u64();
            let t0 = t2 - 2;
            gate.sync_from_snapshot(&[(id, Decimal::ONE, 50000.into())], &[]);
            gate.on_equity_at(100000.into(), t0 / 1_000_000);
            let mark = |value: &str, t: u64| {
                msgbus::publish_mark_price(
                    msgbus::switchboard::get_mark_price_topic(id),
                    &MarkPriceUpdate::new(id, Price::from(value), t.into(), t.into()),
                )
            };
            mark("50000", t0);
            let mut q = quote(id);
            q.ts_event = t2.into();
            q.ts_init = t2.into();
            let request = VenueTwapRequest {
                side: OrderSide::Buy,
                quantity: Decimal::new(2, 3),
                minutes: 5,
                randomize: false,
                reduce_only: false,
            };
            ctx.admit_twap(q, request, &ctx.order_book_freshness(id, Some(q)))
                .unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            assert_eq!(
                ctx.node.risk_engine.borrow().trading_state(),
                TradingState::Active
            );
            mark("48000", t2 - 1);
            let risk = gate.status();
            assert_eq!(risk.current_equity, Some(98000.into()));
            assert!(risk.paused);
            assert!(risk.halt_reason.unwrap().contains(if daily {
                "max_daily_loss"
            } else {
                "max_drawdown_pct"
            }));
            assert_eq!(
                ctx.node.risk_engine.borrow().trading_state(),
                TradingState::Reducing
            );
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn native_twap_admission_does_not_hide_daily_loss() {
    assert_twap_mark_halt(true);
}

#[test]
fn native_twap_admission_does_not_hide_drawdown() {
    assert_twap_mark_halt(false);
}

#[test]
fn twap_emergency_stop_marks_only_the_matching_inflight_submission() {
    let mut book = TwapBook::default();
    assert!(!book.mark_for_cancel(None));
    let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    book.pending = Some(pending(btc));
    assert_eq!(book.unconfirmed_count(), 1);
    assert!(!book.mark_for_cancel(Some(InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"))));
    assert!(!book.pending.as_ref().unwrap().cancel_on_ack);
    assert!(book.mark_for_cancel(Some(btc)));
    assert!(book.pending.take().unwrap().cancel_on_ack);
    assert_eq!(book.unconfirmed_count(), 0);
}

use nautilus_model::{
    enums::{LiquiditySide, PositionSide},
    events::{OrderAccepted, OrderCanceled},
    identifiers::{ClientId, StrategyId, TradeId, VenueOrderId},
    orders::limit::LimitOrder,
    reports::PositionStatusReport,
};

fn with_book<F>(test: F)
where
    F: AsyncFnOnce(&LiveNodeContext, InstrumentId),
{
    let _lock = crate::live_host::LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(tokio::task::LocalSet::new().run_until(async {
            let host = paper();
            let ctx = &host.ctx;
            let inst = velo_venues_core::default_decoder_for_venue(ctx.primary_venue)
                .unwrap()
                .instrument()
                .clone();
            let id = inst.id();
            ctx.node.cache.borrow_mut().add_instrument(inst).unwrap();
            assert_eq!(ctx.resolve_instrument("BTC").unwrap().id(), id);
            test(ctx, id).await;
        }));
}

fn completed(id: u64) -> VenueTwap {
    let mut row = active(id);
    row.status = "finished".into();
    row.executed_quantity = row.quantity;
    row.updated_at_ms = 2000 + id;
    row.executed_notional = Decimal::from(100);
    let child = serde_json::json!({"twapId":id,"fill":{
        "coin":"BTC","side":"B","px":"50000","sz":"0.002","oid":id,"tid":id,
        "time":row.updated_at_ms,"startPosition":(Decimal::from(id-1)*row.quantity).to_string(),
        "dir":"Open Long","closedPnl":"0","hash":"0xabc","crossed":true,"fee":"0.01","feeToken":"USDC"
    }});
    VenueTwap::apply_slice_window(
        std::slice::from_mut(&mut row),
        &mut [],
        serde_json::json!([child]),
        None,
    )
    .unwrap();
    row
}

fn image(ctx: &LiveNodeContext, id: InstrumentId, units: u64) -> ExecutionMassStatus {
    let ts = get_atomic_clock_realtime().get_time_ns();
    let mut mass = ExecutionMassStatus::new(
        ClientId::from("TEST"),
        ctx.account_id,
        ctx.primary_venue,
        ts,
        None,
    );
    if units > 0 {
        mass.add_position_reports(vec![PositionStatusReport::new(
            ctx.account_id,
            id,
            PositionSide::Long,
            Quantity::from_decimal_dp(Decimal::new(units as i64, 3), 5).unwrap(),
            ts,
            ts,
            None,
            None,
            Some(Decimal::from(50_000)),
        )]);
    }
    mass
}

fn seed_local(ctx: &LiveNodeContext) {
    ctx.execution.twaps.borrow_mut().position_basis.insert(
        "BTC".into(),
        PositionBasis {
            net: Decimal::ZERO,
            ordinary: OrdinaryFills::default(),
            folded: None,
            owner: None,
            local: Some(LocalBoundary {
                submissions: vec![Submission {
                    at_ms: 1000,
                    net: Decimal::ZERO,
                    cuts: 0,
                    ordinary_tip: None,
                }],
                intervals: Vec::new(),
                earlier: HashSet::new(),
            }),
        },
    );
}

async fn certify(
    ctx: &LiveNodeContext,
    id: InstrumentId,
    rows: Vec<VenueTwap>,
    units: u64,
) -> TwapSnapshot {
    let mut snapshot = stage_history(ctx, rows).await.unwrap();
    ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, units))
        .unwrap();
    snapshot
}

#[test]
fn certified_full_terminal_folds_only_at_commit_and_only_at_the_observed_revision() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let rows = vec![completed(1)];
        let mut rejected = stage_history(ctx, rows.clone()).await.unwrap();
        assert!(
            ctx.verify_twap_positions(&mut rejected, &image(ctx, id, 0))
                .is_err()
        );
        ctx.apply_twap_snapshot(rejected);
        let retained = || {
            let book = ctx.execution.twaps.borrow();
            assert!(book.position_basis["BTC"].local.is_some());
            assert!(book.progress[&1].needs_verification());
            assert_eq!(book.progress[&1].highest.slices.len(), 1);
        };
        retained();
        let staged = certify(ctx, id, rows.clone(), 2).await;
        retained();
        drop(ctx.start_history_read());
        assert!(!ctx.twap_snapshot_current(&staged));
        ctx.apply_twap_snapshot(staged);
        retained();
        ctx.apply_twap_snapshot(certify(ctx, id, rows, 2).await);
        let book = ctx.execution.twaps.borrow();
        assert!(book.position_basis["BTC"].local.is_none());
        assert_eq!(book.position_basis["BTC"].net, Decimal::new(2, 3));
        assert!(!book.progress[&1].needs_verification());
        assert_eq!(book.progress[&1].highest.slices.len(), 1);
    });
}

fn projected_fill(ctx: &LiveNodeContext, id: InstrumentId, seq: u64) -> OrderFilled {
    let inst = ctx.resolve_instrument("BTC").unwrap();
    let ts = get_atomic_clock_realtime().get_time_ns();
    let key = seq.to_string();
    OrderFilled::new(
        ctx.trader_id,
        StrategyId::from("S-TEST"),
        id,
        ClientOrderId::from(key.as_str()),
        VenueOrderId::from(key.as_str()),
        ctx.account_id,
        TradeId::from(key.as_str()),
        OrderSide::Buy,
        OrderType::Limit,
        Quantity::new(0.001, inst.size_precision()),
        Price::new(50000.0, inst.price_precision()),
        inst.quote_currency(),
        LiquiditySide::Maker,
        UUID4::new(),
        ts,
        ts,
        true,
        Some(PositionId::from(key.as_str())),
        None,
        None,
    )
}

fn project(ctx: &LiveNodeContext, fill: &OrderFilled) {
    let f = fill;
    let report = OrderStatusReport::new(
        ctx.account_id,
        f.instrument_id,
        Some(f.client_order_id),
        f.venue_order_id,
        Some(f.order_side),
        OrderType::Limit,
        TimeInForce::Gtc,
        OrderStatus::PartiallyFilled,
        Quantity::from("0.01000"),
        f.last_qty,
        f.ts_event,
        f.ts_event,
        f.ts_init,
        None,
    );
    ctx.execution
        .twaps
        .borrow_mut()
        .record_projection(f, &report);
}

fn open_projection(ctx: &LiveNodeContext, id: InstrumentId, seq: u64) -> OrderFilled {
    let f = projected_fill(ctx, id, seq);
    cache_test_limit(ctx, &f, false);
    project(ctx, &f);
    f
}

fn cache_test_limit(ctx: &LiveNodeContext, f: &OrderFilled, claimed: bool) {
    let id = f.instrument_id;
    let mut order = OrderAny::Limit(LimitOrder::new(
        ctx.trader_id,
        f.strategy_id,
        id,
        f.client_order_id,
        f.order_side,
        Quantity::from("0.01000"),
        f.last_px,
        TimeInForce::Gtc,
        None,
        false,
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
        f.ts_init,
    ));
    if claimed {
        let mut init = order.init_event().clone();
        init.reconciliation = true;
        order = OrderAny::from_events(vec![OrderEventAny::Initialized(init)]).unwrap();
    }
    order
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            ctx.trader_id,
            f.strategy_id,
            id,
            f.client_order_id,
            f.venue_order_id,
            ctx.account_id,
            UUID4::new(),
            f.ts_event,
            f.ts_init,
            true,
        )))
        .unwrap();
    order.apply(OrderEventAny::Filled(f.clone())).unwrap();
    assert!(order.is_open());
    ctx.node
        .cache
        .borrow_mut()
        .add_order(order, None, None, false)
        .unwrap();
}

fn close_projection(ctx: &LiveNodeContext, f: &OrderFilled) {
    let id = f.instrument_id;
    let canceled = OrderEventAny::Canceled(OrderCanceled::new(
        ctx.trader_id,
        f.strategy_id,
        id,
        f.client_order_id,
        UUID4::new(),
        f.ts_event,
        f.ts_init,
        true,
        Some(f.venue_order_id),
        Some(ctx.account_id),
        None,
    ));
    assert!(
        !ctx.node
            .cache
            .borrow_mut()
            .update_order(&canceled)
            .unwrap()
            .is_open()
    );
}

#[test]
fn close_fill_projections_survive_until_certification_and_keep_ordinary_totals() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let f = open_projection(ctx, id, 901);
        let has_proof = || {
            ctx.execution
                .twaps
                .borrow()
                .projections
                .contains_key(&f.event_id)
        };
        let mut first = completed(1);
        first.slices[0].start_position = Decimal::new(1, 3);
        ctx.apply_twap_snapshot(certify(ctx, id, vec![first.clone()], 3).await);
        assert!(has_proof());
        close_projection(ctx, &f);
        let mut second = completed(2);
        second.slices[0].start_position = Decimal::new(3, 3);
        let mut staged = stage_history(ctx, vec![first, second]).await.unwrap();
        assert!(
            ctx.verify_twap_positions(&mut staged, &image(ctx, id, 3))
                .is_err()
        );
        assert!(has_proof());
        ctx.verify_twap_positions(&mut staged, &image(ctx, id, 5))
            .unwrap();
        assert!(has_proof());
        ctx.apply_twap_snapshot(staged);
        assert!(!has_proof());
        let book = ctx.execution.twaps.borrow();
        assert_eq!(
            book.position_basis["BTC"].ordinary.totals[&f.client_order_id],
            Decimal::new(1, 3)
        );
    });
}

use nautilus_model::enums::OmsType;
fn outside(snapshot: &mut TwapSnapshot, cutoff: Option<u64>, observed_ms: u64) {
    snapshot.window = Some(SliceWindow::new(
        &snapshot.history,
        &[],
        cutoff,
        observed_ms,
    ));
}

async fn outside_snapshot(ctx: &LiveNodeContext, id: InstrumentId, units: u64) -> TwapSnapshot {
    let mut snapshot = certify(ctx, id, vec![], units).await;
    outside(&mut snapshot, None, 100_000_000);
    snapshot
}

#[test]
fn archive_requires_both_fresh_windows_and_strict_cutoff_or_grace() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let row = completed(1);
        let updated = row.updated_at_ms;
        let mut first = certify(ctx, id, vec![row.clone()], 2).await;
        outside(&mut first, Some(updated + 1), 100_000_000);
        ctx.apply_twap_snapshot(first);
        let check = || {
            let book = ctx.execution.twaps.borrow();
            assert!(book.terminal.contains(&1));
            assert!(book.local_ids.contains(&1));
            assert_eq!(book.progress[&1].highest.slices.len(), 1);
            assert!(!book.progress[&1].archived);
        };
        ctx.execution.twaps.borrow_mut().local_ids.insert(1);
        check();
        ctx.apply_twap_snapshot(certify(ctx, id, vec![], 2).await);
        check();
        let mut in_slices = certify(ctx, id, vec![], 2).await;
        in_slices.window = Some(SliceWindow::new(
            &[],
            std::slice::from_ref(&row),
            None,
            100_000_000,
        ));
        ctx.apply_twap_snapshot(in_slices);
        check();
        for (cutoff, now) in [
            (Some(updated - 1), 100_000_000),
            (Some(updated), 100_000_000),
            (None, updated + 86_400_000),
            (None, updated),
        ] {
            let mut snapshot = certify(ctx, id, vec![], 2).await;
            outside(&mut snapshot, cutoff, now);
            ctx.apply_twap_snapshot(snapshot);
            check();
        }
        // An unchanged native watermark alone cannot certify a different account net.
        let mut mismatch = certify(ctx, id, vec![], 4).await;
        outside(&mut mismatch, None, 100_000_000);
        ctx.apply_twap_snapshot(mismatch);
        check();
        let mut archive = certify(ctx, id, vec![], 2).await;
        outside(&mut archive, Some(updated + 1), updated);
        ctx.apply_twap_snapshot(archive);
        let book = ctx.execution.twaps.borrow();
        let p = &book.progress[&1];
        assert!(p.archived && !p.needs_verification());
        assert_eq!(p.highest.slices.capacity(), 0);
        assert_eq!(p.highest, row.clone_without_slices());
        assert!(book.local_ids.contains(&1) && book.terminal.contains(&1));
    });
}

#[test]
fn archived_parent_replays_only_identical_metadata_never_new_children() {
    for conflict in ["identity", "active", "cumulative", "child", "retained"] {
        with_book(async |ctx, id| {
            ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
            ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
            let mut row = completed(1);
            row.slices.clear();
            ctx.apply_twap_snapshot(certify(ctx, id, vec![row.clone()], 2).await);
            match conflict {
                "identity" => row.randomize = true,
                "active" => row.status = "activated".into(),
                "cumulative" => row.executed_quantity = Decimal::ZERO,
                _ => {
                    row = completed(1);
                    // Same amount, genuinely new execution identity.
                    row.slices[0].tid += 1;
                }
            }
            if conflict == "retained" {
                ctx.execution.twaps.borrow_mut().observe_slices(&row);
            } else {
                ctx.record_twap_evidence(&[row]);
            }
            let net = HashMap::from([(id, Decimal::new(2, 3))]);
            assert!(
                ctx.verify_nuke_twaps(&net, Some(id), ctx.twap_observation())
                    .is_err()
            );
            let book = ctx.execution.twaps.borrow();
            assert!(book.conflicts.contains(&1));
            assert!(book.progress[&1].archived);
            assert_eq!(book.progress[&1].highest.slices.capacity(), 0);
            assert_eq!(book.position_basis["BTC"].net, net[&id]);
        });
    }
}

#[test]
fn global_and_coin_exclusions_protect_all_evidence_even_on_unchanged_images() {
    for gate in [
        "pending",
        "readers",
        "conflict",
        "live",
        "active",
        "unverified",
        "partial",
        "truncated",
        "follow_up",
        "repair",
        "not_verified",
        "raced",
        "execution_revision",
    ] {
        with_book(async |ctx, id| {
            seed_local(ctx);
            let f = projected_fill(ctx, id, 333);
            project(ctx, &f);
            let row = completed(1);
            let mut snapshot = certify(ctx, id, vec![row.clone()], 2).await;
            // Model the hold surviving a bounded history read.
            {
                let mut book = ctx.execution.twaps.borrow_mut();
                book.live.insert(9, pending(id).hold);
                book.local_ids.insert(1);
            }
            if gate == "repair" {
                let inst = ctx.resolve_instrument("BTC").unwrap();
                let mut repair = f.clone();
                repair.strategy_id = StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID);
                let position = Position::new(&inst, repair);
                ctx.node
                    .cache
                    .borrow_mut()
                    .add_position_without_order(&position, OmsType::Netting)
                    .unwrap();
            }
            snapshot.settled.get_mut("BTC").unwrap().owner = Some(ReductionOwner {
                pid: PositionId::from("owner"),
                opening: ClientOrderId::from("origin"),
                retired: HashSet::from([1]),
                since_ns: 0,
                adjustment: Decimal::new(1, 3),
                last_repair: Some(ClientOrderId::from("333")),
            });
            ctx.apply_twap_snapshot(snapshot);
            {
                let mut book = ctx.execution.twaps.borrow_mut();
                if gate != "live" {
                    book.live.clear();
                }
                if matches!(gate, "partial" | "truncated" | "follow_up" | "active") {
                    let mut other = active(2);
                    if gate != "active" {
                        other.status = "terminated".into();
                    }
                    book.observe(&[other]);
                    if gate == "active" {
                        book.terminal.insert(2);
                    }
                    if gate == "follow_up" {
                        book.slice_read = Some(SliceRead {
                            visible: HashSet::new(),
                            at: Instant::now(),
                            connection: 0,
                            revision: 0,
                            retried: false,
                        });
                        assert!(book.terminal_follow_up());
                    }
                }
            }
            let mut next = if gate == "not_verified" {
                stage_history(ctx, vec![]).await.unwrap()
            } else {
                certify(ctx, id, vec![], 2).await
            };
            outside(&mut next, None, 100_000_000);
            {
                let mut book = ctx.execution.twaps.borrow_mut();
                match gate {
                    "raced" => next.raced = true,
                    "execution_revision" => ctx
                        .execution
                        .execution_revision
                        .set(ctx.execution.execution_revision.get() + 1),
                    "pending" => book.pending = Some(pending(id)),
                    "readers" => book.readers += 1,
                    "conflict" => {
                        book.conflicts.insert(91);
                    }
                    "unverified" => book.progress.get_mut(&1).unwrap().verified_children = 0,
                    "truncated" => {
                        book.progress.get_mut(&2).unwrap().highest.slices_truncated = true
                    }
                    _ => {}
                }
            }
            ctx.apply_twap_snapshot(next);
            let book = ctx.execution.twaps.borrow();
            assert!(book.position_basis["BTC"].local.is_some(), "{gate}");
            assert!(
                book.position_basis["BTC"]
                    .owner
                    .as_ref()
                    .unwrap()
                    .retired
                    .contains(&1),
                "{gate}"
            );
            assert!(book.projections.contains_key(&f.event_id), "{gate}");
            assert!(book.local_ids.contains(&1) && book.terminal.contains(&1));
            assert_eq!(book.progress[&1].highest.slices.len(), 1, "{gate}");
        });
    }
}

#[test]
fn canceled_unfilled_parent_still_requires_the_late_debit_or_credit() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let mut row = active(1);
        row.status = "terminated".into();
        ctx.apply_twap_snapshot(certify(ctx, id, vec![row.clone()], 0).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 0).await);
        assert!(
            ctx.execution.twaps.borrow().position_basis["BTC"]
                .local
                .is_some()
        );
        let mut late = completed(1);
        late.status = row.status;
        ctx.execution.twaps.borrow_mut().observe_slices(&late);
        let mut snapshot = stage_history(ctx, vec![]).await.unwrap();
        assert!(
            ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, 0))
                .is_err()
        );
        assert!(
            ctx.execution.twaps.borrow().position_basis["BTC"]
                .local
                .is_some()
        );
        ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, 2))
            .unwrap();
        ctx.apply_twap_snapshot(snapshot);
        let book = ctx.execution.twaps.borrow();
        assert_eq!(book.position_basis["BTC"].net, Decimal::new(2, 3));
        assert!(book.position_basis["BTC"].local.is_none());
    });
}

#[test]
fn continuous_full_plans_bound_memory_then_reanchor_and_verify_force_net() {
    with_book(async |ctx, id| {
        assert_eq!(MAX_ARCHIVED_TWAPS, 4096);
        let count = MAX_ARCHIVED_TWAPS as u64 + 128;
        let unit = Decimal::new(2, 3);
        // These resting partials are all in the pre-submit account image.
        for seq in 1..=count {
            let fill = open_projection(ctx, id, seq + 10_000);
            close_projection(ctx, &fill);
        }
        assert_eq!(
            ctx.execution.twaps.borrow().projections.len(),
            count as usize
        );
        for first in (1..=count).step_by(64) {
            let last = first + 63;
            let net = Decimal::from(first - 1) * unit;
            let basis = ctx
                .submission_basis(id, "BTC", net, None, first + 1999)
                .unwrap();
            ctx.execution
                .twaps
                .borrow_mut()
                .position_basis
                .insert("BTC".into(), basis);
            let rows = (first..=last).map(completed).collect::<Vec<_>>();
            for row in &rows {
                ctx.execution
                    .twaps
                    .borrow_mut()
                    .local_ids
                    .insert(row.twap_id);
            }
            ctx.apply_twap_snapshot(certify(ctx, id, rows, last * 2).await);
            let mut snapshot = outside_snapshot(ctx, id, last * 2).await;
            if last == count {
                // The oldest archived ID is back in history and cannot be evicted.
                let mut visible = completed(65);
                visible.slices.clear();
                snapshot = certify(ctx, id, vec![visible], last * 2).await;
                outside(&mut snapshot, None, 100_000_000);
            }
            ctx.apply_twap_snapshot(snapshot);
            let book = ctx.execution.twaps.borrow();
            assert!(book.projections.is_empty());
            assert_eq!(
                book.position_basis["BTC"].ordinary.totals.len(),
                count as usize
            );
            assert!(book.position_basis["BTC"].local.is_none());
            assert_eq!(book.position_basis["BTC"].net, Decimal::from(last) * unit);
            assert!(book.progress.values().all(|p| p.archived
                && !p.needs_verification()
                && p.highest.slices.capacity() == 0));
            assert_eq!(book.progress.len(), (last as usize).min(MAX_ARCHIVED_TWAPS));
            assert_eq!(book.progress.len(), book.terminal.len());
            assert_eq!(book.progress.len(), book.local_ids.len());
        }
        {
            let book = ctx.execution.twaps.borrow();
            assert!(book.progress.contains_key(&65));
            assert!(book.progress.contains_key(&130));
            for old in [1, 64, 66, 129] {
                assert!(!book.progress.contains_key(&old));
                assert!(!book.terminal.contains(&old));
                assert!(!book.local_ids.contains(&old));
            }
        }
        let net = Decimal::from(count) * unit;
        let next = ctx
            .submission_basis(id, "BTC", net, None, count + 2000)
            .unwrap();
        assert_eq!(next.local.as_ref().unwrap().submissions.len(), 1);
        assert!(next.local.as_ref().unwrap().earlier.is_empty());
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert("BTC".into(), next);
        let mut staged = stage_history(ctx, vec![completed(count + 1)])
            .await
            .unwrap();
        let verify = |value| {
            ctx.verify_nuke_twaps(&HashMap::from([(id, value)]), None, ctx.twap_observation())
        };
        assert!(verify(net).is_err());
        verify(net + unit).unwrap();
        assert!(verify(net + unit + unit).is_err());
        ctx.verify_twap_positions(&mut staged, &image(ctx, id, (count + 1) * 2))
            .unwrap();
        ctx.apply_twap_snapshot(staged);
        verify(net + unit).unwrap();
        assert!(verify(net).is_err());
        ctx.record_twap_evidence(&[completed(1)]);
        assert!(verify(net + unit).is_err());
        assert!(verify(net + unit + unit).is_err());
        assert_eq!(
            ctx.execution.twaps.borrow().position_basis["BTC"].net,
            net + unit
        );
    });
}

#[test]
fn zero_adjustment_or_absent_repair_frees_owner_but_not_other_coin_evidence() {
    for zero in [false, true] {
        with_book(async |ctx, id| {
            seed_local(ctx);
            let mut staged = certify(ctx, id, vec![completed(1)], 2).await;
            let f = projected_fill(ctx, id, 800);
            if zero {
                let mut repair = f.clone();
                repair.strategy_id = StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID);
                let position = Position::new(&ctx.resolve_instrument("BTC").unwrap(), repair);
                ctx.node
                    .cache
                    .borrow_mut()
                    .add_position_without_order(&position, OmsType::Netting)
                    .unwrap();
            }
            staged.settled.get_mut("BTC").unwrap().owner = Some(ReductionOwner {
                pid: PositionId::from("owner"),
                opening: ClientOrderId::from("origin"),
                retired: HashSet::from([1]),
                since_ns: 0,
                adjustment: if zero {
                    Decimal::ZERO
                } else {
                    Decimal::new(1, 3)
                },
                last_repair: Some(f.client_order_id),
            });
            let mut eth = f;
            eth.instrument_id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
            project(ctx, &eth);
            let mut live = pending(eth.instrument_id).hold;
            live.coin = "ETH".into();
            ctx.execution.twaps.borrow_mut().live.insert(91, live);
            ctx.apply_twap_snapshot(staged);
            let book = ctx.execution.twaps.borrow();
            assert!(book.position_basis["BTC"].owner.is_none());
            assert!(book.position_basis["BTC"].local.is_none());
            assert!(book.projections.contains_key(&eth.event_id));
        });
    }
}

#[test]
fn ordinary_only_projections_need_a_successful_account_commit_too() {
    with_book(async |ctx, id| {
        let fill = open_projection(ctx, id, 902);
        close_projection(ctx, &fill);
        ctx.apply_twap_snapshot(stage_history(ctx, vec![]).await.unwrap());
        assert!(
            ctx.execution
                .twaps
                .borrow()
                .projections
                .contains_key(&fill.event_id)
        );
        let mut snapshot = certify(ctx, id, vec![], 1).await;
        let mut foreign = image(ctx, id, 1);
        let mut report = foreign.position_reports()[&id][0].clone();
        report.account_id = nautilus_model::identifiers::AccountId::from("HYPERLIQUID-OTHER");
        foreign.add_position_reports(vec![report]);
        assert!(ctx.verify_twap_positions(&mut snapshot, &foreign).is_err());
        ctx.apply_twap_snapshot(snapshot);
        assert!(
            ctx.execution
                .twaps
                .borrow()
                .projections
                .contains_key(&fill.event_id)
        );
        ctx.apply_twap_snapshot(certify(ctx, id, vec![], 1).await);
        assert!(ctx.execution.twaps.borrow().projections.is_empty());
    });
}

#[test]
fn full_summary_keeps_its_certified_end_when_local_submissions_fold() {
    for valid in [true, false] {
        with_book(async |ctx, id| {
            seed_local(ctx);
            let mut summary = completed(1);
            summary.slices.clear();
            ctx.apply_twap_snapshot(certify(ctx, id, vec![summary], 2).await);
            assert!(
                ctx.execution.twaps.borrow().position_basis["BTC"]
                    .local
                    .is_none()
            );
            let mut detail = completed(1);
            if !valid {
                detail.slices[0].start_position = Decimal::ONE;
            }
            let mut staged = stage_history(ctx, vec![detail]).await.unwrap();
            assert_eq!(
                ctx.verify_twap_positions(&mut staged, &image(ctx, id, 2))
                    .is_ok(),
                valid
            );
        });
    }
}

#[test]
fn cold_projected_execution_keeps_the_same_net_when_identified() {
    for tagged in [false, true] {
        with_book(async |ctx, id| {
            let f = open_projection(ctx, id, 43);
            let mut row = completed(1);
            let qty = f.last_qty.as_decimal();
            if tagged {
                row.quantity = qty;
                row.executed_quantity = qty;
                row.executed_notional = Decimal::from(50);
                row.slices[0].qty = qty;
                row.slices[0].oid = 43;
            }
            let (key, start, units) = if tagged {
                (FillKey::child(&row, 0), Decimal::ZERO, 1)
            } else {
                (
                    FillKey {
                        oid: 43,
                        tid: 4301,
                        time: 2002,
                        side: f.order_side,
                        qty,
                    },
                    row.quantity,
                    3,
                )
            };
            let mut window = ColdWindow::new(2001, 2002);
            window
                .insert(
                    "BTC",
                    key,
                    start,
                    f.last_px.as_decimal(),
                    tagged.then_some(1),
                )
                .unwrap();
            let window = Rc::new(window);
            let mut snapshot = stage_history(ctx, vec![row.clone()]).await.unwrap();
            snapshot.cold_fills.insert("BTC".into(), window.clone());
            ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, units))
                .unwrap();
            let basis = &snapshot.settled["BTC"];
            assert!(basis.ordinary.unresolved_projection);
            assert_eq!(basis.ordinary.totals[&f.client_order_id], qty);
            assert_eq!(basis.ordinary.executions, [(key, start)]);
            assert_eq!(basis.ordinary.cold_net, Decimal::ZERO);
            let mut real = OrdinaryFills::default();
            real.totals.insert(f.client_order_id, qty);
            real.executions.push((key, start));
            real.trades.insert(key, 1);
            real.merge_cold(
                "BTC",
                &window,
                HashMap::from([((key.oid, key.side), Decimal::ZERO)]),
            )
            .unwrap();
            let mut ledger = SliceLedger::default();
            ledger.add(&row, None).unwrap();
            ledger.verify("BTC", &mut real, None).unwrap();
            assert_eq!(real.overlap, if tagged { qty } else { Decimal::ZERO });
            assert_eq!(basis.ordinary_delta(&real).unwrap(), Decimal::ZERO);
        });
    }
}

#[test]
fn cold_unidentified_twap_child_requires_execution_evidence() {
    with_book(async |ctx, id| {
        open_projection(ctx, id, 43);
        let mut row = completed(1);
        row.slices[0].oid = 43;
        let mut snapshot = stage_history(ctx, vec![row]).await.unwrap();
        snapshot
            .cold_fills
            .insert("BTC".into(), Rc::new(ColdWindow::new(2001, 2002)));
        let err = ctx
            .verify_twap_positions(&mut snapshot, &image(ctx, id, 2))
            .unwrap_err();
        assert!(
            err.contains("Unresolved TWAP child oid 43") && err.contains("[2001, 2002]"),
            "{err}"
        );
    });
}

#[test]
fn cold_history_cannot_exceed_the_projected_order_total() {
    with_book(async |ctx, id| {
        let f = open_projection(ctx, id, 43);
        let key = FillKey {
            oid: 43,
            time: 2002,
            tid: 4301,
            side: f.order_side,
            qty: Decimal::new(6, 4),
        };
        let mut window = ColdWindow::new(2001, 2002);
        for start in [Decimal::ZERO, key.qty] {
            window
                .insert("BTC", key, start, f.last_px.as_decimal(), None)
                .unwrap();
        }
        let err = ctx
            .collect_ordinary(id, None, "BTC", Some(&Rc::new(window)))
            .err()
            .unwrap();
        assert!(
            err.contains("oid 43") && err.contains("[2001, 2002]"),
            "{err}"
        );
    });
}

#[test]
fn cold_multiset_subtracts_only_matching_cache_instances() {
    let key = FillKey::child(&completed(1), 0);
    let mut window = ColdWindow::new(2001, 2003);
    let price = Decimal::from(50000);
    for start in [Decimal::ZERO, key.qty, key.qty] {
        window.insert("BTC", key, start, price, None).unwrap();
    }
    let window = Rc::new(window);
    // One known execution cannot cover two additional historical copies.
    for unmatched in [Decimal::ZERO, key.qty, key.qty * Decimal::TWO] {
        let mut cached = OrdinaryFills::default();
        cached.executions.push((key, Decimal::ZERO));
        cached.trades.insert(key, 1);
        let result = cached.merge_cold(
            "BTC",
            &window,
            HashMap::from([((key.oid, key.side), unmatched)]),
        );
        assert_eq!(result.is_ok(), unmatched == key.qty * Decimal::TWO);
        assert_eq!(cached.cold_net, Decimal::ZERO);
    }
    let mut fills = OrdinaryFills::default();
    fills
        .executions
        .extend([(key, Decimal::ZERO), (key, Decimal::ZERO)]);
    fills.trades.insert(key, 2);
    fills.merge_cold("BTC", &window, HashMap::new()).unwrap();
    assert_eq!(fills.cold_net, key.qty * Decimal::TWO);
    assert_eq!(fills.trades[&key], 4);
    assert!(fills.totals.is_empty());
    let mut inconsistent = OrdinaryFills::default();
    inconsistent.executions.push((
        FillKey {
            side: OrderSide::Sell,
            ..key
        },
        key.qty,
    ));
    assert!(
        inconsistent
            .merge_cold("BTC", &window, HashMap::new())
            .is_err()
    );
    assert!(
        window
            .check_execution("BTC", key, key.qty, price + Decimal::ONE)
            .is_err()
    );
}

#[test]
fn archived_cold_evidence_survives_private_replay_and_new_submission() {
    with_book(async |ctx, id| {
        let row = completed(1);
        let key = FillKey::child(&row, 0);
        let mut window = ColdWindow::new(key.time, key.time + 1);
        window
            .insert("BTC", key, Decimal::ZERO, row.slices[0].price, Some(1))
            .unwrap();
        let window = Rc::new(window);
        let mut first = stage_history(ctx, vec![row]).await.unwrap();
        first.cold_fills.insert("BTC".into(), window.clone());
        ctx.verify_twap_positions(&mut first, &image(ctx, id, 2))
            .unwrap();
        ctx.apply_twap_snapshot(first);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        let book = ctx.execution.twaps.borrow();
        let basis = &book.position_basis["BTC"];
        assert!(book.progress[&1].archived);
        assert_eq!(basis.ordinary.archived_net, key.qty);
        assert_eq!(basis.ordinary.cold_net, key.qty);
        assert!(basis.ordinary.totals.is_empty());
        for tagged in [false, true] {
            let mut current = OrdinaryFills::default();
            current.executions.push((key, Decimal::ZERO));
            current.trades.insert(key, 1);
            current.totals.insert(ClientOrderId::from("123"), key.qty);
            if tagged {
                current.parent_hints.push((key, 1));
            }
            current
                .merge_cold(
                    "BTC",
                    &window,
                    HashMap::from([((key.oid, key.side), Decimal::ZERO)]),
                )
                .unwrap();
            let mut ledger = SliceLedger::default();
            ledger.check_archive(&book, "BTC", &mut current).unwrap();
            ledger.verify("BTC", &mut current, None).unwrap();
            assert_eq!(current.parent_hints, [(key, 1)]);
            assert_eq!(current.cold_net, Decimal::ZERO);
            assert_eq!(basis.ordinary_delta(&current).unwrap(), Decimal::ZERO);
        }
        drop(book);
        let next = ctx
            .submission_basis(id, "BTC", key.qty, None, key.time + 5)
            .unwrap();
        assert!(Rc::ptr_eq(next.ordinary.cold.as_ref().unwrap(), &window));
        assert!(next.owner.is_none());
    });
}

#[test]
fn archived_ordinary_copy_stays_counted_once_and_new_old_copies_are_rejected() {
    with_book(async |ctx, id| {
        let row = completed(1);
        let key = FillKey::child(&row, 0);
        let cid = ClientOrderId::from("123");
        let ordinary = || {
            let mut fills = OrdinaryFills::default();
            fills.totals.insert(cid, key.qty);
            fills.executions.push((key, Decimal::ZERO));
            fills.trades.insert(key, 1);
            fills.parent_hints.push((key, 1));
            fills
        };
        // Use the same verification and commit as a live snapshot, with
        // an explicit private-stream identity (paper has no execution handle).
        let mut staged = certify(ctx, id, vec![row.clone()], 2).await;
        let mut ledger = SliceLedger::default();
        ledger.add(&row, None).unwrap();
        let mut fills = ordinary();
        ledger.verify("BTC", &mut fills, None).unwrap();
        assert_eq!(fills.overlap, key.qty);
        staged.settled.get_mut("BTC").unwrap().ordinary = fills;
        staged.history.clear();
        outside(&mut staged, None, 100_000_000);
        ctx.execution.twaps.borrow_mut().terminal.insert(1);
        ctx.apply_twap_snapshot(staged);
        let book = ctx.execution.twaps.borrow();
        let basis = &book.position_basis["BTC"];
        assert!(book.progress[&1].archived);
        assert_eq!(basis.ordinary.overlap, Decimal::ZERO);
        assert_eq!(basis.ordinary.totals[&cid], key.qty);
        assert_eq!(basis.ordinary.trades[&key], 1);
        let mut current = ordinary();
        let mut replay = SliceLedger::default();
        replay.check_archive(&book, "BTC", &mut current).unwrap();
        replay.verify("BTC", &mut current, None).unwrap();
        assert_eq!(basis.ordinary_delta(&current).unwrap(), Decimal::ZERO);
        current.executions[0].1 = Decimal::ONE;
        assert!(replay.check_archive(&book, "BTC", &mut current).is_err());
        let mut no_parent = ordinary();
        no_parent.parent_hints.clear();
        assert!(replay.check_archive(&book, "BTC", &mut no_parent).is_err());
        let mut late = ordinary();
        late.executions.push((key, Decimal::ZERO));
        assert!(replay.check_archive(&book, "BTC", &mut late).is_err());
    });
}

#[test]
fn sliding_the_cutoff_back_does_not_forget_the_last_actual_child_time() {
    with_book(async |ctx, id| {
        let mut row = completed(1);
        row.slices[0].time += 100;
        ctx.apply_twap_snapshot(certify(ctx, id, vec![row.clone()], 2).await);
        let cutoff = row.slices[0].time;
        for boundary in [cutoff, cutoff + 1] {
            let mut staged = certify(ctx, id, vec![], 2).await;
            outside(&mut staged, Some(boundary), 100_000_000);
            ctx.apply_twap_snapshot(staged);
            assert_eq!(
                ctx.execution.twaps.borrow().progress[&1].archived,
                boundary > cutoff
            );
        }
        let book = ctx.execution.twaps.borrow();
        let window = SliceWindow::new(&[], &[], Some(cutoff), 100_000_000);
        assert!(!window.outside(&book.progress[&1]));
    });
}

#[test]
fn consecutive_folded_summaries_preserve_both_sides_of_a_round_trip() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let mut buy = completed(1);
        buy.slices.clear();
        ctx.apply_twap_snapshot(certify(ctx, id, vec![buy.clone()], 2).await);
        let mut sell = completed(2);
        sell.side = OrderSide::Sell;
        sell.slices.clear();
        ctx.apply_twap_snapshot(certify(ctx, id, vec![buy, sell], 0).await);
        {
            let basis = ctx.execution.twaps.borrow();
            let folded = basis.position_basis["BTC"].folded.as_ref().unwrap();
            assert_eq!(folded.summaries.len(), 2);
            assert_eq!(folded.opening.at_ms, 1000);
        }
        let mut late = stage_history(ctx, vec![completed(1)]).await.unwrap();
        ctx.verify_twap_positions(&mut late, &image(ctx, id, 0))
            .unwrap();
        ctx.verify_nuke_twaps(&HashMap::new(), Some(id), ctx.twap_observation())
            .unwrap();
        ctx.apply_twap_snapshot(late);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 0).await);
        let book = ctx.execution.twaps.borrow();
        assert!(book.position_basis["BTC"].local.is_none());
        assert!(book.progress[&2].archived);
        assert!(!book.close_evidence_current("BTC"));
        assert!(
            book.position_basis["BTC"]
                .folded
                .as_ref()
                .unwrap()
                .summaries
                .is_empty()
        );
    });
}

#[test]
fn a_visible_earlier_child_keeps_the_bridge_to_the_next_window() {
    with_book(async |ctx, id| {
        let rows = vec![completed(1), completed(2), completed(3)];
        ctx.apply_twap_snapshot(certify(ctx, id, rows, 6).await);
        let mut out_of_order = certify(ctx, id, vec![completed(1), completed(3)], 6).await;
        outside(&mut out_of_order, None, 100_000_000);
        ctx.apply_twap_snapshot(out_of_order);
        assert!(!ctx.execution.twaps.borrow().progress[&2].archived);
        let mut prefix = certify(ctx, id, vec![completed(3)], 6).await;
        outside(&mut prefix, None, 100_000_000);
        ctx.apply_twap_snapshot(prefix);
        assert!(ctx.execution.twaps.borrow().progress[&2].archived);
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(3)], 6).await);
        assert_eq!(
            ctx.execution.twaps.borrow().position_basis["BTC"].net,
            Decimal::new(6, 3)
        );
    });
}

#[test]
fn archived_endpoint_rejects_a_fresh_start_in_recovery_and_both_nuke_scopes() {
    for local in [false, true] {
        with_book(async |ctx, id| {
            if local {
                seed_local(ctx);
            }
            ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
            ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
            let mut next = completed(2);
            next.slices[0].start_position = Decimal::ZERO;
            let mut gap = stage_history(ctx, vec![next]).await.unwrap();
            let stale = image(ctx, id, 2);
            assert!(ctx.verify_twap_positions(&mut gap, &stale).is_err());
            for scope in [Some(id), None] {
                for net in [Decimal::new(2, 3), Decimal::new(4, 3)] {
                    assert!(
                        ctx.verify_nuke_twaps(
                            &HashMap::from([(id, net)]),
                            scope,
                            ctx.twap_observation()
                        )
                        .is_err()
                    );
                }
            }
            let book = ctx.execution.twaps.borrow();
            assert_eq!(book.position_basis["BTC"].net, Decimal::new(2, 3));
            assert!(book.progress[&2].needs_verification());
        });
    }
}

#[test]
fn partial_archive_starts_a_same_ms_cycle_at_the_prefix_end() {
    for local in [false, true] {
        with_book(async |ctx, id| {
            if local {
                seed_local(ctx);
            }
            let buy = completed(2);
            let mut sell = completed(3);
            sell.side = OrderSide::Sell;
            sell.slices[0].side = sell.side;
            sell.slices[0].time = buy.slices[0].time;
            let rows = vec![completed(1), sell.clone(), buy.clone()];
            ctx.apply_twap_snapshot(certify(ctx, id, rows, 2).await);
            let mut partial = certify(ctx, id, vec![buy.clone(), sell.clone()], 2).await;
            outside(&mut partial, Some(2002), 2003);
            ctx.apply_twap_snapshot(partial);
            assert!(ctx.execution.twaps.borrow().progress[&1].archived);
            ctx.apply_twap_snapshot(certify(ctx, id, vec![sell, buy], 2).await);
            ctx.verify_nuke_twaps(
                &HashMap::from([(id, Decimal::new(2, 3))]),
                None,
                ctx.twap_observation(),
            )
            .unwrap();
        });
    }
}

#[test]
fn partial_archive_replays_only_the_suffix_after_an_ordinary_copy() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let rows = [completed(1), completed(2), completed(3)];
        let key = FillKey::child(&rows[0], 0);
        let fills = || {
            let mut ordinary = OrdinaryFills::default();
            ordinary.executions.push((key, Decimal::ZERO));
            ordinary.trades.insert(key, 1);
            ordinary.parent_hints.push((key, 1));
            ordinary.totals.insert(ClientOrderId::from("43"), key.qty);
            ordinary
        };
        let mut snap = certify(ctx, id, rows.to_vec(), 6).await;
        let mut all = SliceLedger::default();
        for row in &rows {
            all.add(row, None).unwrap();
        }
        let mut ordinary = fills();
        all.verify("BTC", &mut ordinary, None).unwrap();
        snap.settled.get_mut("BTC").unwrap().ordinary = ordinary;
        ctx.apply_twap_snapshot(snap);
        let mut book = ctx.execution.twaps.borrow_mut();
        let scope = HashMap::from([(
            "BTC".to_owned(),
            CertifiedCoin {
                instrument: id,
                ordinary_image: None,
            },
        )]);
        book.archive(&scope, &SliceWindow::new(&rows[2..], &[], Some(2003), 2004));
        assert!(book.progress[&2].archived && !book.progress[&3].archived);
        let basis = &book.position_basis["BTC"];
        let mut suffix = SliceLedger::default();
        suffix.add(&rows[2], None).unwrap();
        let mut now = fills();
        suffix.check_archive(&book, "BTC", &mut now).unwrap();
        let replay = suffix
            .verify("BTC", &mut now, basis.folded_anchor().as_ref())
            .unwrap()
            .unwrap();
        assert_eq!(replay.net, Decimal::new(6, 3));
        assert_eq!(basis.ordinary_delta(&now).unwrap(), Decimal::ZERO);
        now.executions.push((key, Decimal::ZERO));
        assert!(suffix.check_archive(&book, "BTC", &mut now).is_err());
    });
}

#[test]
fn evicted_or_conflicting_first_read_blocks_before_any_early_return() {
    for evicted in [true, false] {
        with_book(async |ctx, id| {
            let gate = ctx.risk_gate();
            gate.set_reconcile_blocking(false);
            if evicted {
                ctx.execution.twaps.borrow_mut().evicted_through = Some(227);
            } else {
                ctx.record_twap_evidence(&[completed(67)]);
            }
            let mut other = active(67);
            other.randomize = !other.randomize;
            ctx.record_twap_evidence(&[other]);
            ctx.guard_unclaimed_twaps();
            assert!(gate.reconcile_blocking());
            gate.set_reconcile_blocking(false);
            ctx.record_twap_evidence(&[]);
            ctx.guard_unclaimed_twaps();
            assert!(gate.reconcile_blocking());
            for scope in [None, Some(id)] {
                assert!(
                    ctx.verify_nuke_twaps(&HashMap::new(), scope, ctx.twap_observation())
                        .is_err()
                );
            }
        });
    }
}

#[test]
fn archived_exact_children_are_idempotent_but_not_partial_or_mutated_copies() {
    for field in [
        "oid", "time", "tid", "side", "qty", "start", "price", "count", "partial",
    ] {
        with_book(async |ctx, id| {
            let mut row = completed(1);
            let mut child = row.slices[0];
            child.qty /= Decimal::TWO;
            row.slices[0] = child;
            child.tid += 1;
            child.start_position = child.qty;
            row.slices.push(child);
            ctx.apply_twap_snapshot(certify(ctx, id, vec![row.clone()], 2).await);
            ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
            row.slices.reverse();
            ctx.execution.twaps.borrow_mut().observe_slices(&row);
            ctx.apply_twap_snapshot(certify(ctx, id, vec![row.clone()], 2).await);
            ctx.apply_twap_snapshot(certify(ctx, id, vec![], 2).await);
            let mut book = ctx.execution.twaps.borrow_mut();
            assert!(book.conflicts.is_empty());
            assert_eq!(book.progress[&1].highest.slices.capacity(), 0);
            assert_eq!(book.position_basis["BTC"].net, Decimal::new(2, 3));
            match field {
                "oid" => row.slices[0].oid += 1,
                "time" => row.slices[0].time += 1,
                "tid" => row.slices[0].tid += 1,
                "side" => row.slices[0].side = OrderSide::Sell,
                "qty" => row.slices[0].qty += Decimal::ONE,
                "start" => row.slices[0].start_position += Decimal::ONE,
                "price" => row.slices[0].price += Decimal::ONE,
                "count" => row.slices.push(child),
                _ => row.slices.truncate(1),
            }
            book.observe_slices(&row);
            book.observe(&[]);
            assert!(book.conflicts.contains(&1), "{field}");
        });
    }
}

#[test]
fn only_a_complete_snapshot_covered_identity_can_void_the_order_alone() {
    with_book(async |ctx, id| {
        let f = open_projection(ctx, id, 903);
        let mut native = f.clone();
        native.event_id = UUID4::new();
        native.trade_id = TradeId::from("4301");
        ctx.node
            .cache
            .borrow_mut()
            .update_order(&OrderEventAny::Filled(native.clone()))
            .unwrap();
        let mut report = OrderStatusReport::new(
            ctx.account_id,
            id,
            Some(f.client_order_id),
            f.venue_order_id,
            Some(f.order_side),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Accepted,
            Quantity::from("0.01000"),
            f.last_qty,
            f.ts_event,
            f.ts_event,
            f.ts_init,
            None,
        );
        report.price = Some(f.last_px);
        let plan = |report: &OrderStatusReport, known, covered| {
            ctx.execution.twaps.borrow().covered_projection_voids(
                &ctx.node.cache.borrow(),
                report,
                |fill| known && fill.event_id == native.event_id,
                |_| covered,
            )
        };
        assert!(plan(&report, false, true).is_none());
        assert!(plan(&report, true, false).is_none());
        let corrections = plan(&report, true, true).unwrap();
        assert!(
            matches!(corrections.as_slice(), [OrderEventAny::FillVoided(v)]
            if v.trade_id == native.trade_id && v.causation_id == Some(report.report_id)
                && v.voided_qty == native.last_qty && v.reconciliation && v.is_reopened)
        );
        report.filled_qty = Quantity::from("0.00150");
        assert!(plan(&report, true, true).is_none());
        report.filled_qty = Quantity::from("0.00050");
        assert!(plan(&report, true, true).is_none());
        let cache = ctx.node.cache.borrow();
        assert_eq!(
            cache.order(&f.client_order_id).unwrap().trade_ids().len(),
            2
        );
    });
}

#[test]
fn closed_projection_keeps_only_a_report_proving_compensation() {
    use nautilus_model::events::OrderFillVoided;
    with_book(async |ctx, id| {
        let pure = open_projection(ctx, id, 901);
        close_projection(ctx, &pure);
        let f = open_projection(ctx, id, 902);
        let mut native = f.clone();
        native.event_id = UUID4::new();
        native.trade_id = TradeId::from("4301");
        let report = OrderStatusReport::new(
            ctx.account_id,
            id,
            Some(f.client_order_id),
            f.venue_order_id,
            Some(f.order_side),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::PartiallyFilled,
            Quantity::from("0.01000"),
            f.last_qty,
            f.ts_event,
            f.ts_event,
            f.ts_init,
            None,
        );
        let mut void = OrderFillVoided::new(
            ctx.trader_id,
            f.strategy_id,
            id,
            f.client_order_id,
            f.venue_order_id,
            ctx.account_id,
            "rollback".into(),
            native.trade_id,
            f.last_qty,
            None,
            f.order_side,
            f.order_type,
            f.last_px,
            f.currency,
            f.liquidity_side,
            f.position_id,
            None,
            None,
            UUID4::new(),
            f.ts_event,
            f.ts_init,
            true,
            true,
        );
        void.causation_id = Some(report.report_id);
        {
            let mut cache = ctx.node.cache.borrow_mut();
            cache
                .update_order(&OrderEventAny::Filled(native.clone()))
                .unwrap();
            cache
                .update_order(&OrderEventAny::FillVoided(void))
                .unwrap();
            let mut mass = image(ctx, id, 0);
            mass.add_order_reports(vec![report]);
            ctx.execution
                .twaps
                .borrow_mut()
                .record_projection_reports(&cache, &mass);
        }
        close_projection(ctx, &f);
        let check = || {
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&f.client_order_id).unwrap();
            let book = ctx.execution.twaps.borrow();
            assert_eq!(
                book.projection_identities(&order, |fill| fill.event_id == native.event_id),
                HashSet::from([f.event_id, native.event_id])
            );
            assert!(book.projection_identities(&order, |_| false).is_empty());
        };
        check();
        for _ in 0..2 {
            ctx.apply_twap_snapshot(certify(ctx, id, vec![], 2).await);
            assert!(
                !ctx.execution
                    .twaps
                    .borrow()
                    .projections
                    .contains_key(&pure.event_id)
            );
            check();
        }
    });
}

#[test]
fn archived_endpoint_needs_an_exact_bridge_before_the_next_child() {
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        let mut omitted = stage_history(ctx, vec![]).await.unwrap();
        assert!(
            ctx.verify_twap_positions(&mut omitted, &image(ctx, id, 4))
                .is_err()
        );
        assert!(
            ctx.verify_nuke_twaps(&HashMap::new(), None, ctx.twap_observation())
                .is_err()
        );
        let book = ctx.execution.twaps.borrow();
        let mut ledger = SliceLedger::default();
        ledger.add(&completed(3), None).unwrap();
        let mut ordinary = OrdinaryFills::default();
        ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
        assert!(ledger.verify("BTC", &mut ordinary, None).is_err());
        let key = FillKey::child(&completed(2), 0);
        ordinary.executions.push((key, key.qty));
        ordinary.trades.insert(key, 1);
        ordinary.totals.insert(ClientOrderId::from("43"), key.qty);
        ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
        let replay = ledger.verify("BTC", &mut ordinary, None).unwrap().unwrap();
        assert_eq!(replay.net, Decimal::new(6, 3));
        assert_eq!(
            book.position_basis["BTC"]
                .ordinary_delta(&ordinary)
                .unwrap(),
            key.qty
        );
        ordinary.executions[0].1 = Decimal::ZERO;
        assert!(ledger.verify("BTC", &mut ordinary, None).is_err());
    });
}

#[test]
fn a_new_submission_cannot_reset_an_archived_net_without_evidence() {
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        assert!(
            ctx.submission_basis(id, "BTC", Decimal::ZERO, None, 2004)
                .is_err()
        );
        let basis = ctx
            .submission_basis(id, "BTC", Decimal::new(2, 3), None, 2004)
            .unwrap();
        let mut next = completed(2);
        next.slices[0].time = 2005;
        next.slices[0].start_position = Decimal::ZERO;
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert("BTC".into(), basis);
        let mut gap = stage_history(ctx, vec![next]).await.unwrap();
        assert!(
            ctx.verify_twap_positions(&mut gap, &image(ctx, id, 4))
                .is_err()
        );
    });
}

#[test]
fn local_submission_separates_old_ordinary_timestamps_from_the_retained_child() {
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        let verified = ctx
            .submission_basis(id, "BTC", Decimal::new(2, 3), None, 2003)
            .unwrap();
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert("BTC".into(), verified);
        let book = ctx.execution.twaps.borrow();
        let buy = FillKey::child(&completed(2), 0);
        let sell = FillKey {
            oid: 90001,
            tid: 90001,
            side: OrderSide::Sell,
            ..buy
        };
        let mut ordinary = OrdinaryFills::default();
        for key in [buy, sell] {
            ordinary.executions.push((key, buy.qty));
            ordinary.trades.insert(key, 1);
            ordinary.totals.insert(
                ClientOrderId::from(key.oid.to_string().as_str()),
                key.signed(),
            );
        }
        let local = book.position_basis["BTC"].local.as_ref().unwrap();
        let mut row = completed(2);
        row.slices[0].oid = 3;
        row.slices[0].tid = 3;
        row.slices[0].time = 2004;
        let mut ledger = SliceLedger::default();
        ledger.add(&row, Some(local)).unwrap();
        ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
        assert!(ledger.verify("BTC", &mut ordinary, None).is_err());
        // Both new orders claim to start at 0.002. The verified send
        // alone cannot make either execution follow the other.
        assert!(ledger.verify("BTC", &mut ordinary, Some(local)).is_err());
        // Supply the missing sell boundary for the positive control.
        // The private round trip now runs 0.002 -> 0.004 -> 0.002,
        // then the retained child can advance the account to 0.004.
        ordinary.executions[1].1 = buy.qty + buy.signed();
        ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
        let replay = ledger
            .verify("BTC", &mut ordinary, Some(local))
            .unwrap()
            .unwrap();
        assert_eq!(replay.net, Decimal::new(4, 3));
        assert_eq!(ordinary.trades.len(), 2);
        assert_eq!(ordinary.totals.len(), 2);
        assert_eq!(ordinary.executions.len(), 2);
        drop(book);
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .get_mut("BTC")
            .unwrap()
            .ordinary
            .executions
            .push((buy, buy.qty));
        ordinary.executions[0].1 = Decimal::ZERO;
        assert!(
            ledger
                .check_archive(&ctx.execution.twaps.borrow(), "BTC", &mut ordinary)
                .is_err()
        );
    });
}

#[test]
fn new_private_fills_must_connect_even_when_the_venue_clock_precedes_the_send() {
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        let basis = ctx
            .submission_basis(id, "BTC", Decimal::new(2, 3), None, 2030)
            .unwrap();
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert("BTC".into(), basis);
        let book = ctx.execution.twaps.borrow();
        let local = book.position_basis["BTC"].local.as_ref();
        let mut pending = active(42);
        pending.started_at_ms = 2030;
        let mut ledger = SliceLedger::default();
        ledger.add(&pending, local).unwrap();
        for time in [2005, 2030, 2035] {
            let mut key = FillKey::child(&completed(2), 0);
            key.time = time;
            key.oid = 43;
            key.tid = 4301;
            let cid = ClientOrderId::from("imported");
            let mut ordinary = OrdinaryFills::default();
            ordinary.external.insert(cid);
            ordinary.totals.insert(cid, key.qty);
            ordinary.trades.insert(key, 1);
            ordinary.executions.push((key, Decimal::new(9, 3)));
            ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
            assert!(
                ledger.verify("BTC", &mut ordinary, local).is_err(),
                "{time}"
            );
            // Keep the disputed execution unchanged. Only a complete
            // bridge from the last authenticated net may connect it.
            let bridge = FillKey {
                time: time - 1,
                oid: 41,
                tid: 4101,
                qty: Decimal::new(7, 3),
                ..key
            };
            let other = ClientOrderId::from("prior-private");
            ordinary.totals.insert(other, bridge.qty);
            ordinary.external.insert(other);
            ordinary.trades.insert(bridge, 1);
            ordinary.executions.push((bridge, key.qty));
            ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
            assert_eq!(
                ledger
                    .verify("BTC", &mut ordinary, local)
                    .unwrap()
                    .unwrap()
                    .net,
                Decimal::new(11, 3)
            );

            // Independent control with no missing intermediate trade.
            ordinary.executions.pop();
            ordinary.trades.remove(&bridge);
            ordinary.totals.remove(&other);
            ordinary.external.remove(&other);
            ordinary.executions[0].1 = key.qty;
            ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
            let end = ledger.verify("BTC", &mut ordinary, local).unwrap().unwrap();
            assert_eq!(end.net, key.qty * Decimal::TWO);
            let mut row = completed(3);
            row.slices[0].time = 2040;
            let mut after = SliceLedger::default();
            after.add(&row, local).unwrap();
            after.check_archive(&book, "BTC", &mut ordinary).unwrap();
            assert_eq!(
                after
                    .verify("BTC", &mut ordinary, local)
                    .unwrap()
                    .unwrap()
                    .net,
                Decimal::new(6, 3)
            );
        }
    });
}

#[test]
fn certified_instances_are_matched_by_identity_start_and_count_not_send_time() {
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        let mut basis = ctx
            .submission_basis(id, "BTC", Decimal::new(2, 3), None, 2003)
            .unwrap();
        let mut key = FillKey::child(&completed(2), 0);
        key.time = 2003;
        let cid = ClientOrderId::from("43");
        let qty = key.qty;
        let opening = qty * Decimal::TWO;
        basis.net = opening;
        basis.local.as_mut().unwrap().submissions[0].net = opening;
        basis.ordinary.verified_opening = Some((2003, opening));
        basis.ordinary.executions.push((key, qty));
        basis.ordinary.trades.insert(key, 1);
        basis.ordinary.totals.insert(cid, qty);
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert("BTC".into(), basis);
        let later = FillKey {
            oid: 44,
            tid: 4401,
            ..key
        };
        let mut current = OrdinaryFills {
            executions: vec![(later, opening), (key, qty)],
            trades: HashMap::from([(later, 1), (key, 1)]),
            ..Default::default()
        };
        current.totals.insert(cid, qty);
        current.totals.insert(ClientOrderId::from("44"), qty);
        let row = completed(4);
        let mut ledger = SliceLedger::default();
        ledger.add(&row, None).unwrap();
        {
            let book = ctx.execution.twaps.borrow();
            let local = book.position_basis["BTC"].local.as_ref();
            ledger.check_archive(&book, "BTC", &mut current).unwrap();
            // The very same ordinary instance can subsequently acquire
            // a TWAP parent. Neither stream can spend it twice.
            let mut copy = completed(2);
            copy.slices[0].time = key.time;
            let mut overlap = SliceLedger::default();
            overlap.add(&copy, local).unwrap();
            overlap.add(&row, local).unwrap();
            assert_eq!(
                overlap
                    .verify("BTC", &mut current, local)
                    .unwrap()
                    .unwrap()
                    .net,
                Decimal::new(8, 3)
            );
            assert_eq!(current.overlap, qty);
            copy.slices[0].start_position = Decimal::ZERO;
            let mut wrong = SliceLedger::default();
            wrong.add(&copy, local).unwrap();
            assert!(wrong.verify("BTC", &mut current, local).is_err());
            assert_eq!(
                ledger
                    .verify("BTC", &mut current, local)
                    .unwrap()
                    .unwrap()
                    .net,
                Decimal::new(8, 3)
            );
        }
        // Carry the new ordinary image across a commit. Later arrivals do
        // not become part of the opening on the subsequent read.
        current.executions.reverse();
        let mut next = OrdinaryFills {
            executions: current.executions.clone(),
            trades: current.trades.clone(),
            totals: current.totals.clone(),
            ..Default::default()
        };
        ledger
            .check_archive(&ctx.execution.twaps.borrow(), "BTC", &mut current)
            .unwrap();
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .get_mut("BTC")
            .unwrap()
            .ordinary = current;
        let book = ctx.execution.twaps.borrow();
        let local = book.position_basis["BTC"].local.as_ref();
        ledger.check_archive(&book, "BTC", &mut next).unwrap();
        assert_eq!(
            ledger.verify("BTC", &mut next, local).unwrap().unwrap().net,
            Decimal::new(8, 3)
        );
        next.executions.push((key, qty));
        next.trades.insert(key, 2);
        ledger.check_archive(&book, "BTC", &mut next).unwrap();
        assert!(ledger.verify("BTC", &mut next, local).is_err());
        next.executions.retain(|(k, _)| *k != key);
        assert!(ledger.check_archive(&book, "BTC", &mut next).is_err());
    });
}

#[test]
fn an_unresolved_resting_projection_cannot_move_the_archive_endpoint() {
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        let projected = open_projection(ctx, id, 43);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 3).await);
        {
            let book = ctx.execution.twaps.borrow();
            assert!(!book.progress[&1].archived);
            assert!(book.projections.contains_key(&projected.event_id));
            let mut ledger = SliceLedger::default();
            ledger.add(&book.progress[&1].highest, None).unwrap();
            let real = FillKey {
                oid: 43,
                time: 2010,
                tid: 4301,
                side: OrderSide::Buy,
                qty: projected.last_qty.as_decimal(),
            };
            let mut now = ctx.collect_ordinary(id, None, "BTC", None).unwrap();
            now.executions.push((real, Decimal::new(3, 3)));
            now.trades.insert(real, 1);
            assert!(ledger.verify("BTC", &mut now, None).is_err());
            now.executions[0].1 = Decimal::new(2, 3);
            assert_eq!(
                ledger.verify("BTC", &mut now, None).unwrap().unwrap().net,
                Decimal::new(3, 3)
            );
        }
        close_projection(ctx, &projected);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 3).await);
        let book = ctx.execution.twaps.borrow();
        assert!(book.progress[&1].archived);
        assert!(book.projections.is_empty());
    });
}

#[test]
fn rejected_and_cancelled_reads_invalidate_concurrent_reads_and_staged_snapshots() {
    use super::sync::EvidenceRead;
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        let old = outside_snapshot(ctx, id, 2).await;
        let overlap = EvidenceRead::begin(ctx);
        ctx.execution.twaps.borrow_mut().slice_read = Some(SliceRead {
            visible: HashSet::new(),
            at: Instant::now(),
            connection: 1,
            revision: 1,
            retried: false,
        });
        drop(EvidenceRead::begin(ctx));
        assert!(ctx.risk_gate().reconcile_blocking());
        assert!(ctx.execution.twaps.borrow().slice_read.is_none());
        assert!(!ctx.twap_snapshot_current(&old));
        assert!(overlap.finish().is_err());
        ctx.apply_twap_snapshot(old);
        assert!(!ctx.execution.twaps.borrow().progress[&1].archived);
        assert!(ctx.execution.twaps.borrow().conflicts.is_empty());
        // A later successful read is usable when no contradiction was proven.
        EvidenceRead::begin(ctx).finish().unwrap();
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        assert!(ctx.execution.twaps.borrow().progress[&1].archived);
    });
}

#[test]
fn rejected_window_contradictions_survive_absence_reconnect_and_old_commits() {
    for parent in [1, 82] {
        with_book(async |ctx, id| {
            ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
            ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
            let old = certify(ctx, id, vec![], 2).await;
            ctx.risk_gate().set_reconcile_blocking(false);
            ctx.record_window_conflict(parent);
            assert!(ctx.risk_gate().reconcile_blocking());
            assert!(!ctx.twap_snapshot_current(&old));
            ctx.apply_twap_snapshot(old);
            for rows in [vec![], vec![completed(1)], vec![]] {
                let mut read = stage_history(ctx, rows).await.unwrap();
                assert!(
                    ctx.verify_twap_positions(&mut read, &image(ctx, id, 2))
                        .is_err()
                );
                for scope in [Some(id), None] {
                    assert!(
                        ctx.verify_nuke_twaps(
                            &HashMap::from([(id, Decimal::new(2, 3))]),
                            scope,
                            ctx.twap_observation()
                        )
                        .is_err()
                    );
                }
            }
            assert!(ctx.execution.twaps.borrow().conflicts.contains(&parent));
        });
    }
}

#[test]
fn same_millisecond_ordinary_reversals_must_link_each_execution_after_submission() {
    with_book(async |ctx, id| {
        let mut exit = completed(2);
        exit.side = OrderSide::Sell;
        exit.slices[0].side = exit.side;
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1), exit], 0).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 0).await);
        let basis = ctx
            .submission_basis(id, "BTC", Decimal::ZERO, None, 2030)
            .unwrap();
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert("BTC".into(), basis);
        let book = ctx.execution.twaps.borrow();
        assert!(book.progress.values().all(|p| p.archived));
        let local = book.position_basis["BTC"].local.as_ref();
        for filled in [false, true] {
            let mut parent = if filled { completed(42) } else { active(42) };
            parent.started_at_ms = 2030;
            if filled {
                parent.slices[0].start_position = Decimal::ZERO;
            }
            let mut ledger = SliceLedger::default();
            ledger.add(&parent, local).unwrap();
            let qty = parent.quantity;
            for time in [2005, 2030, 2035] {
                let buy = FillKey {
                    oid: 90000,
                    tid: 90000,
                    time,
                    qty,
                    side: OrderSide::Buy,
                };
                let sell = FillKey {
                    oid: 90001,
                    tid: 90001,
                    side: OrderSide::Sell,
                    ..buy
                };
                for reverse in [false, true] {
                    for (buy_start, sell_start) in [
                        (Decimal::ZERO, Decimal::ZERO),
                        (Decimal::ZERO, qty),
                        (-qty, Decimal::ZERO),
                    ] {
                        let mut ordinary = OrdinaryFills::default();
                        for (key, start) in [(buy, buy_start), (sell, sell_start)] {
                            ordinary.executions.push((key, start));
                            ordinary.trades.insert(key, 1);
                            ordinary.totals.insert(
                                ClientOrderId::from(key.oid.to_string().as_str()),
                                key.signed(),
                            );
                        }
                        if reverse {
                            ordinary.executions.reverse();
                        }
                        ledger.check_archive(&book, "BTC", &mut ordinary).unwrap();
                        let result = ledger.verify("BTC", &mut ordinary, local);
                        if buy_start == sell_start {
                            assert!(
                                result.is_err(),
                                "shared start at {time}, filled={filled}, reverse={reverse}: {result:?}"
                            );
                        } else {
                            let end = result.unwrap().unwrap();
                            assert_eq!(end.net, parent.executed_quantity);
                            assert_eq!(ordinary.executions.len(), 2);
                            assert!(ordinary.overlap.is_zero());
                        }
                    }
                }
            }
        }
    });
}

#[test]
fn scoped_emergency_rejects_unverified_or_conflicting_evidence_on_other_markets() {
    for conflict in [false, true] {
        with_book(async |ctx, id| {
            let mut eth = completed(99);
            eth.coin = "ETH".into();
            if conflict {
                eth.executed_quantity = Decimal::ZERO;
                eth.slices.clear();
                ctx.record_twap_evidence(&[eth.clone()]);
                eth.randomize = !eth.randomize;
            }
            ctx.record_twap_evidence(&[eth]);
            ctx.record_twap_evidence(&[]);
            let obs = ctx.twap_observation();
            assert!(
                ctx.verify_nuke_twaps(&HashMap::new(), Some(id), obs)
                    .is_err()
            );
        });
    }
}

fn cached_close(
    ctx: &LiveNodeContext,
    id: InstrumentId,
    qty: Quantity,
    last: Quantity,
) -> (OrderAny, OrderFilled) {
    use nautilus_model::orders::MarketOrder;
    let mut f = projected_fill(ctx, id, 90001);
    f.order_type = OrderType::Market;
    f.order_side = OrderSide::Sell;
    f.reconciliation = false;
    f.last_qty = last;
    let mut order = OrderAny::Market(MarketOrder::new(
        ctx.trader_id,
        f.strategy_id,
        id,
        f.client_order_id,
        f.order_side,
        qty,
        TimeInForce::Ioc,
        UUID4::new(),
        f.ts_init,
        true,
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
    order
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            ctx.trader_id,
            f.strategy_id,
            id,
            f.client_order_id,
            f.venue_order_id,
            ctx.account_id,
            UUID4::new(),
            f.ts_event,
            f.ts_init,
            false,
        )))
        .unwrap();
    order.apply(OrderEventAny::Filled(f.clone())).unwrap();
    (order, f)
}

#[test]
fn emergency_cannot_infer_a_full_close_from_totals_without_native_fill_evidence() {
    with_book(async |ctx, id| {
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        let basis = ctx
            .submission_basis(id, "BTC", Decimal::new(2, 3), None, 2003)
            .unwrap();
        ctx.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert("BTC".into(), basis);
        let mut next = completed(2);
        next.slices[0].time = 2004;
        ctx.apply_twap_snapshot(certify(ctx, id, vec![next], 4).await);
        let qty = Quantity::from("0.00400");
        let (order, f) = cached_close(ctx, id, qty, qty);
        ctx.node
            .cache
            .borrow_mut()
            .add_order(order, f.position_id, None, false)
            .unwrap();
        let now = ctx.collect_ordinary(id, None, "BTC", None).unwrap();
        assert_eq!(now.totals[&f.client_order_id], -qty.as_decimal());
        assert!(now.executions.is_empty());
        for scope in [Some(id), None] {
            assert!(
                ctx.verify_nuke_twaps(&HashMap::new(), scope, ctx.twap_observation())
                    .is_err()
            );
        }
    });
}

#[test]
fn emergency_close_receipt_requires_exact_owner_order_and_complete_fill() {
    use crate::nuke_manager::SubmittedClose;
    with_book(async |ctx, id| {
        let qty = Quantity::from("0.00600");
        let (order, fill) = cached_close(ctx, id, qty, qty);
        let receipt = SubmittedClose {
            attempt: 0,
            cid: fill.client_order_id,
            position_id: fill.position_id.unwrap(),
            opening_order_id: ClientOrderId::from("BTC-open"),
            strategy_id: fill.strategy_id,
            instrument_id: id,
            position_side: OrderSide::Buy,
            qty: qty.as_decimal(),
        };
        let mut basis = PositionBasis {
            net: receipt.qty,
            ordinary: OrdinaryFills::default(),
            local: None,
            folded: None,
            owner: Some(ReductionOwner {
                retired: HashSet::from([42]),
                pid: receipt.position_id,
                opening: receipt.opening_order_id,
                since_ns: 1,
                adjustment: Decimal::new(-2, 3),
                last_repair: None,
            }),
        };
        assert!(receipt.matches_execution(&basis, &order, &fill));
        for foreign in [
            SubmittedClose {
                cid: ClientOrderId::from("prior-close"),
                ..receipt
            },
            SubmittedClose {
                position_id: PositionId::from("wrong-pid"),
                ..receipt
            },
            SubmittedClose {
                opening_order_id: ClientOrderId::from("another-opening"),
                ..receipt
            },
            SubmittedClose {
                strategy_id: StrategyId::from("S-OTHER"),
                ..receipt
            },
            SubmittedClose {
                instrument_id: InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
                ..receipt
            },
            SubmittedClose {
                position_side: OrderSide::Sell,
                ..receipt
            },
            SubmittedClose {
                qty: Decimal::new(3, 3),
                ..receipt
            },
        ] {
            assert!(!foreign.matches_execution(&basis, &order, &fill));
        }
        let mut imported = fill.clone();
        imported.reconciliation = true;
        assert!(!receipt.matches_execution(&basis, &order, &imported));
        let mut unassigned = fill.clone();
        unassigned.position_id = None;
        assert!(!receipt.matches_execution(&basis, &order, &unassigned));
        let (partial, part) = cached_close(ctx, id, qty, Quantity::from("0.00300"));
        assert!(!receipt.matches_execution(&basis, &partial, &part));
        basis.ordinary.totals.insert(receipt.cid, -receipt.qty);
        assert!(!receipt.matches_execution(&basis, &order, &fill));
        basis.ordinary.totals.clear();
        basis.owner = None;
        assert!(!receipt.matches_execution(&basis, &order, &fill));
    });
}

fn terminal_at_2000() -> VenueTwap {
    VenueTwap {
        status: "terminated".into(),
        updated_at_ms: 2000,
        ..active(42)
    }
}

fn review_verification_with_later_twap_status(status: &str) {
    with_book(async |ctx, id| {
        let end = terminal_at_2000();
        let mut snapshot = stage_history(ctx, vec![end.clone()]).await.unwrap();
        let before = ctx.twap_observation();
        let net = HashMap::from([(id, Decimal::ZERO)]);
        ctx.verify_nuke_twaps(&net, Some(id), before).unwrap();
        let row = VenueTwap {
            status: status.into(),
            updated_at_ms: 2300,
            ..end.clone()
        };
        ctx.record_twap_evidence(std::slice::from_ref(&row));
        ctx.guard_unclaimed_twaps();
        ctx.execution.twaps.borrow_mut().observe_slices(&row);
        assert!(!ctx.twap_snapshot_current(&snapshot));
        assert!(
            ctx.verify_nuke_twaps(&net, Some(id), before)
                .unwrap_err()
                .contains("progress changed")
        );
        for history in [vec![], vec![end]] {
            ctx.record_twap_evidence(&history);
            let after = ctx.twap_observation();
            for scope in [Some(id), None] {
                assert!(ctx.verify_nuke_twaps(&net, scope, after).is_err());
                assert!(
                    ctx.verify_nuke_with_submissions(&net, scope, after, &[])
                        .is_err()
                );
            }
            assert!(
                ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, 0))
                    .is_err()
            );
        }
    });
}

#[test]
fn review_twap_later_active_should_prevent_verification() {
    review_verification_with_later_twap_status("activated");
}

#[test]
fn review_twap_later_unknown_should_prevent_verification() {
    review_verification_with_later_twap_status("unknown");
}

#[test]
fn review_twap_controls() {
    // Independent controls: activation at 2300 would refute an end at 2000.
    for (row, expected) in [(active(42), false), (terminal_at_2000(), true)] {
        with_book(async move |ctx, id| {
            let net = HashMap::from([(id, Decimal::ZERO)]);
            let later = VenueTwap {
                updated_at_ms: 2300,
                ..row.clone()
            };
            ctx.record_twap_evidence(&[row, later]);
            let obs = ctx.twap_observation();
            assert_eq!(ctx.verify_nuke_twaps(&net, Some(id), obs).is_ok(), expected);
            assert_eq!(
                ctx.verify_nuke_with_submissions(&net, None, obs, &[])
                    .is_ok(),
                expected
            );
        });
    }
}

#[test]
fn terminal_contradictions_latch_without_overwriting_progress() {
    let unit = Decimal::new(1, 3);
    for qty in [Decimal::ZERO, unit] {
        let end = VenueTwap {
            executed_quantity: qty,
            ..terminal_at_2000()
        };
        for (status, time, executed) in [
            ("activated", 2001, qty),
            ("activated", 2001, qty + unit),
            ("unknown", 2001, qty),
            ("unknown", 2001, qty + unit),
            ("unknown", 2000, qty),
            ("activated", 2000, qty + unit),
            ("activated", 1999, qty + unit),
            ("unknown", 1999, qty + unit),
            ("finished", 1999, qty),
            ("error", 2000, qty),
            ("stopped", 2001, qty),
        ] {
            let mut book = TwapBook::default();
            book.observe(std::slice::from_ref(&end));
            let before = book.observation;
            book.observe(&[VenueTwap {
                updated_at_ms: time,
                status: status.into(),
                executed_quantity: executed,
                ..end.clone()
            }]);
            assert_eq!(book.observation, before + 1, "{status}@{time} {executed}");
            book.observe(std::slice::from_ref(&end));
            assert_eq!(book.invalid_window, Some(42));
            assert!(book.conflicts.contains(&42));
            assert_eq!(book.progress[&42].highest, end);
        }
    }
}

#[test]
fn terminal_replays_preserve_progress_and_allow_same_status_updates() {
    let mut end = terminal_at_2000();
    end.updated_at_ms += 1;
    end.executed_quantity = Decimal::new(1, 3);
    for (status, time) in [
        ("activated", 1999),
        ("unknown", 1999),
        ("activated", 2000),
        ("terminated", 1999),
    ] {
        for executed in [Decimal::ZERO, end.executed_quantity] {
            // A replay must be covered by every terminal, including the
            // first one. Do not mix independent histories in this control.
            let mut book = TwapBook::default();
            book.observe(&[VenueTwap {
                executed_quantity: executed,
                ..terminal_at_2000()
            }]);
            book.observe(std::slice::from_ref(&end));
            let before = book.observation;
            book.observe(&[VenueTwap {
                updated_at_ms: time,
                status: status.into(),
                executed_quantity: executed,
                ..end.clone()
            }]);
            assert_eq!(book.observation, before);
            assert_eq!(book.progress[&42].highest, end);
            assert!(book.conflicts.is_empty() && book.invalid_window.is_none());
        }
    }
}

#[test]
fn separate_control_histories_would_conflict_on_one_plan() {
    let unit = Decimal::new(1, 3);
    let first = terminal_at_2000();
    let later = VenueTwap {
        updated_at_ms: 2300,
        ..active(42)
    };
    let filled = VenueTwap {
        updated_at_ms: 2001,
        executed_quantity: unit,
        ..first.clone()
    };
    let mut book = TwapBook::default();
    book.observe(&[active(42), later.clone()]);
    book.observe(&[
        first.clone(),
        VenueTwap {
            status: "terminated".into(),
            ..later
        },
    ]);
    assert_eq!(book.invalid_window, Some(42));
    assert!(book.conflicts.contains(&42));
    for (status, time) in [("activated", 1999), ("unknown", 1999), ("activated", 2000)] {
        let mut book = TwapBook::default();
        book.observe(&[first.clone(), filled.clone()]);
        assert_eq!(book.progress[&42].highest, filled);
        assert!(book.conflicts.is_empty() && book.invalid_window.is_none());
        let before = book.observation;
        book.observe(&[VenueTwap {
            status: status.into(),
            updated_at_ms: time,
            ..filled.clone()
        }]);
        assert_eq!(book.observation, before + 1);
        assert_eq!(book.progress[&42].highest, filled);
        assert!(book.conflicts.contains(&42));
        assert_eq!(book.invalid_window, Some(42));
    }
}

#[test]
fn terminal_changes_are_visible_before_and_after_archival() {
    for archive in [false, true] {
        with_book(async |ctx, id| {
            let end = completed(1);
            ctx.apply_twap_snapshot(certify(ctx, id, vec![end.clone()], 2).await);
            if archive {
                ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
            }
            let mut row = end.clone_without_slices();
            {
                let book = ctx.execution.twaps.borrow();
                assert!(book.terminal.contains(&1));
                assert_eq!(book.progress[&1].archived, archive);
                assert!(!book.changed(std::slice::from_ref(&row)));
                row.status = "unknown".into();
                assert!(book.changed(std::slice::from_ref(&row)));
                row.status = "activated".into();
                row.updated_at_ms += 1;
                assert!(book.changed(std::slice::from_ref(&row)));
            }
            ctx.record_twap_evidence(&[row, end]);
            let book = ctx.execution.twaps.borrow();
            assert!(book.conflicts.contains(&1));
            assert_eq!(book.progress[&1].highest.status, "finished");
        });
    }
}

#[test]
fn terminal_verification_rejects_either_account_conflict_flag() {
    for window in [false, true] {
        with_book(async |ctx, id| {
            let mut snapshot = stage_history(ctx, vec![]).await.unwrap();
            {
                let mut book = ctx.execution.twaps.borrow_mut();
                if window {
                    book.invalid_window = Some(42);
                } else {
                    book.conflicts.insert(42);
                }
            }
            let net = HashMap::new();
            for scope in [Some(id), None] {
                assert!(
                    ctx.verify_nuke_twaps(&net, scope, ctx.twap_observation())
                        .is_err()
                );
            }
            assert!(
                ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, 0))
                    .is_err()
            );
        });
    }
}

#[test]
fn discarded_history_invalidates_old_observations_before_and_after_archival() {
    for archive in [false, true] {
        with_book(async |ctx, id| {
            let end = completed(1);
            ctx.apply_twap_snapshot(certify(ctx, id, vec![end.clone()], 2).await);
            if archive {
                ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
            }
            let mut snapshot = certify(ctx, id, vec![], 2).await;
            let before = ctx.twap_observation();
            let net = HashMap::from([(id, end.quantity)]);
            ctx.verify_nuke_twaps(&net, None, before).unwrap();
            assert_eq!(ctx.execution.twaps.borrow().progress[&1].archived, archive);

            let mut row = end.clone_without_slices();
            row.status = "activated".into();
            ctx.check_terminal_evidence(&row);
            row.status = "unknown".into();
            row.updated_at_ms -= 1;
            ctx.check_terminal_evidence(&row);
            assert_eq!(ctx.twap_observation(), before);

            row.updated_at_ms += 1;
            ctx.check_terminal_evidence(&row);
            assert!(!ctx.twap_snapshot_current(&snapshot));
            assert!(
                ctx.verify_nuke_twaps(&net, None, before)
                    .unwrap_err()
                    .contains("progress changed")
            );
            ctx.record_twap_evidence(&[end]);
            let after = ctx.twap_observation();
            assert!(ctx.verify_nuke_twaps(&net, Some(id), after).is_err());
            assert!(
                ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, 2))
                    .is_err()
            );
            let book = ctx.execution.twaps.borrow();
            assert_eq!(book.invalid_window, Some(1));
            assert!(book.conflicts.contains(&1));
            assert_eq!(book.progress[&1].highest.status, "finished");
        });
    }
}

#[test]
fn discarded_history_only_checks_the_same_known_terminal() {
    let mut row = active(42);
    row.status = "unknown".into();
    row.updated_at_ms = 2000;
    row.executed_quantity = row.quantity;
    with_book(async |ctx, _| {
        ctx.check_terminal_evidence(&row);
        assert!(ctx.execution.twaps.borrow().progress.is_empty());
        ctx.record_twap_evidence(&[active(42)]);
        let before = ctx.twap_observation();
        ctx.check_terminal_evidence(&row);
        assert_eq!(ctx.twap_observation(), before);
        assert_eq!(
            ctx.execution.twaps.borrow().progress[&42].highest,
            active(42)
        );

        let end = terminal_at_2000();
        ctx.record_twap_evidence(std::slice::from_ref(&end));
        row.started_at_ms += 1;
        ctx.check_terminal_evidence(&row);
        assert!(ctx.execution.twaps.borrow().invalid_window.is_none());
        row.started_at_ms = end.started_at_ms;
        row.status = "activated".into();
        row.updated_at_ms -= 1;
        ctx.check_terminal_evidence(&row);
        let book = ctx.execution.twaps.borrow();
        assert_eq!(book.invalid_window, Some(42));
        assert_eq!(book.progress[&42].highest, end);
    });
}

// Keep a verified snapshot between a later terminal update and an older active event.
fn r3_observation(discarded: bool, larger: bool, replay: bool) {
    with_book(async |ctx, id| {
        let mut latest = if larger {
            completed(1)
        } else {
            terminal_at_2000()
        };
        latest.updated_at_ms = 2010;
        latest.status = "terminated".into();
        let mut original = latest.clone_without_slices();
        original.updated_at_ms = 2000;
        original.executed_quantity = Decimal::ZERO;
        original.executed_notional = Decimal::ZERO;
        ctx.record_twap_evidence(std::slice::from_ref(&original));
        let at_end = ctx.twap_observation();
        let mut snapshot = stage_history(ctx, vec![latest.clone()]).await.unwrap();
        let before = ctx.twap_observation();
        let net = HashMap::from([(id, latest.executed_quantity)]);
        ctx.verify_nuke_twaps(&net, Some(id), before).unwrap();
        let mut row = original.clone();
        row.status = "activated".into();
        row.updated_at_ms = if larger {
            1999
        } else if replay {
            2000
        } else {
            2005
        };
        if larger && !replay {
            row.executed_quantity = Decimal::new(1, 3);
        }
        if discarded {
            ctx.check_terminal_evidence(&row);
        } else {
            ctx.record_twap_evidence(&[row]);
        }
        let after = ctx.twap_observation();
        let current = ctx.twap_snapshot_current(&snapshot);
        let old = ctx.verify_nuke_twaps(&net, Some(id), before);
        ctx.record_twap_evidence(&[latest]);
        let now = ctx.twap_observation();
        let retry = ctx.verify_nuke_twaps(&net, None, now);
        let ordinary =
            ctx.verify_twap_positions(&mut snapshot, &image(ctx, id, if larger { 2 } else { 0 }));
        let book = ctx.execution.twaps.borrow();
        assert!(before > at_end);
        assert_eq!(book.conflicts.contains(&original.twap_id), !replay);
        assert_eq!(book.invalid_window, (!replay).then_some(original.twap_id));
        assert_eq!(now, after);
        assert_eq!(current, replay);
        assert_eq!(old.is_ok(), replay);
        assert_eq!(retry.is_ok(), replay);
        assert_eq!(ordinary.is_ok(), replay);
        assert_eq!(book.invalid_window.is_none(), replay);
        assert_eq!(before == after, replay);
    });
}

#[test]
fn r3_selected_time() {
    r3_observation(false, false, false);
}
#[test]
fn r3_discarded_time() {
    r3_observation(true, false, false);
}
#[test]
fn r3_selected_quantity() {
    r3_observation(false, true, false);
}
#[test]
fn r3_discarded_quantity() {
    r3_observation(true, true, false);
}
#[test]
fn r3_observation_controls() {
    for discarded in [true, false] {
        for larger in [true, false] {
            r3_observation(discarded, larger, true);
        }
    }
}

#[test]
fn parent_facts_are_order_independent_across_reads() {
    let unit = Decimal::new(1, 3);
    let row = |status: &str, updated_at_ms, executed_quantity| VenueTwap {
        status: status.into(),
        updated_at_ms,
        executed_quantity,
        ..terminal_at_2000()
    };
    // The first terminal constrains every replay, even if the latest
    // terminal would cover it. Also check interior and equal-time drops.
    for (status, time, qty, conflict) in [
        ("unknown", 2000, Decimal::ZERO, true),
        ("activated", 2005, Decimal::ZERO, true),
        ("activated", 1999, unit, true),
        ("activated", 2000, unit, true),
        ("activated", 2000, Decimal::ZERO, false),
        ("unknown", 1999, Decimal::ZERO, false),
        ("terminated", 1998, Decimal::ZERO, false),
        ("terminated", 1998, unit, true),
        ("terminated", 2000, unit, true),
        ("terminated", 2005, unit * Decimal::TWO, true),
        ("terminated", 2010, Decimal::ZERO, true),
        ("terminated", 2011, Decimal::ZERO, true),
        ("terminated", 2005, unit, false),
        ("stopped", 2011, Decimal::ZERO, true),
    ] {
        let facts = [
            row("terminated", 2000, Decimal::ZERO),
            row("terminated", 2010, unit),
            row("activated", 1998, Decimal::ZERO),
            row(status, time, qty),
        ];
        for i in 0..4 {
            for j in (0..4).filter(|&j| j != i) {
                for k in (0..4).filter(|&k| k != i && k != j) {
                    let order = [i, j, k, 6 - i - j - k];
                    let mut book = TwapBook::default();
                    for index in order {
                        book.observe(std::slice::from_ref(&facts[index]));
                    }
                    assert_eq!(
                        book.invalid_window == Some(42),
                        conflict,
                        "{facts:?} {order:?}"
                    );
                    assert_eq!(book.conflicts.contains(&42), conflict);
                    if !conflict {
                        assert_eq!(book.progress[&42].highest.executed_quantity, unit);
                        assert_eq!(book.progress[&42].highest.updated_at_ms, 2010);
                    }
                }
            }
        }
    }
}

#[test]
fn parent_cumulatives_check_both_neighbours_across_reads() {
    let unit = Decimal::new(1, 3);
    for status in ["activated", "unknown", "terminated", "finished"] {
        let event = |time, qty| VenueTwap {
            status: status.into(),
            updated_at_ms: time,
            executed_quantity: qty,
            ..active(42)
        };
        let latest = event(2030, unit * Decimal::TWO);
        for (at, qty, conflict) in [
            (2010, Decimal::ZERO, true),
            (2000, Decimal::ZERO, !latest.is_active()),
            (2000, unit, false),
            (1999, Decimal::ZERO, false),
        ] {
            let facts = [event(2000, unit), event(at, qty), latest.clone()];
            for [i, j, k] in [[0, 1, 2], [1, 2, 0], [2, 0, 1]] {
                for order in [[i, j, k], [k, j, i]] {
                    let mut book = TwapBook::default();
                    for index in order {
                        book.observe(std::slice::from_ref(&facts[index]));
                    }
                    book.observe(std::slice::from_ref(&latest));
                    assert_eq!(
                        book.invalid_window,
                        conflict.then_some(42),
                        "{facts:?} {order:?}"
                    );
                    assert_eq!(book.conflicts.contains(&42), conflict);
                }
            }
        }
    }
}

#[test]
fn confirmed_start_uses_fixed_dispatch_bounds_in_either_read_order() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    for (submitted, ack, start, valid) in [
        (10_999, 18_500, 9_998, false),
        (10_999, 18_500, 9_999, true),
        (10_999, 18_500, 10_000, true), // seconds on the wire
        (10_999, 18_500, 14_000, true), // delayed ACK
        (10_999, 18_500, 19_500, true),
        (10_999, 18_500, 19_501, false),
        (500, 510, 1, true),
        (u64::MAX - 50, u64::MAX, u64::MAX, true),
        (10_999, 10_998, 10_999, false),
    ] {
        for read_first in [true, false] {
            let mut attempt = pending(id);
            attempt.submitted_ms = submitted;
            let mut book = TwapBook {
                pending: Some(attempt),
                ..Default::default()
            };
            let row = VenueTwap {
                started_at_ms: start,
                updated_at_ms: start.saturating_add(86_400_000),
                ..terminal_at_2000()
            };
            if read_first {
                book.observe(std::slice::from_ref(&row));
            }
            let attempt = book.pending.take().unwrap();
            book.bind_ack(42, attempt, ack);
            if !read_first {
                book.observe(std::slice::from_ref(&row));
            }
            assert_eq!(
                book.invalid_window,
                (!valid).then_some(42),
                "{start} {read_first}"
            );
            assert_eq!(book.conflicts.contains(&42), !valid);
            assert_eq!(book.progress.contains_key(&42), read_first || valid);
            assert!(book.live.contains_key(&42));
        }
    }
    let attempt = pending(id);
    for (start, expected) in [(999, false), (1000, true), (1100, true), (1101, false)] {
        let row = VenueTwap {
            started_at_ms: start,
            ..active(42)
        };
        assert_eq!(attempt.candidate(&row, 1100), expected);
    }
}

#[test]
fn ack_rechecks_prior_history_and_invalidates_a_staged_release() {
    with_book(async |ctx, id| {
        let mut attempt = pending(id);
        attempt.submitted_ms = 90_000;
        let gate = ctx.risk_gate();
        gate.admit(std::slice::from_ref(&attempt.hold.order))
            .unwrap();
        ctx.execution.twaps.borrow_mut().pending = Some(attempt);
        let stale = stage_history(ctx, vec![terminal_at_2000()]).await.unwrap();
        {
            let mut book = ctx.execution.twaps.borrow_mut();
            let pending = book.pending.take().unwrap();
            book.bind_ack(42, pending, 90_010);
            assert!(book.conflicts.contains(&42) && book.progress[&42].contradictory);
        }
        assert!(!ctx.twap_snapshot_current(&stale));
        ctx.apply_twap_snapshot(stale);
        for start in [1050, 90_000, 90_000] {
            ctx.record_twap_evidence(&[VenueTwap {
                started_at_ms: start,
                updated_at_ms: start + 20,
                ..terminal_at_2000()
            }]);
            for scope in [None, Some(id)] {
                let err = ctx
                    .verify_nuke_twaps(&HashMap::new(), scope, ctx.twap_observation())
                    .unwrap_err();
                assert!(err.contains("Contradictory TWAP evidence for 42"), "{err}");
            }
            assert_eq!(gate.status().open_orders_count, 1);
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
        }
    });
}

#[test]
fn verification_checks_the_dispatch_window_even_without_a_conflict_flag() {
    with_book(async |ctx, id| {
        let mut attempt = pending(id);
        attempt.submitted_ms = 90_000;
        {
            let mut book = ctx.execution.twaps.borrow_mut();
            book.bind_ack(42, attempt, 90_010);
            // Inject old progress directly to exercise the independent
            // account check without observe or bind_ack rejecting it first.
            let mut old = TwapBook::default();
            old.observe(&[terminal_at_2000()]);
            book.progress = old.progress;
        }
        for scope in [None, Some(id)] {
            let err = ctx
                .verify_nuke_twaps(&HashMap::new(), scope, ctx.twap_observation())
                .unwrap_err();
            assert!(err.contains("Conflicting TWAP identity 42"), "{err}");
        }
    });
}

#[test]
fn ack_latches_a_previously_disputed_identity_only_for_its_own_id() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    for ack_id in [42, 43] {
        let mut book = TwapBook {
            pending: Some(pending(id)),
            ..Default::default()
        };
        let wrong = VenueTwap {
            side: OrderSide::Sell,
            ..active(42)
        };
        book.observe(&[active(42), wrong, active(42)]);
        assert!(book.conflicts.is_empty());
        let attempt = book.pending.take().unwrap();
        book.bind_ack(ack_id, attempt, 1100);
        assert_eq!(book.invalid_window, (ack_id == 42).then_some(42));
        assert_eq!(book.conflicts.contains(&42), ack_id == 42);
    }
}

#[test]
fn pending_keeps_each_untracked_conflict_only_until_the_matching_ack() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    for ids in [[41, 42, 44], [44, 42, 41]] {
        for ack_id in [41, 42, 43, 44] {
            let mut book = TwapBook {
                pending: Some(pending(id)),
                ..Default::default()
            };
            // Include an already tracked plan and an existing account witness.
            book.observe(&[active(7)]);
            book.record_contradiction(7);
            for key in ids {
                book.record_contradiction(key);
            }
            assert_eq!(book.invalid_window, Some(7));
            assert_eq!(book.conflicts, HashSet::from([7]));
            assert_eq!(
                book.pending.as_ref().unwrap().pre_ack_conflicts,
                HashSet::from(ids)
            );
            book.observe(&[active(ack_id)]);
            let attempt = book.pending.take().unwrap();
            book.bind_ack(ack_id, attempt, 1100);
            for _ in 0..2 {
                book.observe(&[active(ack_id)]);
                assert_eq!(book.progress[&ack_id].contradictory, ids.contains(&ack_id));
                assert_eq!(book.conflicts.contains(&ack_id), ids.contains(&ack_id));
                assert!(book.progress[&7].contradictory && book.conflicts.contains(&7));
                assert!(
                    ids.iter()
                        .all(|key| *key == ack_id || !book.conflicts.contains(key))
                );
            }
        }
    }
}

#[test]
fn untracked_conflicts_do_not_accumulate_outside_a_known_ack_attempt() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let mut book = TwapBook::default();
    book.record_contradiction(41);
    book.pending = Some(pending(id));
    book.record_contradiction(7); // already present before submission
    book.record_contradiction(42);
    book.pending.as_mut().unwrap().unknown_ms = Some(1100);
    book.record_contradiction(43);
    assert_eq!(
        book.pending.take().unwrap().pre_ack_conflicts,
        HashSet::from([42])
    );
    book.bind_ack(42, pending(id), 1200);
    assert_eq!(book.conflicts, HashSet::from([41]));
    assert_eq!(book.invalid_window, Some(41));
}

#[test]
fn verified_child_time_never_becomes_a_raw_parent_bound() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    for child_ms in [5, 30, 50] {
        let mut book = TwapBook::default();
        book.bind_ack(42, pending(id), 1100);
        let mut parent = active(42);
        let start = parent.started_at_ms;
        parent.updated_at_ms = start + 10;
        book.observe(std::slice::from_ref(&parent));
        let mut filled = completed(42);
        filled.status = "activated".into();
        filled.slices[0].qty = Decimal::new(1, 3);
        filled.slices[0].time = start + child_ms;
        filled.slices[0].start_position = Decimal::ZERO;
        filled.executed_quantity = filled.slices[0].qty;
        filled.executed_notional = Decimal::from(50);
        filled.updated_at_ms = parent.updated_at_ms.max(start + child_ms);
        book.observe_slices(&filled);
        assert!(book.changed(std::slice::from_ref(&parent)));
        let plan = book.progress.get_mut(&42).unwrap();
        plan.covered = filled.executed_quantity;
        plan.verified_children = 1;
        plan.project_snapshot(&mut parent);
        book.live.get_mut(&42).unwrap().last = Some(parent);
        let prior = book.observation;
        for offset in [30, 20, 20, 30] {
            let mut raw = filled.clone_without_slices();
            raw.updated_at_ms = start + offset;
            book.observe(std::slice::from_ref(&raw));
            assert!(!book.changed(std::slice::from_ref(&raw)));
            assert_eq!(book.observation, prior);
            let plan = &book.progress[&42];
            assert_eq!(plan.parents.last_active.0, start + 30);
            assert!(!plan.needs_verification());
            plan.project_snapshot(&mut raw);
            assert_eq!(raw.updated_at_ms, start + child_ms.max(30));
            assert!(book.live[&42].matches_snapshot(&raw));
            book.live.get_mut(&42).unwrap().last = Some(raw);
        }
        // A genuine advance at +40 is valid even when the child was +50.
        let mut next = filled.clone_without_slices();
        next.updated_at_ms = start + 40;
        next.executed_quantity = next.quantity;
        book.observe(std::slice::from_ref(&next));
        assert!(book.conflicts.is_empty());
        assert!(book.changed(std::slice::from_ref(&next)));
        next.updated_at_ms += 1;
        next.executed_quantity = filled.executed_quantity;
        book.observe(&[next]);
        assert!(book.conflicts.contains(&42));
    }
}

#[test]
fn equal_fill_active_replays_keep_the_latest_parent_time() {
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let mut book = TwapBook::default();
    book.bind_ack(42, pending(id), 1100);
    for (offset, latest) in [(10, 10), (30, 30), (20, 30), (20, 30), (30, 30)] {
        let mut row = active(42);
        row.updated_at_ms = row.started_at_ms + offset;
        book.observe(std::slice::from_ref(&row));
        // The query and monitor paths inspect the raw row before recovery.
        assert!(!book.changed(std::slice::from_ref(&row)), "offset {offset}");
        let plan = &book.progress[&42];
        assert_eq!(plan.parents.last_active.0, row.started_at_ms + latest);
        plan.project_snapshot(&mut row);
        assert_eq!(row.updated_at_ms, row.started_at_ms + latest);
        let hold = book.live.get_mut(&42).unwrap();
        assert!(hold.matches_snapshot(&row));
        hold.last = Some(row);
    }
    assert!(book.conflicts.is_empty() && book.invalid_window.is_none());
    let mut drift = active(42);
    drift.started_at_ms += 1;
    book.observe(&[drift]);
    assert_eq!(book.invalid_window, Some(42));
}

#[test]
fn acknowledged_hold_checks_identity_before_insertion_and_after_an_inflight_read() {
    with_book(async |ctx, id| {
        let mut wrong = terminal_at_2000();
        wrong.coin = "ETH".into();
        // A matching ID can be observed while the local ACK is in flight.
        ctx.record_twap_evidence(std::slice::from_ref(&wrong));
        ctx.execution
            .twaps
            .borrow_mut()
            .live
            .insert(42, pending(id).hold);
        let obs = ctx.twap_observation();
        for scope in [None, Some(id)] {
            assert!(
                ctx.verify_nuke_twaps(&HashMap::new(), scope, obs)
                    .unwrap_err()
                    .contains("Conflicting TWAP identity 42")
            );
        }

        let mut book = TwapBook::default();
        for key in [42, 43] {
            book.live.insert(key, pending(id).hold);
            wrong.twap_id = key;
            book.observe(std::slice::from_ref(&wrong));
            assert!(!book.progress.contains_key(&key));
            for _ in 0..2 {
                book.observe(&[VenueTwap {
                    twap_id: key,
                    ..terminal_at_2000()
                }]);
                assert!(book.conflicts.contains(&key));
                assert!(book.progress[&key].contradictory);
            }
        }
    });
}

#[test]
fn earlier_parent_end_survives_archival() {
    with_book(async |ctx, id| {
        let end = completed(1);
        let mut first = end.clone_without_slices();
        first.updated_at_ms -= 10;
        ctx.record_twap_evidence(&[first.clone()]);
        ctx.apply_twap_snapshot(certify(ctx, id, vec![end], 2).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 2).await);
        let before = ctx.twap_observation();
        first.status = "unknown".into();
        {
            let book = ctx.execution.twaps.borrow();
            assert!(book.progress[&1].archived);
            assert!(book.changed(std::slice::from_ref(&first)));
        }
        ctx.check_terminal_evidence(&first);
        let book = ctx.execution.twaps.borrow();
        assert!(book.observation > before);
        assert_eq!(book.invalid_window, Some(1));
        assert!(book.conflicts.contains(&1));
    });
}

// Replay both branches exactly as in the former shared account.
#[test]
fn r4_pre_split_sequence() {
    with_book(async |ctx, id| {
        let net = HashMap::from([(id, Decimal::ZERO)]);
        for row in [active(42), terminal_at_2000()] {
            let later = VenueTwap {
                updated_at_ms: 2300,
                ..row.clone()
            };
            let before = ctx.twap_observation();
            ctx.record_twap_evidence(&[row, later]);
            let obs = ctx.twap_observation();
            let one = ctx.verify_nuke_twaps(&net, Some(id), obs);
            let all = ctx.verify_nuke_with_submissions(&net, None, obs, &[]);
            let book = ctx.execution.twaps.borrow();
            assert!(obs > before);
            assert!(one.is_err() && all.is_err());
            if before > 0 {
                assert_eq!(book.invalid_window, Some(42));
                assert!(book.conflicts.contains(&42));
            }
        }
    });
}

// The original shared history contains both an increase and a replay.
// The increase alone is valid. The first active cumulative above zero is not.
#[test]
fn r4_pre_split_quantity() {
    let mut book = TwapBook::default();
    let mut end = terminal_at_2000();
    book.observe(std::slice::from_ref(&end));
    end.updated_at_ms += 1;
    end.executed_quantity = Decimal::new(1, 3);
    book.observe(std::slice::from_ref(&end));
    let before = book.observation;
    assert!(book.invalid_window.is_none());
    for (status, time) in [
        ("activated", 1999),
        ("unknown", 1999),
        ("activated", 2000),
        ("terminated", 1999),
    ] {
        for executed in [Decimal::ZERO, end.executed_quantity] {
            book.observe(&[VenueTwap {
                status: status.into(),
                updated_at_ms: time,
                executed_quantity: executed,
                ..end.clone()
            }]);
            assert_eq!(book.observation == before, book.invalid_window.is_none());
            assert_eq!(book.progress[&42].highest, end);
            assert_eq!(
                book.invalid_window.is_none(),
                status == "activated" && time == 1999 && executed.is_zero()
            );
        }
    }
}

#[test]
fn r4_shared_legal_variants() {
    for q in [Decimal::ZERO, Decimal::new(1, 3)] {
        let mut book = TwapBook::default();
        let end = VenueTwap {
            updated_at_ms: 2001,
            executed_quantity: Decimal::new(1, 3),
            ..terminal_at_2000()
        };
        book.observe(&[
            VenueTwap {
                executed_quantity: q,
                ..terminal_at_2000()
            },
            end.clone(),
        ]);
        let before = book.observation;
        for (status, time) in [
            ("activated", 1999),
            ("unknown", 1999),
            ("activated", 2000),
            ("terminated", 2000),
        ] {
            book.observe(&[VenueTwap {
                status: status.into(),
                updated_at_ms: time,
                executed_quantity: q,
                ..end.clone()
            }]);
            assert_eq!(book.observation, before);
            assert_eq!(book.progress[&42].highest, end);
            assert!(book.conflicts.is_empty() && book.invalid_window.is_none());
        }
    }
}

#[test]
fn r4_identity_and_ties() {
    for rev in [false, true] {
        let mut book = TwapBook::default();
        let t = terminal_at_2000();
        let a = VenueTwap {
            status: "activated".into(),
            ..t.clone()
        };
        let u = VenueTwap {
            status: "unknown".into(),
            twap_id: 43,
            ..a.clone()
        };
        let mut same = [
            u.clone(),
            VenueTwap {
                twap_id: 43,
                ..a.clone()
            },
        ];
        if rev {
            same.reverse();
        }
        book.observe(&same);
        book.observe(&[a.clone(), t.clone()]);
        let before = book.observation;
        for (key, i) in [(42, 0), (43, 1)] {
            let saved = &book.progress[&key].parents;
            assert_eq!(saved.last_active, (2000, i == 1));
        }
        book.observe(&[VenueTwap {
            randomize: true,
            updated_at_ms: 3000,
            ..a.clone()
        }]);
        assert_eq!(book.observation, before + 1);
        assert!(book.conflicts.contains(&42) && book.invalid_window.is_none());
        book.observe(std::slice::from_ref(&t));
        assert!(book.conflicts.is_empty() && book.invalid_window.is_none());
        assert_eq!(book.progress[&42].parents.last_active, (2000, false));
        book.observe(&[VenueTwap { twap_id: 43, ..t }]);
        assert!(book.conflicts.contains(&43));
        assert_eq!(book.invalid_window, Some(43));
        assert!(!book.conflicts.contains(&42));
    }
}

// Compare changed() on the raw and child-enriched view after certification.
#[test]
fn r4_raw_vs_projected() {
    let mut book = TwapBook::default();
    let filled = completed(1);
    let mut end = filled.clone_without_slices();
    end.executed_quantity = Decimal::ZERO;
    end.executed_notional = Decimal::ZERO;
    book.observe(std::slice::from_ref(&end));
    book.observe_slices(&filled);
    book.terminal.insert(1);
    let p = book.progress.get_mut(&1).unwrap();
    p.covered = filled.quantity;
    p.verified_children = p.highest.slices.len();
    let raw = VenueTwap {
        status: "activated".into(),
        ..end
    };
    let enriched = VenueTwap {
        status: "activated".into(),
        ..filled
    };
    let p = &book.progress[&1];
    let old = contradicts_terminal(&p.highest, &enriched);
    let plain = book.changed(std::slice::from_ref(&raw));
    let projected = book.changed(std::slice::from_ref(&enriched));
    assert!(!old && !plain && book.invalid_window.is_none() && book.conflicts.is_empty());
    assert!(!projected);
}

#[test]
fn repeated_verified_slice_projection_keeps_observation_stable() {
    let mut book = TwapBook::default();
    let mut enriched = completed(1);
    let mut raw = enriched.clone_without_slices();
    raw.updated_at_ms -= 10;
    raw.executed_quantity = Decimal::ZERO;
    raw.executed_notional = Decimal::ZERO;
    book.observe(std::slice::from_ref(&raw));
    book.observe_slices(&enriched);
    book.terminal.insert(1);
    let plan = book.progress.get_mut(&1).unwrap();
    plan.covered = enriched.quantity;
    plan.verified_children = plan.highest.slices.len();
    let before = book.observation;
    raw.status = "unknown".into();
    raw.updated_at_ms -= 1;
    enriched.status = raw.status.clone();
    for _ in 0..2 {
        book.observe(std::slice::from_ref(&raw));
        book.observe_slices(&enriched);
        assert_eq!(book.observation, before);
        assert!(!book.changed(std::slice::from_ref(&enriched)));
    }
    raw.updated_at_ms += 1;
    book.observe(&[raw]);
    assert_eq!(book.invalid_window, Some(1));
    assert!(book.observation > before && book.changed(&[enriched]));
}

#[test]
fn rejected_slices_combine_all_complete_archive_mismatches_with_direct_conflicts() {
    with_book(async |ctx, id| {
        let rows = (1..=4).map(completed).collect();
        ctx.apply_twap_snapshot(certify(ctx, id, rows, 8).await);
        ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 8).await);
        assert!(
            ctx.execution
                .twaps
                .borrow()
                .progress
                .values()
                .all(|p| p.archived)
        );
        let fresh = vec![completed(5), completed(6)];
        let snapshot = certify(ctx, id, fresh.clone(), 12).await;
        let before = ctx.twap_observation();
        let mut staged: HashMap<_, _> = (1..=6).map(|id| (id, completed(id))).collect();
        // Neither a partial set nor an unchanged complete copy is proof.
        staged.get_mut(&3).unwrap().slices[0].qty /= Decimal::TWO;
        ctx.record_rejected_slices(staged.values(), Default::default());
        assert!(ctx.twap_snapshot_current(&snapshot));
        assert_eq!(before, ctx.twap_observation());
        assert!(ctx.invalid_twap_window().is_none());

        for id in [1, 2] {
            staged.get_mut(&id).unwrap().slices[0].tid += 100;
        }
        ctx.risk_gate().set_reconcile_blocking(false);
        ctx.record_rejected_slices(staged.values(), [2, 5, 6].into());
        assert_eq!(ctx.twap_observation(), before + 4);
        assert!(!ctx.twap_snapshot_current(&snapshot));
        assert!(ctx.risk_gate().reconcile_blocking());
        assert!(
            ctx.verify_nuke_twaps(&HashMap::new(), None, before)
                .unwrap_err()
                .contains("progress changed")
        );
        ctx.apply_twap_snapshot(snapshot);
        ctx.record_twap_evidence(&fresh);
        let book = ctx.execution.twaps.borrow();
        assert_eq!(book.conflicts, [1, 2, 5, 6].into());
        assert_eq!(book.invalid_window, Some(1));
        for id in 1..=6 {
            assert_eq!(
                book.progress[&id].contradictory,
                matches!(id, 1 | 2 | 5 | 6)
            );
            if id <= 4 {
                assert!(book.progress[&id].highest.slices.is_empty());
            }
        }
    });
}

#[test]
fn rejected_reassignment_survives_absence_and_archive_without_importing_children() {
    for archive in [false, true] {
        with_book(async |ctx, id| {
            ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1), completed(2)], 4).await);
            if archive {
                ctx.apply_twap_snapshot(outside_snapshot(ctx, id, 4).await);
            }
            let fresh = vec![completed(3), completed(4)];
            let old = certify(ctx, id, fresh.clone(), 8).await;
            let before = ctx.twap_observation();
            // Two owners are absent. Each of the other plans claims a
            // different old execution, alongside its original one.
            let mut moved = fresh.clone();
            for (i, row) in moved.iter_mut().enumerate() {
                row.slices.push(completed(i as u64 + 1).slices[0]);
                row.slices_truncated = true;
            }
            ctx.record_rejected_slices(moved.iter().rev(), Default::default());
            assert_eq!(ctx.twap_observation(), before + 4);
            assert!(!ctx.twap_snapshot_current(&old));
            ctx.apply_twap_snapshot(old);
            ctx.record_twap_evidence(&fresh);
            let book = ctx.execution.twaps.borrow();
            assert_eq!(book.conflicts, [1, 2, 3, 4].into());
            assert_eq!(book.progress[&1].archived, archive);
            assert_eq!(book.progress[&1].highest.slices.is_empty(), archive);
            for row in &fresh {
                assert_eq!(&book.progress[&row.twap_id].highest, row);
            }
        });
    }
}

#[test]
fn rejected_slices_cannot_establish_ownership_or_dispute_independent_fills() {
    with_book(async |ctx, id| {
        let rows = vec![completed(1), completed(2)];
        ctx.apply_twap_snapshot(certify(ctx, id, rows.clone(), 4).await);
        let before = ctx.twap_observation();
        let mut candidate = completed(1);
        let mut split = candidate.clone();
        split.slices[0].start_position += Decimal::new(1, 3);
        ctx.record_rejected_slices([&candidate, &split], Default::default());
        candidate.slices[0].tid += 500;
        ctx.record_rejected_slices([&candidate], Default::default());
        candidate.twap_id = 2;
        ctx.record_rejected_slices([&candidate], Default::default());
        // A match outside the market or without a known parent is not a claim.
        candidate.slices = completed(1).slices;
        candidate.coin = "ETH".into();
        ctx.record_rejected_slices([&candidate], Default::default());
        candidate.coin = "BTC".into();
        candidate.twap_id = 9900;
        ctx.record_rejected_slices([&candidate], Default::default());
        ctx.record_rejected_slices(&rows, Default::default());
        let book = ctx.execution.twaps.borrow();
        assert_eq!(book.observation, before);
        assert!(book.conflicts.is_empty() && book.invalid_window.is_none());
        for row in &rows {
            assert_eq!(&book.progress[&row.twap_id].highest, row);
        }
    });
}

#[test]
fn local_claims_consume_exact_splits_once_and_reject_another_parent() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let row = completed(1);
        let key = FillKey::child(&row, 0);
        let snapshot = certify(ctx, id, vec![row], 2).await;
        let mut book = ctx.execution.twaps.borrow_mut();
        // An observed/restored row has no authority, even with exact details.
        for source in [HoldSource::Observed, HoldSource::Restored] {
            let hold = TwapHold::external(active(1), pending(id).hold.order, source);
            book.live.insert(1, hold);
            assert!(!book.local_ids.contains(&1));
            assert_eq!(
                sync::LocalSlices::for_market(&book, &snapshot, "BTC")
                    .unwrap()
                    .take(key, Decimal::ZERO, None),
                None
            );
        }
        book.live.clear();
        book.local_ids.insert(1);
        let row = &mut book.progress.get_mut(&1).unwrap().highest;
        row.slices.push(row.slices[0]);
        row.executed_quantity *= Decimal::TWO;
        row.quantity = row.executed_quantity;
        let mut claims = sync::LocalSlices::for_market(&book, &snapshot, "BTC").unwrap();
        assert_eq!(claims.take(key, Decimal::ONE, None), None);
        assert_eq!(claims.take(key, Decimal::ZERO, Some(2)), None);
        assert_eq!(claims.take(key, Decimal::ZERO, None), Some(1));
        assert_eq!(claims.take(key, Decimal::ZERO, Some(1)), Some(1));
        assert_eq!(claims.take(key, Decimal::ZERO, None), None);
    });
}

#[test]
fn slice_claim_requires_matching_order_and_position_identity() {
    with_book(async |ctx, id| {
        let e = projected_fill(ctx, id, 1);
        cache_test_limit(ctx, &e, true);
        let cache = ctx.node.cache.borrow();
        let order = cache.order(&e.client_order_id).unwrap();
        let instrument = ctx.resolve_instrument("BTC").unwrap();
        let matches = |fill: &OrderFilled| {
            let p = Position::new(&instrument, e.clone());
            sync::matches_position_order(&p, fill, &order)
        };
        assert!(matches(&e));
        let mut changed = e.clone();
        changed.account_id = nautilus_model::identifiers::AccountId::from("HYPERLIQUID-OTHER");
        assert!(!matches(&changed));
        changed = e.clone();
        changed.instrument_id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        assert!(!matches(&changed));
        changed = e.clone();
        changed.strategy_id = StrategyId::from("S-OTHER");
        assert!(!matches(&changed));
        changed = e.clone();
        changed.order_side = OrderSide::Sell;
        assert!(!matches(&changed));
    });
}

#[test]
fn position_proof_is_atomic_bound_to_opening_and_survives_archive() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        ctx.execution.twaps.borrow_mut().local_ids.insert(1);
        let row = completed(1);
        let key = FillKey::child(&row, 0);
        let mut first = certify(ctx, id, vec![row.clone()], 2).await;
        let mut e = projected_fill(ctx, id, 1);
        e.ts_event = (key.time * 1_000_000).into();
        e.last_qty = Quantity::from("0.00200");
        e.strategy_id = StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID);
        let p = Position::new(&ctx.resolve_instrument("BTC").unwrap(), e.clone());
        let identity = (p.id, e.client_order_id, e.trade_id);
        let proof = CertifiedTwapFill::new(
            &p,
            &e,
            CertifiedFillKind::Slice {
                twap_id: 1,
                key,
                start_position: Decimal::ZERO,
            },
        );
        first
            .certified_fills
            .insert(id, vec![(identity, proof.clone())]);
        first.clearinghouse_times_ns.insert(id, 1_234_000_000);
        first.verified_revision = Some(ctx.execution.execution_revision.get() + 1);
        ctx.apply_twap_snapshot(first);
        assert!(
            ctx.execution
                .twaps
                .borrow()
                .clearinghouse_times_ns
                .is_empty()
        );
        assert!(
            ctx.execution
                .twaps
                .borrow()
                .certified_position_fills
                .is_empty()
        );
        let mut staged = certify(ctx, id, vec![row], 2).await;
        staged.clearinghouse_times_ns.insert(id, 2_345_000_000);
        staged.certified_fills.insert(id, vec![(identity, proof)]);
        cache_test_limit(ctx, &e, true);
        ctx.node
            .cache
            .borrow_mut()
            .add_position_without_order(&p, OmsType::Netting)
            .unwrap();
        let verified =
            |p: &Position| ctx.verified_close_position_owner(&ctx.node.cache.borrow(), p);
        assert!(!verified(&p));
        ctx.apply_twap_snapshot(staged);
        assert_eq!(
            ctx.execution.twaps.borrow().clearinghouse_times_ns[&id],
            2_345_000_000
        );
        assert!(verified(&p));
        let mut flip = p.clone();
        flip.signed_qty = -p.signed_qty;
        assert!(!verified(&flip));
        let mut reused = p.clone();
        reused.opening_order_id = ClientOrderId::from("foreign");
        assert!(!verified(&reused));
        let mut archive = certify(ctx, id, vec![], 2).await;
        outside(&mut archive, None, 100_000_000);
        ctx.apply_twap_snapshot(archive);
        assert!(ctx.execution.twaps.borrow().progress[&1].archived);
        assert!(verified(&p));
        assert!(!velo_live_core::risk_supervisor::verified_position_owner(
            &ctx.node.cache.borrow(),
            &p
        ));
        // Keep the PID and change only the cached opening cycle.
        ctx.node
            .cache
            .borrow_mut()
            .update_position(&reused)
            .unwrap();
        ctx.execution
            .twaps
            .borrow_mut()
            .prune_position_fills(&ctx.node.cache.borrow());
        assert!(
            ctx.execution
                .twaps
                .borrow()
                .certified_position_fills
                .is_empty()
        );
        assert!(!verified(&p));
    });
}

#[test]
fn close_authority_requires_healthy_account_and_complete_market_evidence() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        ctx.apply_twap_snapshot(certify(ctx, id, vec![completed(1)], 2).await);
        let mut book = ctx.execution.twaps.borrow_mut();
        assert!(book.close_evidence_current("BTC"));
        book.invalid_window = Some(1);
        assert!(!book.close_evidence_current("BTC"));
        book.invalid_window = None;
        book.conflicts.insert(2);
        assert!(!book.close_evidence_current("BTC"));
        book.conflicts.clear();
        book.pending = Some(pending(id));
        assert!(!book.close_evidence_current("BTC"));
        book.pending = None;
        book.recovery_cancels.insert(1, RecoveryCancel::Attempted);
        assert!(!book.close_evidence_current("BTC"));
        book.recovery_cancels.clear();
        book.progress.get_mut(&1).unwrap().highest.slices_truncated = true;
        assert!(!book.close_evidence_current("BTC"));
        book.progress.get_mut(&1).unwrap().highest.slices_truncated = false;
        book.progress.get_mut(&1).unwrap().verified_children = 0;
        assert!(!book.close_evidence_current("BTC"));
        book.progress.get_mut(&1).unwrap().highest.slices.clear();
        assert!(!book.close_evidence_current("BTC"));
        assert!(book.close_evidence_current("ETH"));
    });
}

#[test]
fn optional_history_timeout_commits_account_without_repair_authority() {
    with_book(async |ctx, id| {
        seed_local(ctx);
        let row = completed(1);
        let key = FillKey::child(&row, 0);
        let mut snapshot = certify(ctx, id, vec![row], 2).await;
        let mut evidence = RepairEvidence::default();
        evidence
            .child(key, Decimal::ZERO, Decimal::from(50000), 1, true)
            .unwrap();
        evidence.actual = key.qty;
        let mut window = ColdWindow::new(1000, 3000);
        window
            .insert("BTC", key, Decimal::ZERO, Decimal::from(50000), Some(1))
            .unwrap();
        assert!(evidence.matches(&window, key.qty));
        let candidate = sync::RepairCandidate {
            identity: (
                PositionId::from("P"),
                ClientOrderId::from("C"),
                TradeId::from("T"),
            ),
            proof: CertifiedTwapFill {
                strategy_id: StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID),
                opening_order_id: ClientOrderId::from("C"),
                signed_qty: key.qty,
                kind: CertifiedFillKind::Repair {
                    twap_ids: Box::new([1]),
                },
            },
            from: 1000,
            evidence,
        };
        tokio::time::pause();
        let result = venue_query(
            std::future::pending(),
            "exchange_query_timeout",
            "TWAP historical executions timed out",
        )
        .await;
        tokio::time::resume();
        assert_eq!(
            result.as_ref().err().unwrap().code,
            "exchange_query_timeout"
        );
        snapshot.stage_repair_history(HashMap::from([("BTC".to_owned(), (id, candidate))]), result);
        ctx.apply_twap_snapshot(snapshot);
        let book = ctx.execution.twaps.borrow();
        assert_eq!(book.position_basis["BTC"].net, key.qty);
        assert!(book.terminal.contains(&1));
        assert!(book.certified_position_fills.is_empty());
    });
}

#[test]
fn repair_history_links_local_ordinary_prefix_and_uncached_suffix() {
    let child = FillKey::child(&completed(1), 0);
    let ordinary = FillKey {
        oid: 42,
        time: child.time - 1,
        ..child
    };
    let price = Decimal::from(50_000);
    let mut evidence = RepairEvidence::default();
    evidence
        .cached((ordinary, Decimal::ZERO), price, None, false, false)
        .unwrap();
    evidence.child(child, ordinary.qty, price, 1, true).unwrap();
    evidence.before = ordinary.qty;
    evidence.actual = ordinary.qty + child.qty;
    let mut window = ColdWindow::new(1000, 3000);
    window
        .insert("BTC", child, ordinary.qty, price, None)
        .unwrap();
    assert!(!evidence.matches(&window, child.qty));
    window
        .insert("BTC", ordinary, Decimal::ZERO, price, None)
        .unwrap();
    assert!(evidence.matches(&window, child.qty));
    window
        .insert("BTC", child, ordinary.qty, price, None)
        .unwrap();
    assert!(!evidence.matches(&window, child.qty));
}

#[tokio::test(start_paused = true)]
async fn verified_local_retirement_commits_book_and_reservation_together() {
    let mut book = TwapBook::default();
    let guard =
        LiveRiskSupervisor::in_memory_with_config(velo_storage::PersistedRiskConfig::default())
            .unwrap();
    let hold = pending(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")).hold;
    guard.admit(std::slice::from_ref(&hold.order)).unwrap();
    let row = completed(1);
    book.live.insert(1, hold);
    book.local_ids.insert(1);
    book.observe(&[row.clone_without_slices()]);
    book.observe_slices(&row);
    book.retire_verified_local("BTC", &guard);
    assert_eq!(guard.status().open_orders_count, 1);
    assert!(book.live.contains_key(&1));
    let plan = book.progress.get_mut(&1).unwrap();
    plan.covered = row.executed_quantity;
    plan.verified_children = plan.highest.slices.len();
    book.retire_verified_local("BTC", &guard);
    assert!(book.live.is_empty() && book.terminal.contains(&1));
    assert!(!book.changed(&[row]));
    assert_eq!(guard.status().open_orders_count, 0);
}
