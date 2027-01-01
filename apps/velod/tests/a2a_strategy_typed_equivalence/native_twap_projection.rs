//! Independently verified order and position changes across account reads.
use super::*;
use nautilus_execution::reconciliation::inferred_reconciliation_trade_ids;
use nautilus_model::events::OrderEventAny;

#[path = "native_twap_intervals.rs"]
mod intervals;
#[path = "native_twap_owner.rs"]
mod owner;
#[path = "native_twap_timeline.rs"]
mod timeline;

#[path = "native_twap_continuity.rs"]
mod continuity;

fn with_market<F, Fut>(run: F)
where
    F: FnOnce(LiveNodeContext, Arc<MockLiveState>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    with_market_mode(false, run);
}

fn with_market_mode<F, Fut>(unified: bool, run: F)
where
    F: FnOnce(LiveNodeContext, Arc<MockLiveState>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    market_fixture(unified, false, run);
}

fn with_venue_clock<F, Fut>(run: F)
where
    F: FnOnce(LiveNodeContext, Arc<MockLiveState>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    market_fixture(false, true, run);
}

fn market_fixture<F, Fut>(unified: bool, controlled_time: bool, run: F)
where
    F: FnOnce(LiveNodeContext, Arc<MockLiveState>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    run_node_fixture(controlled_time, move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        state.unified.store(unified, Ordering::Release);
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            state.fill_both_legs.store(true, Ordering::Release);
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _quotes = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            run(ctx, state).await;
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

fn opposing_totals(state: &MockLiveState, sell: &'static str) -> u64 {
    let mut p = state.native_twap.lock().unwrap();
    let time = p.starts[&42];
    p.rows = Some(vec![(43, "terminated"), (42, "terminated")]);
    p.starts.insert(43, time + 3);
    p.sides.insert(43, "A");
    p.executed_by_id.insert(42, "0.002");
    p.executed_by_id.insert(43, sell);
    time
}

fn details(state: &MockLiveState, time: u64, sell_start: &str) {
    state.native_twap.lock().unwrap().slices = vec![
        child(43, 704, true, time + 4, sell_start),
        child(42, 702, false, time + 1, "0"),
    ];
}

#[test]
fn opposing_totals_alone_never_verify_force_even_without_targets() {
    for (owned, at_final) in [(true, false), (false, false), (false, true)] {
        with_market(move |ctx, state| async move {
            if owned {
                open_owned(&ctx, &state, "0.008").await;
            }
            place(&ctx, &state, BUY).await;
            let manager = ctx.nuke_manager();
            let time = state.native_twap.lock().unwrap().starts[&42];
            let start = manager.execute_nuke(true, true, None);
            let report = if at_final {
                end_parent(&state, "0");
                let (tx, rx) = tokio::sync::oneshot::channel();
                let (resume, wait) = tokio::sync::oneshot::channel();
                state.native_twap.lock().unwrap().pause = Some((tx, wait));
                tokio::join!(start, async {
                    timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
                    opposing_totals(&state, "0.002");
                    resume.send(()).unwrap();
                })
                .0
            } else {
                opposing_totals(&state, "0.002");
                start.await
            }
            .unwrap();
            assert_eq!(
                report.state,
                NukeTaskState::HaltedForManualReview,
                "{report:?}"
            );
            assert!(
                report.latched
                    && report.verified_at_ms.is_none()
                    && report.close_attempts.is_empty()
            );
            assert!(
                report
                    .failure_reasons
                    .iter()
                    .any(|message| message.contains("TWAP fill gap")),
                "{report:?}"
            );
            assert_halted(&ctx, &state).await;
            if !owned {
                // The failed force left an unretired terminal plan. Its
                // missing detail has to pass reconciliation before retry.
                assert!(ctx.risk_gate().reconcile_blocking());
                details(&state, time, "0.002");
                ctx.reconcile_account_recovery().await.unwrap();
                let report = manager.execute_nuke(true, true, None).await.unwrap();
                assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                assert!(report.verified_at_ms.is_some());
            }
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
        });
    }
}

#[test]
fn opposing_remainders_do_not_reuse_a_covered_endpoint() {
    for previous_detail in [false, true] {
        with_market(move |ctx, state| async move {
            let gate = ctx.risk_gate();
            place(&ctx, &state, BUY).await;
            let time = state.native_twap.lock().unwrap().starts[&42];
            let part = |oid, sell, ts, net| {
                let mut fill = child(if sell { 43 } else { 42 }, oid, sell, ts, net);
                fill["fill"]["sz"] = json!("0.001");
                fill
            };
            let first = part(701, false, time + 1, "0");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "activated")]);
                p.executed_by_id.insert(42, "0.001");
                if previous_detail {
                    p.slices.push(first.clone());
                }
            }
            *state.current_qty.lock().unwrap() = Some("0.001");
            ctx.reconcile_account_recovery().await.unwrap();
            opposing_totals(&state, "0.001");
            for _ in 0..2 {
                assert!(ctx.reconcile_account_recovery().await.is_err());
                assert!(gate.reconcile_blocking());
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                assert_eq!(
                    open_limit(&ctx, "0.002").await.unwrap_err(),
                    "recovery_in_progress"
                );
                query_account_twaps(&ctx).await;
            }
            state.native_twap.lock().unwrap().slices = vec![
                part(704, true, time + 4, "0.002"),
                first,
                part(702, false, time + 2, "0.001"),
            ];
            query_account_twaps(&ctx).await;
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                assert!(!gate.reconcile_blocking());
                reconnect_account(&ctx);
            }
        });
    }
}

#[test]
fn late_local_prefix_must_reconstruct_the_second_submission() {
    for (start, later) in [("0", false), ("0", true), ("0.002", false)] {
        with_market(move |ctx, state| async move {
            let gate = ctx.risk_gate();
            place(&ctx, &state, BUY).await;
            let time = state.native_twap.lock().unwrap().starts[&42];
            *state.current_qty.lock().unwrap() = Some("0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            tokio::time::sleep(Duration::from_millis(4)).await;
            place(&ctx, &state, BUY).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                let second = p.starts[&43];
                assert!(second > time + 1);
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.executed_by_id.insert(42, "0.002");
                p.executed_by_id
                    .insert(43, if later { "0.002" } else { "0" });
                p.slices = vec![child(42, 702, false, time + 1, start)];
                if later {
                    p.slices.push(child(43, 704, false, second + 1, "0.002"));
                }
            }
            query_account_twaps(&ctx).await;
            if start != "0" || later {
                assert!(ctx.reconcile_account_recovery().await.is_err());
                assert!(gate.reconcile_blocking());
                assert_eq!(gate.status().total_open_notional, Decimal::from(206));
                *state.current_qty.lock().unwrap() = Some("0.004");
            }
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                assert!(!gate.reconcile_blocking());
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                reconnect_account(&ctx);
            }
        });
    }
}

#[test]
fn ordinary_boundaries_must_be_reachable_between_summaries() {
    for start in ["0.002", "0.003"] {
        with_market(move |ctx, state| async move {
            import_limit(&ctx, &state, false, false).await;
            place(&ctx, &state, BUY).await;
            let time = opposing_totals(&state, "0.002");
            *state.current_qty.lock().unwrap() = Some("0.001");
            *state.entry_price.lock().unwrap() = "49000";
            state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
            private_buy(&ctx, &state, time + 2, start).await;
            query_account_twaps(&ctx).await;
            let gate = ctx.risk_gate();
            for _ in 0..2 {
                let result = recover_when_stable(&ctx).await;
                assert_eq!(result.is_ok(), start == "0.002", "{result:?}");
                assert_eq!(gate.reconcile_blocking(), start != "0.002");
                assert_eq!(
                    gate.status().total_open_notional,
                    Decimal::from(if start == "0.002" { 49 } else { 152 })
                );
                reconnect_account(&ctx);
            }
        });
    }
}

#[test]
fn cold_projected_partial_can_archive_after_private_identity_replacement() {
    with_market(|ctx, state| async move {
        import_limit(&ctx, &state, false, false).await;
        let t = get_atomic_clock_realtime().get_time_ms() - 2 * 86_400_000;
        let time = get_atomic_clock_realtime().get_time_ms() - 2;
        {
            let mut p = state.native_twap.lock().unwrap();
            p.start = Some(t);
            p.rows = Some(vec![(42, "finished")]);
            p.executed = Some("0.002");
            p.slices = vec![child(42, 702, false, t + 1, "0")];
            p.orders[0]["sz"] = json!("0.001");
            p.historical_fills = vec![
                json!({
                    "coin":"BTC","px":"49000","sz":"0.001","side":"B","time":time,
                    "oid":43,"tid":4301,"startPosition":"0.002","dir":"Open Long","twapId":null,
                    "closedPnl":"0","hash":"0x43","crossed":false,"fee":"0.01","feeToken":"USDC"
                }),
                json!({
                    "coin":"BTC","px":"50000","sz":"0.003","side":"A","time":time+1,
                    "oid":777,"tid":987,"startPosition":"0.003","dir":"Close Long","twapId":null,
                    "closedPnl":"0","hash":"0x777","crossed":true,"fee":"0.01","feeToken":"USDC"
                }),
            ];
        }
        recover_when_stable(&ctx).await.unwrap();
        let cid = ClientOrderId::from(CLAIMED);
        let projection = {
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&cid).unwrap();
            assert_eq!(order.filled_qty().as_decimal(), Decimal::new(1, 3));
            inferred_reconciliation_trade_ids(&order).unwrap()[0]
        };
        private_buy(&ctx, &state, time, "0.002").await;
        {
            let mut p = state.native_twap.lock().unwrap();
            p.rows = Some(vec![]);
            p.slices.clear();
        }
        recover_when_stable(&ctx).await.unwrap();
        {
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&cid).unwrap();
            assert_eq!(order.trade_ids(), vec![&projection]);
            assert!(
                order
                    .events()
                    .iter()
                    .any(|e| matches!(e, OrderEventAny::FillVoided(v)
                if v.reconciliation && v.is_reopened && v.causation_id.is_some()))
            );
        }
        reconnect_account(&ctx);
        recover_when_stable(&ctx).await.unwrap();
        assert!(!ctx.risk_gate().reconcile_blocking());
        assert_eq!(state.native_twap.lock().unwrap().fill_requests.len(), 1);
        // A committed archive rejects a later, unexplained net change. An
        // unverified replacement would have silently left the old plan live.
        *state.current_qty.lock().unwrap() = Some("0.001");
        let err = recover_when_stable(&ctx).await.unwrap_err();
        assert!(
            err.contains("Cannot verify net after TWAP archive"),
            "{err}"
        );
    });
}

#[test]
fn a_real_partial_replaces_only_the_order_projection_and_survives_reconnect() {
    with_market(|ctx, state| async move {
        import_limit(&ctx, &state, false, false).await;
        place(&ctx, &state, BUY).await;
        let time = opposing_totals(&state, "0.002");
        details(&state, time, "0.003");
        query_account_twaps(&ctx).await;
        let gate = ctx.risk_gate();
        let cid = ClientOrderId::from(CLAIMED);
        assert!(ctx.reconcile_account_recovery().await.is_err());
        state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
        assert!(ctx.reconcile_account_recovery().await.is_err());
        let projected = {
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&cid).unwrap();
            let inferred = inferred_reconciliation_trade_ids(&order).unwrap();
            assert_eq!(inferred.len(), 1);
            assert_eq!(order.filled_qty().as_decimal(), Decimal::new(1, 3));
            inferred[0]
        };
        assert!(gate.reconcile_blocking());
        private_buy(&ctx, &state, time + 2, "0.002").await;
        *state.current_qty.lock().unwrap() = Some("0.001");
        let handle = ctx
            .venue
            .adapter
            .as_ref()
            .unwrap()
            .execution_handle()
            .unwrap();
        for pass in 0..3 {
            if pass == 1 {
                reconnect_account(&ctx);
            }
            if pass == 2 {
                query_account_twaps(&ctx).await;
            }
            recover_when_stable(&ctx).await.unwrap();
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&cid).unwrap();
            assert_eq!(order.filled_qty().as_decimal(), Decimal::new(1, 3));
            assert_eq!(order.leaves_qty().as_decimal(), Decimal::new(1, 3));
            // The native ledger still owns the compensating void.
            assert_eq!(order.trade_ids(), vec![&projected]);
            let real = order
                .events()
                .into_iter()
                .find_map(|event| match event {
                    OrderEventAny::Filled(f)
                        if handle.native_fill_boundary(f)
                            == Some((4301, None, Decimal::new(2, 3))) =>
                    {
                        Some(f.trade_id)
                    }
                    _ => None,
                })
                .unwrap();
            let voids: Vec<_> = order
                .events()
                .into_iter()
                .filter_map(|event| match event {
                    OrderEventAny::FillVoided(v)
                        if v.reconciliation && v.is_reopened && v.causation_id.is_some() =>
                    {
                        Some(v.trade_id)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(voids, vec![real]);
            assert_eq!(gate.status().total_open_notional, Decimal::from(49));
            assert!(!gate.reconcile_blocking());
        }
    });
}

#[test]
fn an_authoritative_decrease_still_voids_the_real_trade() {
    with_market(|ctx, state| async move {
        import_limit(&ctx, &state, false, false).await;
        let cid = ClientOrderId::from(CLAIMED);
        *state.entry_price.lock().unwrap() = "49000";
        state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
        *state.current_qty.lock().unwrap() = Some("0.001");
        private_buy(&ctx, &state, get_atomic_clock_realtime().get_time_ms(), "0").await;
        recover_when_stable(&ctx).await.unwrap();
        let real = {
            let cache = ctx.node.cache.borrow();
            let order = cache.order(&cid).unwrap();
            assert!(
                inferred_reconciliation_trade_ids(&order)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(order.trade_ids().len(), 1);
            *order.trade_ids()[0]
        };
        // The venue retracts the actual execution. There is no projection
        // to replace, and a replay must not reinstate the voided identity.
        state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.002");
        *state.current_qty.lock().unwrap() = None;
        for _ in 0..2 {
            ctx.reconcile_account_recovery().await.unwrap();
            {
                let cache = ctx.node.cache.borrow();
                let order = cache.order(&cid).unwrap();
                assert!(order.trade_ids().is_empty());
                assert!(order.filled_qty().is_zero());
                assert_eq!(order.leaves_qty().as_decimal(), Decimal::new(2, 3));
                assert_eq!(
                    order
                        .events()
                        .iter()
                        .filter(
                            |event| matches!(event,OrderEventAny::FillVoided(v) if v.trade_id==real)
                        )
                        .count(),
                    1
                );
            }
            assert_eq!(
                ctx.risk_gate().status().total_open_notional,
                Decimal::from(98)
            );
            reconnect_account(&ctx);
        }
    });
}

async fn signed_limit(ctx: &LiveNodeContext, state: &MockLiveState, start: &'static str) -> u64 {
    let time = get_atomic_clock_realtime().get_time_ms();
    signed_limit_at(ctx, state, start, time).await;
    time
}

async fn signed_limit_at(
    ctx: &LiveNodeContext,
    state: &MockLiveState,
    start: &'static str,
    time: u64,
) {
    const SIZE: &str = "0.001";
    let id = ctx.resolve_instrument("BTC").unwrap().id();
    *state.current_qty.lock().unwrap() = Some(start);
    state.ioc_time_ms.store(time, Ordering::Release);
    {
        let mut plans = state.native_twap.lock().unwrap();
        plans.fill_next_limit = true;
        // Non-flat scenarios script other fills around this buy.
        plans.position_after_limit = (start == "0").then_some(SIZE);
    }
    open_limit(ctx, SIZE).await.unwrap();
    let handle = ctx
        .venue
        .adapter
        .as_ref()
        .unwrap()
        .execution_handle()
        .unwrap();
    timeout(Duration::from_secs(4), async {
        loop {
            let seen = ctx
                .node
                .cache
                .borrow()
                .orders_refs(None, Some(&id), None, Some(&ctx.account_id), None)
                .iter()
                .any(|o| {
                    o.events().iter().any(|event| {
                        matches!(event,
                    OrderEventAny::Filled(f) if f.ts_event.as_millis() == time &&
                    handle.native_fill_boundary(f).is_some_and(|(_, parent, qty)|
                        parent.is_none() && qty == start.parse::<Decimal>().unwrap()))
                    })
                });
            if seen {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

fn timed_totals(state: &MockLiveState, time: u64, buy_start: u64, amount: &'static str) {
    let mut p = state.native_twap.lock().unwrap();
    p.sides.insert(43, "A");
    p.starts.insert(43, time - 1);
    p.starts.insert(44, buy_start);
    p.executed_by_id
        .extend([(42, "0"), (43, "0.002"), (44, amount)]);
    p.rows = Some(vec![
        (44, "terminated"),
        (42, "terminated"),
        (43, "terminated"),
    ]);
}

#[test]
fn only_started_summaries_can_explain_a_private_opening() {
    for (late, explicit) in [(false, false), (true, false), (true, true)] {
        with_market(move |ctx, state| async move {
            let gate = ctx.risk_gate();
            place(&ctx, &state, BUY).await;
            tokio::time::sleep(Duration::from_millis(8)).await;
            let time = signed_limit(&ctx, &state, "0.001").await;
            *state.current_qty.lock().unwrap() = None;
            timed_totals(
                &state,
                time,
                if late { time + 1 } else { time - 1 },
                "0.001",
            );
            if explicit {
                query_account_twaps(&ctx).await;
            }
            for pass in 0..2 {
                if pass == 1 {
                    reconnect_account(&ctx);
                }
                let result = recover_when_stable(&ctx).await;
                assert_eq!(result.is_err(), late, "{result:?}");
                assert_eq!(gate.reconcile_blocking(), late);
                assert_eq!(
                    gate.status().total_open_notional,
                    Decimal::from(if late { 103 } else { 0 })
                );
            }
            if !late {
                return;
            }
            assert_eq!(
                open_limit(&ctx, "0.002").await.unwrap_err(),
                "recovery_in_progress"
            );
            let report = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            assert_eq!(
                report.state,
                NukeTaskState::HaltedForManualReview,
                "{report:?}"
            );
            assert!(report.verified_at_ms.is_none() && report.close_attempts.is_empty());
            // A different, earlier plan accounts for the previously
            // unexplained opening. The late buy is still owed in full.
            {
                let mut p = state.native_twap.lock().unwrap();
                p.starts.insert(45, time - 3);
                p.executed_by_id.insert(45, "0.001");
                p.rows.as_mut().unwrap().push((45, "terminated"));
                let half = |parent, ts, start| {
                    let mut row = child(parent, parent + 900, false, ts, start);
                    row["fill"]["sz"] = json!("0.001");
                    row
                };
                p.slices = vec![
                    child(43, 943, true, time + 3, "0.003"),
                    half(44, time + 2, "0.002"),
                    half(45, time - 2, "0"),
                ];
            }
            query_account_twaps(&ctx).await;
            assert!(ctx.reconcile_account_recovery().await.is_err());
            assert_eq!(gate.status().total_open_notional, Decimal::from(103));
            *state.current_qty.lock().unwrap() = Some("0.001");
            for _ in 0..2 {
                ctx.reconcile_account_recovery().await.unwrap();
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            }
        });
    }
}

#[test]
fn force_cannot_spend_a_later_buy_against_an_earlier_opening() {
    for late in [true, false] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let time = signed_limit(&ctx, &state, "0.002").await;
            *state.current_qty.lock().unwrap() = Some("0.001");
            timed_totals(
                &state,
                time,
                if late { time + 1 } else { time - 1 },
                "0.002",
            );
            let report = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            let p = state.native_twap.lock().unwrap();
            if late {
                assert!(
                    report.close_attempts.is_empty() && p.exits.is_empty(),
                    "{report:?}"
                );
                assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
                assert!(report.verified_at_ms.is_none());
                assert!(
                    report
                        .failure_reasons
                        .iter()
                        .any(|m| m.contains("TWAP fill gap"))
                );
            } else {
                assert_eq!(p.exits, [Decimal::new(1, 3)]);
            }
        });
    }
}

#[test]
fn verified_summary_intervals_connect_only_their_own_endpoints() {
    for gap in [false, true] {
        with_venue_clock(move |ctx, state| async move {
            let gate = ctx.risk_gate();
            let mut all = Vec::new();
            for (index, net) in ["0.002", "0.004", "0.006", "0.008"].into_iter().enumerate() {
                place(&ctx, &state, BUY).await;
                let id = 42 + index as u64;
                let time = state.native_twap.lock().unwrap().starts[&id];
                VenueClock::advance(4);
                let start = ["0", "0.002", "0.004", if gap { "0.007" } else { "0.006" }][index];
                let fill = child(id, id + 900, false, time + 1, start);
                all.push(fill.clone());
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some((42..=id).map(|key| (key, "terminated")).collect());
                    p.executed_by_id.insert(id, "0.002");
                    p.slices = if index == 0 || index == 3 {
                        vec![fill]
                    } else {
                        Vec::new()
                    };
                }
                *state.current_qty.lock().unwrap() = Some(net);
                let res = ctx.reconcile_account_recovery().await;
                assert_eq!(res.is_err(), gap && index == 3, "{index}: {res:?}");
                assert_eq!(
                    gate.status().total_open_notional,
                    Decimal::from(if gap && index == 3 { 103 } else { 0 })
                );
            }
            reconnect_account(&ctx);
            for add in [vec![], vec![all[1].clone()], all] {
                state.native_twap.lock().unwrap().slices.extend(add);
                refill_query_budget().await;
                query_account_twaps(&ctx).await;
                let res = ctx.reconcile_account_recovery().await;
                assert_eq!(res.is_err(), gap, "{res:?}");
                assert_eq!(gate.reconcile_blocking(), gap);
                assert_eq!(
                    gate.status().total_open_notional,
                    Decimal::from(if gap { 103 } else { 0 })
                );
            }
        });
    }
}

#[test]
fn cumulative_projections_match_complete_compensations_across_reports() {
    for (split, gap) in [(false, false), (true, false), (false, true)] {
        with_market(move |ctx, state| async move {
            let gate = ctx.risk_gate();
            import_limit(&ctx, &state, false, false).await;
            place(&ctx, &state, BUY).await;
            let time = opposing_totals(&state, "0.002");
            details(&state, time, "0.003");
            query_account_twaps(&ctx).await;
            assert!(ctx.reconcile_account_recovery().await.is_err());
            let cid = ClientOrderId::from(CLAIMED);
            for leaves in ["0.0016", "0.001"] {
                state.native_twap.lock().unwrap().orders[0]["sz"] = json!(leaves);
                assert!(ctx.reconcile_account_recovery().await.is_err());
            }
            let ids = {
                let cache = ctx.node.cache.borrow();
                let order = cache.order(&cid).unwrap();
                let ids = inferred_reconciliation_trade_ids(&order).unwrap();
                assert_eq!(ids.len(), 2);
                ids
            };
            let first = private_fragment(&ctx, &state, time + 2, 4301, "0.002", "0.0004");
            let second = private_fragment(
                &ctx,
                &state,
                time + 3,
                4302,
                if gap { "0.0025" } else { "0.0024" },
                "0.0006",
            );
            if split {
                let trade = first.await;
                // A stale read also returns Err and keeps risk blocked. Require the
                // first report to have compensated this trade before sending 4302.
                assert!(recover_when_stable(&ctx).await.is_err());
                assert!(gate.reconcile_blocking());
                {
                    let cache = ctx.node.cache.borrow();
                    let order = cache.order(&cid).unwrap();
                    assert_eq!(order.filled_qty().as_decimal(), Decimal::new(1, 3));
                    assert!(order.events().iter().any(|event| matches!(event,
                        OrderEventAny::FillVoided(v) if v.trade_id == trade
                            && v.voided_qty.as_decimal() == Decimal::new(4, 4)
                            && v.reconciliation && v.is_reopened && v.causation_id.is_some()
                    )));
                }
                second.await;
            } else {
                // Keep the account lock across both deliveries. No background
                // recovery may compensate only the first trade in this batch.
                let stale = during_account_read(&ctx, &state, async {
                    first.await;
                    second.await;
                })
                .await;
                assert_eq!(
                    stale.unwrap_err(),
                    "Execution changed during account recovery, retrying"
                );
            }
            *state.current_qty.lock().unwrap() = Some("0.001");
            for pass in 0..3 {
                if pass == 1 {
                    reconnect_account(&ctx);
                }
                if pass == 2 {
                    refill_query_budget().await;
                    query_account_twaps(&ctx).await;
                }
                let res = recover_when_stable(&ctx).await;
                assert_eq!(res.is_err(), gap, "{res:?}");
                assert_eq!(gate.reconcile_blocking(), gap);
                assert_eq!(
                    gate.status().total_open_notional,
                    Decimal::from(if gap { 103 } else { 49 })
                );
                let cache = ctx.node.cache.borrow();
                let order = cache.order(&cid).unwrap();
                assert_eq!(order.filled_qty().as_decimal(), Decimal::new(1, 3));
                assert_eq!(order.leaves_qty().as_decimal(), Decimal::new(1, 3));
                assert_eq!(inferred_reconciliation_trade_ids(&order).unwrap(), ids);
                let causes: Vec<_> = order
                    .events()
                    .into_iter()
                    .filter_map(|event| match event {
                        OrderEventAny::FillVoided(v) if v.reconciliation && v.is_reopened => {
                            v.causation_id
                        }
                        _ => None,
                    })
                    .collect();
                assert_eq!(causes.len(), 2);
                assert_eq!(causes[0] != causes[1], split);
            }
        });
    }
}

// These are independent evidence windows. Refill the normal query bucket
// using the virtual clock, preserving the emergency reserve.
async fn refill_query_budget() {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(12)).await;
    tokio::time::resume();
}
