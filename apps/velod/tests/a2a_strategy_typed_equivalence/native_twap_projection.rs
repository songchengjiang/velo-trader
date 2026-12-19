//! Independently verified order and position changes across account reads.
use super::*;
use nautilus_execution::reconciliation::inferred_reconciliation_trade_ids;
use nautilus_model::events::OrderEventAny;

fn with_market<F, Fut>(run: F)
where
    F: FnOnce(LiveNodeContext, Arc<MockLiveState>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    run_isolated_local_test(move || async move {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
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
                details(&state, time, "0.002");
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

async fn private_buy(ctx: &LiveNodeContext, state: &MockLiveState, time: u64, start: &str) {
    state.claimed_fill.send_replace(json!({
        "coin":"BTC","px":"49000","sz":"0.001","side":"B","time":time,
        "oid":43,"tid":4301,"startPosition":start,"dir":"Open Long",
        "closedPnl":"0","hash":"0x43","crossed":false,"fee":"0.01","feeToken":"USDC"
    }));
    let handle = ctx
        .venue
        .adapter
        .as_ref()
        .unwrap()
        .execution_handle()
        .unwrap();
    timeout(Duration::from_secs(4),async {
        loop {
            let seen=ctx.node.cache.borrow().order(&ClientOrderId::from(CLAIMED)).is_some_and(|order|
                order.events().iter().any(|event|matches!(event, OrderEventAny::Filled(fill)
                    if handle.native_fill_boundary(fill).is_some_and(|(tid,parent,_)|tid==4301 && parent.is_none()))));
            if seen { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.unwrap();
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
                let result = ctx.reconcile_account_recovery().await;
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
            ctx.reconcile_account_recovery().await.unwrap();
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
        ctx.reconcile_account_recovery().await.unwrap();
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
