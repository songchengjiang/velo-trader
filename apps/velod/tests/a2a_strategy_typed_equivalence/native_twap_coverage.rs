//! Cross-parent coverage boundaries against the in-process venue.
use super::*;

#[path = "native_twap_boundaries.rs"]
mod boundaries;

#[path = "native_twap_projection.rs"]
mod projection;

pub(super) fn child(parent: u64, oid: u64, sell: bool, time: u64, start: &str) -> Value {
    json!({"twapId":parent,"fill":{
        "coin":"BTC","side":if sell {"A"} else {"B"},"px":"50000","sz":"0.002",
        "oid":oid,"tid":oid+100,"time":time,"startPosition":start,
        "dir":if sell {"Close Long"} else {"Open Long"},
        "closedPnl":"0","hash":"0xabc","crossed":true,"fee":"0.01","feeToken":"USDC"
    }})
}

async fn assert_halted(ctx: &LiveNodeContext, state: &MockLiveState) {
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
    assert!(report.latched && report.verified_at_ms.is_none() && report.close_attempts.is_empty());
    assert!(state.native_twap.lock().unwrap().exits.is_empty());
}

#[test]
fn opposing_parents_need_a_continuous_path_even_after_partial_coverage() {
    for (sell_start, covered) in [("0.002", false), ("0.003", false), ("0.003", true)] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                place(&ctx, &state, BUY).await;
                let time = state.native_twap.lock().unwrap().start.unwrap();
                let buy = child(42, 701, false, time, "0");
                if covered {
                    state.native_twap.lock().unwrap().slices = vec![buy.clone()];
                    *state.current_qty.lock().unwrap() = Some("0.002");
                    ctx.reconcile_account_recovery().await.unwrap();
                    *state.current_qty.lock().unwrap() = None;
                }
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.sides.insert(43, "A");
                    p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                    p.executed = Some("0.002");
                    p.slices = vec![child(43, 703, true, time + 2, sell_start)];
                    if !covered {
                        p.slices.push(buy);
                    }
                }
                if covered {
                    let err = ctx.reconcile_account_recovery().await.unwrap_err();
                    assert!(err.contains("TWAP fill gap"), "{err}");
                    assert_eq!(
                        ctx.risk_gate().status().total_open_notional,
                        Decimal::from(103)
                    );
                }
                if sell_start == "0.002" {
                    let report = ctx
                        .nuke_manager()
                        .execute_nuke(true, true, None)
                        .await
                        .unwrap();
                    assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                    assert!(report.verified_at_ms.is_some() && report.close_attempts.is_empty());
                } else {
                    assert_halted(&ctx, &state).await;
                }
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn a_gap_between_reductions_never_becomes_an_executable_pid_offset() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            open_owned(&ctx, &state, "0.006").await;
            place(&ctx, &state, SELL).await;
            end_parent(&state, "0.004");
            let t = state.native_twap.lock().unwrap().start.unwrap();
            state.native_twap.lock().unwrap().slices = vec![
                child(42, 701, true, t, "0.006"),
                child(42, 703, true, t + 2, "0.002"),
            ];
            *state.current_qty.lock().unwrap() = Some("0.002");
            let err = ctx.reconcile_account_recovery().await.unwrap_err();
            assert!(err.contains("TWAP fill gap"), "{err}");
            assert!(ctx.risk_gate().reconcile_blocking());
            assert_eq!(
                ctx.risk_gate()
                    .close_reservations(id, OrderSide::Sell)
                    .len(),
                1
            );
            assert_halted(&ctx, &state).await;
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn conflicting_start_positions_do_not_erase_the_real_order_or_release_the_parent() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.ack = true;
                p.echo_orders = true;
            }
            import_limit(&ctx, &state, false, false).await;
            fill_claimed_after_ack(&ctx, &state, false, false).await;
            let mut copy = state.claimed_fill.borrow().clone();
            assert_eq!(copy["startPosition"], "0");
            copy["startPosition"] = json!("0.002");
            state.native_twap.lock().unwrap().slices = vec![json!({"twapId":42,"fill":copy})];
            for reconnect in [false, true] {
                if reconnect {
                    reconnect_account(&ctx);
                } else {
                    query_account_twaps(&ctx).await;
                }
                let err = ctx.reconcile_account_recovery().await.unwrap_err();
                assert!(err.contains("Conflicting TWAP start position"), "{err}");
                assert!(ctx.risk_gate().reconcile_blocking());
                assert_eq!(
                    ctx.risk_gate().status().total_open_notional,
                    Decimal::from(103)
                );
                assert_eq!(
                    ctx.node
                        .cache
                        .borrow()
                        .order(&ClientOrderId::from(CLAIMED))
                        .unwrap()
                        .filled_qty()
                        .as_decimal(),
                    Decimal::new(2, 3)
                );
            }
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

fn reconnect_account(ctx: &LiveNodeContext) {
    let handle = ctx
        .venue
        .adapter
        .as_ref()
        .unwrap()
        .execution_handle()
        .unwrap();
    handle.gates.mark_disconnected();
    handle.gates.mark_connected();
    handle.gates.mark_recovery_ready();
}

#[test]
fn a_missing_first_restore_reserves_the_observed_active_identity_once() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) =
            mock_live_host(None, false, None, Some(160.into())).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            external(&state);
            query_account_twaps(&ctx).await;
            let gate = ctx.risk_gate();
            assert!(gate.reconcile_blocking());
            let mut original = None;
            for rows in [Some(vec![]), None, Some(vec![])] {
                state.native_twap.lock().unwrap().rows = rows;
                ctx.reconcile_account_recovery().await.unwrap();
                assert!(!gate.reconcile_blocking());
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                let holds = gate.close_reservations(id, OrderSide::Buy);
                assert_eq!(holds.len(), 1);
                assert_eq!(
                    holds[0].client_order_id,
                    *original.get_or_insert(holds[0].client_order_id)
                );
                assert_eq!(
                    open_limit(&ctx, "0.002").await.unwrap_err(),
                    "risk_market_limit"
                );
            }
            end_parent(&state, "0");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            state.native_twap.lock().unwrap().rows = None;
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(gate.close_reservations(id, OrderSide::Buy).is_empty());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn delayed_external_prefix_must_reproduce_the_local_opening_image() {
    // Two plans overlap the account read. The last variant has an old
    // timestamp but its start proves that the gain is still incremental.
    for (old_start, new_fill) in [("0", false), ("0", true), ("0.002", false)] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                external(&state);
                end_parent(&state, "0");
                let old = state.native_twap.lock().unwrap().start.unwrap();
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.starts.insert(42, old);
                    p.submits = 1;
                }
                *state.current_qty.lock().unwrap() = Some("0.002");
                ctx.reconcile_account_recovery().await.unwrap();
                place(&ctx, &state, BUY).await;
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                    p.executed_by_id.insert(42, "0.002");
                    p.slices = vec![child(42, 900, false, old, old_start)];
                    if new_fill {
                        let start = p.starts[&43];
                        p.executed_by_id.insert(43, "0.002");
                        p.slices.push(child(43, 901, false, start, "0.002"));
                    }
                }
                let gate = ctx.risk_gate();
                if new_fill || old_start != "0" {
                    let err = ctx.reconcile_account_recovery().await.unwrap_err();
                    assert!(err.contains("expected 0.004"), "{err}");
                    assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                    *state.current_qty.lock().unwrap() = Some("0.004");
                }
                for phase in 0..3 {
                    if phase == 1 {
                        query_account_twaps(&ctx).await;
                    }
                    if phase == 2 {
                        reconnect_account(&ctx);
                    }
                    ctx.reconcile_account_recovery().await.unwrap();
                    assert!(!gate.reconcile_blocking());
                    assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                }
                Ok(())
            })
            .await
            .unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn unchanged_cumulative_does_not_hide_newly_observed_child_gaps() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            place(&ctx, &state, BUY).await;
            end_parent(&state, "0.002");
            *state.current_qty.lock().unwrap() = Some("0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
            set_slice(&state, "0.002");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.slices[1]["fill"]["startPosition"] = json!("0.002");
                p.slices[2]["fill"]["startPosition"] = json!("0.0025");
            }
            query_account_twaps(&ctx).await;
            assert!(ctx.risk_gate().reconcile_blocking());
            let err = ctx.reconcile_account_recovery().await.unwrap_err();
            assert!(err.contains("TWAP fill gap"), "{err}");
            assert!(ctx.risk_gate().reconcile_blocking());
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}
