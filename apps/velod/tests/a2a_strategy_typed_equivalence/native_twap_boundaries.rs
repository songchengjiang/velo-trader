//! Execution paths that span multiple plans, submissions and account reads.
use super::*;

fn opposing_summary(state: &MockLiveState, start: &str) {
    let mut p = state.native_twap.lock().unwrap();
    let t = p.starts[&42];
    p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
    p.sides.insert(43, "A");
    p.executed = Some("0.002");
    p.slices = vec![child(43, 903, true, t + 4, start)];
}

#[test]
fn summary_only_parent_cannot_hide_a_gap_at_either_force_check() {
    for (late, skew, opening) in [
        (false, false, "0.003"),
        (true, false, "0.003"),
        (false, true, "0.003"),
        (false, false, "0.002"),
    ] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                place(&ctx, &state, BUY).await;
                let manager = ctx.nuke_manager();
                let report = if late {
                    end_parent(&state, "0");
                    let (ready, entered) = tokio::sync::oneshot::channel();
                    let (resume, wait) = tokio::sync::oneshot::channel();
                    state.native_twap.lock().unwrap().pause = Some((ready, wait));
                    tokio::join!(manager.execute_nuke(true, true, None), async {
                        timeout(Duration::from_secs(5), entered)
                            .await
                            .unwrap()
                            .unwrap();
                        opposing_summary(&state, opening);
                        resume.send(()).unwrap();
                    })
                    .0
                } else {
                    opposing_summary(&state, opening);
                    if skew {
                        // The venue sent a child whose clock predates the
                        // local submission. Its start still contradicts flat.
                        let mut p = state.native_twap.lock().unwrap();
                        let earlier = p.starts[&42] - 100;
                        p.starts.insert(43, earlier);
                        p.slices[0]["fill"]["time"] = json!(earlier);
                    }
                    manager.execute_nuke(true, true, None).await
                }
                .unwrap();
                assert!(report.latched && report.close_attempts.is_empty());
                if opening == "0.002" {
                    assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                    assert!(report.verified_at_ms.is_some());
                } else {
                    assert_eq!(
                        report.state,
                        NukeTaskState::HaltedForManualReview,
                        "{report:?}"
                    );
                    assert!(report.verified_at_ms.is_none());
                    assert!(
                        report
                            .failure_reasons
                            .iter()
                            .any(|e| e.contains("TWAP fill gap")),
                        "{report:?}"
                    );
                }
                assert!(state.native_twap.lock().unwrap().exits.is_empty());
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
fn an_already_covered_summary_has_no_remaining_quantity_to_explain_a_gap() {
    for (opening, valid) in [("0.002", true), ("0.003", false)] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                place(&ctx, &state, BUY).await;
                end_parent(&state, "0.002");
                *state.current_qty.lock().unwrap() = Some("0.002");
                ctx.reconcile_account_recovery().await.unwrap();
                place(&ctx, &state, BUY).await;
                {
                    let mut p = state.native_twap.lock().unwrap();
                    let time = p.starts[&43];
                    p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                    p.slices = vec![child(43, 903, false, time, opening)];
                }
                *state.current_qty.lock().unwrap() = Some("0.004");
                query_account_twaps(&ctx).await;
                for _ in 0..2 {
                    let result = ctx.reconcile_account_recovery().await;
                    assert_eq!(result.is_ok(), valid, "{result:?}");
                    assert_eq!(ctx.risk_gate().reconcile_blocking(), !valid);
                    assert_eq!(
                        ctx.risk_gate().status().total_open_notional,
                        Decimal::from(if valid { 0 } else { 103 })
                    );
                    reconnect_account(&ctx);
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
fn summary_gap_requires_the_independent_fill_and_fresh_account() {
    run_isolated_local_test(|| async {
        let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
        host.run_hosted(move |ctx| async move {
            ready(&ctx).await;
            let id = ctx.resolve_instrument("BTC").unwrap().id();
            let _market = ctx.subscribe_manual_market(id).unwrap();
            state.btc_tick(50001, true);
            import_limit(&ctx, &state, false, false).await;
            place(&ctx, &state, BUY).await;
            opposing_summary(&state, "0.003");
            let time = state.native_twap.lock().unwrap().starts[&42];
            let gate = ctx.risk_gate();
            let err = ctx.reconcile_account_recovery().await.unwrap_err();
            assert!(err.contains("TWAP fill gap"), "{err}");
            assert!(gate.reconcile_blocking());
            assert_eq!(gate.status().total_open_notional, Decimal::from(201));
            assert_eq!(
                open_limit(&ctx, "0.002").await.unwrap_err(),
                "recovery_in_progress"
            );
            state
                .native_twap
                .lock()
                .unwrap()
                .slices
                .push(child(42, 901, false, time + 1, "0"));
            query_account_twaps(&ctx).await;
            *state.current_qty.lock().unwrap() = Some("0.001");
            assert!(ctx.reconcile_account_recovery().await.is_err());
            *state.current_qty.lock().unwrap() = None;
            state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
            state.claimed_fill.send_replace(json!({
                "coin":"BTC","px":"49000","sz":"0.001","side":"B","time":time+2,
                "oid":43,"tid":4301,"startPosition":"0.002","dir":"Open Long",
                "closedPnl":"0","hash":"0x43","crossed":false,"fee":"0.01","feeToken":"USDC"
            }));
            timeout(Duration::from_secs(3), async {
                while !ctx
                    .node
                    .cache
                    .borrow()
                    .order(&ClientOrderId::from(CLAIMED))
                    .is_some_and(|o| o.filled_qty().as_decimal() == Decimal::new(1, 3))
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(ctx.reconcile_account_recovery().await.is_err());
            *state.current_qty.lock().unwrap() = Some("0.001");
            ctx.reconcile_account_recovery().await.unwrap();
            assert!(!gate.reconcile_blocking());
            assert_eq!(gate.status().total_open_notional, Decimal::from(49));
            Ok(())
        })
        .await
        .unwrap();
        http.abort();
        ws.abort();
    });
}

#[test]
fn a_close_first_observation_protects_openings_even_during_takeover() {
    for all in [false, true] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) =
                mock_live_host(None, false, None, Some(160.into())).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _market = ctx.subscribe_manual_market(id).unwrap();
                state.btc_tick(50001, true);
                external(&state);
                let gate = ctx.risk_gate();
                let close = Command::parse_repl(if all {"close --all"} else {"close -s BTC"}).unwrap();
                let (started, rx) = tokio::sync::oneshot::channel();
                let (resume, wait) = tokio::sync::oneshot::channel();
                state.native_twap.lock().unwrap().slice_pause = Some((started, wait));
                let (result, ()) = tokio::join!(ctx.execute_manual_command(&close, None), async {
                    timeout(Duration::from_secs(4), rx).await.unwrap().unwrap();
                    assert!(gate.reconcile_blocking());
                    assert_eq!(open_limit(&ctx, "0.002").await.unwrap_err(), "recovery_in_progress");
                    resume.send(()).unwrap();
                });
                if all {
                    assert!(matches!(result.unwrap().exchange, Some(ExchangeResult::CloseBatch(b)) if b.items.is_empty()));
                } else {
                    assert_eq!(result.unwrap_err().code, "no_open_position");
                }
                state.native_twap.lock().unwrap().rows = Some(vec![]);
                for _ in 0..2 {
                    assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                    assert_eq!(gate.close_reservations(id, OrderSide::Buy).len(),1);
                    assert_eq!(open_limit(&ctx, "0.002").await.unwrap_err(), "risk_market_limit");
                    ctx.reconcile_account_recovery().await.unwrap();
                }
                end_parent(&state, "0");
                query_account_twaps(&ctx).await;
                assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                ctx.reconcile_account_recovery().await.unwrap();
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                Ok(())
            }).await.unwrap();
            http.abort();
            ws.abort();
        });
    }
}

#[test]
fn the_next_child_must_start_at_the_combined_millisecond_endpoint() {
    for (oid, opening, split_reads) in [
        (43, "0.004", true),
        (700, "0.004", false),
        (700, "0.005", true),
    ] {
        run_isolated_local_test(move || async move {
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
                let time = state.claimed_fill.borrow()["time"].as_u64().unwrap();
                let first = child(42, oid, false, time, "0");
                if split_reads {
                    state.native_twap.lock().unwrap().slices = vec![first.clone()];
                    *state.current_qty.lock().unwrap() = Some("0.004");
                    ctx.reconcile_account_recovery().await.unwrap();
                    assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
                }
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(43, "terminated"), (42, "terminated")]);
                    p.starts.insert(43, time + 1);
                    p.slices = vec![child(43, 701, false, time + 1, opening), first];
                }
                *state.current_qty.lock().unwrap() = Some("0.006");
                query_account_twaps(&ctx).await;
                for _ in 0..2 {
                    let result = ctx.reconcile_account_recovery().await;
                    assert_eq!(result.is_ok(), opening == "0.004", "{result:?}");
                    assert_eq!(ctx.risk_gate().reconcile_blocking(), opening != "0.004");
                    reconnect_account(&ctx);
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
fn each_submission_rechecks_earlier_external_identities_and_true_increments() {
    for (start, new_child) in [("0", false), ("0", true), ("0.002", false)] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let gate = ctx.risk_gate();
                place(&ctx, &state, BUY).await;
                end_parent(&state, "0");
                ctx.reconcile_account_recovery().await.unwrap();
                assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
                let old = get_atomic_clock_realtime().get_time_ms();
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                    p.starts.insert(43, old);
                    p.submits = 2;
                }
                *state.current_qty.lock().unwrap() = Some("0.002");
                ctx.reconcile_account_recovery().await.unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
                place(&ctx, &state, BUY).await;
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.rows = Some(vec![(44, "terminated"), (43, "terminated")]);
                    p.executed_by_id.insert(43, "0.002");
                    p.slices = vec![child(43, 703, false, old, start)];
                    if new_child {
                        let new = p.starts[&44];
                        p.executed_by_id.insert(44, "0.002");
                        p.slices.insert(0, child(44, 704, false, new, "0.002"));
                    }
                }
                if new_child || start != "0" {
                    let err = ctx.reconcile_account_recovery().await.unwrap_err();
                    assert!(err.contains("expected 0.004"), "{err}");
                    assert_eq!(gate.status().total_open_notional, Decimal::from(103));
                    *state.current_qty.lock().unwrap() = Some("0.004");
                }
                for step in 0..3 {
                    if step == 1 {
                        query_account_twaps(&ctx).await;
                    }
                    if step == 2 {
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
fn active_external_risk_is_reserved_without_blocking_uncontested_exits() {
    for (sell, executed, recovered, blocked) in [
        (false, "0.001", false, false),
        (true, "0.006", false, false),
        (true, "0.002", false, true),
        (true, "0.006", true, true),
    ] {
        run_isolated_local_test(move || async move {
            let (host, _dir, http, ws, state) = mock_live_host(None, false, None, None).await;
            host.run_hosted(move |ctx| async move {
                ready(&ctx).await;
                let id = ctx.resolve_instrument("BTC").unwrap().id();
                let _market = ctx.subscribe_manual_market(id).unwrap();
                open_owned(&ctx, &state, "0.008").await;
                external(&state);
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.non_reducing_sell = sell;
                    p.executed = Some(executed);
                    if recovered {
                        // The external sell flattened a prior position
                        // before VELO-FIRST opened from zero. Do not rely
                        // on the clock ticking between these two events.
                        let before_open = state.ioc_time_ms.load(Ordering::Acquire) - 1;
                        let mut sale = child(42, 700, true, before_open, "0.006");
                        sale["fill"]["sz"] = json!(executed);
                        p.slices.push(sale);
                    }
                }
                if recovered {
                    ctx.reconcile_account_recovery().await.unwrap();
                }
                let close = Command::parse_repl("close -s BTC").unwrap();
                let result = ctx.execute_manual_command(&close, None).await;
                assert_eq!(result.is_err(), blocked, "{result:?}");
                assert_eq!(state.native_twap.lock().unwrap().exits.is_empty(), blocked);
                let side = if sell {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                let holds = ctx.risk_gate().close_reservations(id, side);
                if recovered {
                    // An already restored account exit still lacks PID
                    // attribution. Only a verified terminal can retire it.
                    assert_eq!(holds.len(), 1);
                    state.native_twap.lock().unwrap().rows = Some(vec![(42, "terminated")]);
                    ctx.execute_manual_command(&close, None).await.unwrap();
                    assert_eq!(state.native_twap.lock().unwrap().exits.len(), 1);
                    assert!(
                        ctx.risk_gate()
                            .close_reservations(id, side)
                            .iter()
                            .all(|h| h.strategy_id.is_some())
                    );
                } else if blocked {
                    assert!(ctx.risk_gate().reconcile_blocking());
                    assert!(holds.is_empty());
                    assert_eq!(
                        open_limit(&ctx, "0.002").await.unwrap_err(),
                        "recovery_in_progress"
                    );
                } else {
                    assert_eq!(holds.iter().filter(|h| h.strategy_id.is_none()).count(), 1);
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
