//! Order of arrival must not change the venue timeline or a settled account cut.
use super::*;

fn time_pair(state: &MockLiveState, offset: i64) -> u64 {
    let buy = opposing_totals(state, "0.002");
    let start = buy + 3;
    state.native_twap.lock().unwrap().slices = vec![
        child(42, 812, false, buy + 1, "0"),
        child(
            43,
            813,
            true,
            start.checked_add_signed(offset).unwrap(),
            "0.002",
        ),
    ];
    start
}

#[test]
fn every_child_needs_its_own_venue_start_even_when_the_net_is_flat() {
    for offset in [-1, 0, 1] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            tokio::time::sleep(Duration::from_millis(8)).await;
            let start = time_pair(&state, offset);
            for attempt in 0..2 {
                let report = ctx
                    .nuke_manager()
                    .execute_nuke(true, true, None)
                    .await
                    .unwrap();
                assert!(report.latched && report.close_attempts.is_empty());
                assert_eq!(report.verified_at_ms.is_some(), offset >= 0, "{report:?}");
                if offset < 0 {
                    assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
                    if attempt == 0 {
                        let why = report.failure_reasons.join(" ");
                        assert!(why.contains("parent 43 oid 813 tid 913"));
                        assert!(
                            why.contains(&start.to_string())
                                && why.contains(&(start - 1).to_string())
                        );
                    }
                } else {
                    assert_eq!(report.state, NukeTaskState::CompletedLatched);
                    if attempt == 0 {
                        // A flat endpoint has no direct position fills to
                        // retire the local parent under the emergency latch.
                        assert!(ctx.risk_gate().reconcile_blocking());
                        ctx.reconcile_account_recovery().await.unwrap();
                    }
                }
            }
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
        });
    }
}

#[test]
fn an_impossible_child_first_seen_at_force_verification_cannot_be_latched_complete() {
    with_market(|ctx, state| async move {
        place(&ctx, &state, BUY).await;
        end_parent(&state, "0");
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        state.native_twap.lock().unwrap().pause = Some((tx, wait));
        tokio::join!(assert_halted(&ctx, &state), async {
            timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
            time_pair(&state, -1);
            resume.send(()).unwrap();
        });
        assert_halted(&ctx, &state).await;
    });
}

#[test]
fn an_active_identity_still_binds_a_child_during_missing_or_conflicting_history() {
    for conflict in [false, true] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            tokio::time::sleep(Duration::from_millis(8)).await;
            let start = {
                let mut p = state.native_twap.lock().unwrap();
                let start = p.starts[&42] + 3;
                p.starts.insert(43, start);
                p.sides.insert(43, "A");
                p.rows = Some(vec![(42, "activated"), (43, "activated")]);
                start
            };
            ctx.reconcile_account_recovery().await.unwrap();
            let gate = ctx.risk_gate();
            let held = gate.status().total_open_notional;
            assert!(held > Decimal::from(103));
            time_pair(&state, -1);
            {
                let mut p = state.native_twap.lock().unwrap();
                if conflict {
                    p.starts.insert(43, start - 2);
                } else {
                    p.rows = Some(vec![(42, "terminated")]);
                }
            }
            query_account_twaps(&ctx).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.starts.insert(43, start);
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.slices.clear();
            }
            for _ in 0..2 {
                let error = ctx.reconcile_account_recovery().await.unwrap_err();
                assert!(error.contains("parent 43 oid 813 tid 913"), "{error}");
                assert!(gate.reconcile_blocking());
                assert_eq!(gate.status().total_open_notional, held);
                assert_eq!(
                    open_limit(&ctx, "0.002").await.unwrap_err(),
                    "recovery_in_progress"
                );
                reconnect_account(&ctx);
            }
            assert_halted(&ctx, &state).await;
        });
    }
}

#[derive(Clone, Copy)]
enum Delivery {
    SummaryFirst,
    TailFirst,
    Together,
}

#[test]
fn late_prefix_must_reach_the_submitted_net_before_the_tail_in_every_delivery_order() {
    use Delivery::*;
    for (local, sell, order, wrong) in [
        (true, false, SummaryFirst, false),
        (false, true, SummaryFirst, false),
        (false, false, TailFirst, false),
        (false, true, Together, false),
        (true, false, Together, false),
        (false, true, SummaryFirst, true),
        (true, false, Together, true),
    ] {
        with_market(move |ctx, state| async move {
            let first = if local {
                place(&ctx, &state, BUY).await;
                state.native_twap.lock().unwrap().starts[&42]
            } else {
                external(&state);
                end_parent(&state, "0");
                let mut p = state.native_twap.lock().unwrap();
                let first = p.start.unwrap();
                p.starts.insert(42, first);
                p.submits = 1;
                if sell {
                    p.sides.insert(42, "A");
                }
                first
            };
            let net = if sell { "-0.002" } else { "0.002" };
            *state.current_qty.lock().unwrap() = Some(net);
            ctx.reconcile_account_recovery().await.unwrap();
            tokio::time::sleep(Duration::from_millis(8)).await;
            place(&ctx, &state, BUY).await;
            let second = state.native_twap.lock().unwrap().starts[&43];
            assert!(first + 1 < second);
            let head = child(42, 822, sell, first + 1, if wrong { "0.001" } else { "0" });
            let tail = child(43, 823, false, second + 1, net);
            *state.current_qty.lock().unwrap() = (!sell).then_some("0.004");
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![
                    (42, if local { "activated" } else { "terminated" }),
                    (43, "terminated"),
                ]);
                p.executed_by_id.extend([(42, "0"), (43, "0.002")]);
                if matches!(order, TailFirst) {
                    p.slices.push(tail.clone());
                }
            }
            if !matches!(order, Together) {
                ctx.reconcile_account_recovery().await.unwrap();
            }
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.executed_by_id.insert(42, "0.002");
                p.slices = vec![head];
                if !matches!(order, Together) {
                    p.slices.push(tail.clone());
                }
            }
            query_account_twaps(&ctx).await;
            for _ in 0..2 {
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), !wrong, "{result:?}");
                assert_eq!(ctx.risk_gate().reconcile_blocking(), wrong);
                if !wrong {
                    assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
                }
                state.native_twap.lock().unwrap().slices = vec![tail.clone()];
                reconnect_account(&ctx);
            }
        });
    }
}

#[test]
fn old_detail_and_new_summary_compare_at_separate_account_boundaries() {
    for (sell, wrong, stale) in [
        (false, false, false),
        (true, false, true),
        (false, true, false),
    ] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            end_parent(&state, "0.002");
            *state.current_qty.lock().unwrap() = Some("0.002");
            ctx.reconcile_account_recovery().await.unwrap();
            let t = opposing_totals(&state, "0.002");
            {
                let mut p = state.native_twap.lock().unwrap();
                if !sell {
                    p.sides.remove(&43);
                }
                p.slices.push(child(
                    42,
                    832,
                    false,
                    t + 1,
                    if wrong { "0.001" } else { "0" },
                ));
            }
            if stale {
                assert!(ctx.reconcile_account_recovery().await.is_err());
                assert!(ctx.risk_gate().reconcile_blocking());
            }
            *state.current_qty.lock().unwrap() = (!sell).then_some("0.004");
            for _ in 0..2 {
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), !wrong, "{result:?}");
                assert_eq!(ctx.risk_gate().reconcile_blocking(), wrong);
                state.native_twap.lock().unwrap().slices =
                    vec![child(43, 833, sell, t + 4, "0.002")];
                reconnect_account(&ctx);
            }
        });
    }
}
