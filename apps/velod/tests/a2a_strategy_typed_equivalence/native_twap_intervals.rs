//! Late venue detail must preserve the proof at each settled account cut.
use super::*;

async fn settle(ctx: &LiveNodeContext, state: &MockLiveState, qty: Option<&'static str>) {
    *state.current_qty.lock().unwrap() = qty;
    ctx.reconcile_account_recovery().await.unwrap();
}

async fn first_buy(ctx: &LiveNodeContext, state: &MockLiveState) -> u64 {
    place(ctx, state, BUY).await;
    let time = state.native_twap.lock().unwrap().starts[&42];
    tokio::time::sleep(Duration::from_millis(10)).await;
    end_parent(state, "0.002");
    settle(ctx, state, Some("0.002")).await;
    time
}

async fn next_parent(ctx: &LiveNodeContext, state: &MockLiveState, sell: bool) -> u64 {
    let time = get_atomic_clock_realtime().get_time_ms();
    {
        let mut p = state.native_twap.lock().unwrap();
        p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
        p.starts.insert(43, time);
        p.executed_by_id.insert(43, "0.002");
        if sell {
            p.sides.insert(43, "A");
        }
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    settle(ctx, state, (!sell).then_some("0.004")).await;
    time
}

async fn check_force(ctx: &LiveNodeContext, valid: bool, direct: bool) {
    let report = ctx
        .nuke_manager()
        .execute_nuke(true, true, None)
        .await
        .unwrap();
    assert!(report.close_attempts.is_empty() && report.canceled_orders.is_empty());
    assert_eq!(report.verified_at_ms.is_some(), valid, "{report:?}");
    if valid {
        assert_eq!(report.state, NukeTaskState::CompletedLatched);
    } else {
        assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
        assert!(
            report.latched
                && report
                    .failure_reasons
                    .iter()
                    .any(|s| s.contains("TWAP fill gap")
                        || (!direct && s.contains("account_generation"))),
            "{report:?}"
        );
    }
}

fn flat_after_two_cuts(start: &'static str, valid: bool) {
    // Keep the full-detail control on a fresh loopback session so the
    // two preceding sweeps do not exhaust the venue request budget.
    for (direct, complete) in [(true, false), (false, false), (false, true)] {
        with_market(move |ctx, state| async move {
            let buy = first_buy(&ctx, &state).await;
            let sell = next_parent(&ctx, &state, true).await;
            assert!(buy + 1 < sell);
            state.native_twap.lock().unwrap().slices = vec![child(42, 752, false, buy + 1, start)];
            let gate = ctx.risk_gate();
            if !direct {
                query_account_twaps(&ctx).await;
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), valid, "{result:?}");
                assert_eq!(gate.reconcile_blocking(), !valid);
                if !valid {
                    let error = result.unwrap_err();
                    assert!(error.contains("TWAP fill gap"), "{error}");
                    assert_eq!(
                        open_limit(&ctx, "0.002").await.unwrap_err(),
                        "recovery_in_progress"
                    );
                }
                if complete {
                    state.native_twap.lock().unwrap().slices =
                        vec![child(43, 753, true, sell + 1, "0.002")];
                    query_account_twaps(&ctx).await;
                }
                // A failed recovery keeps the generation unusable. Check the
                // specific fill error here, before force checks readiness.
                reconnect_account(&ctx);
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), valid, "{result:?}");
                if !valid {
                    let error = result.unwrap_err();
                    assert!(error.contains("TWAP fill gap"), "{error}");
                }
            }
            check_force(&ctx, valid, direct).await;
            if direct {
                // The late child was seen for the first time by force. No
                // local position exists to certify it in the emergency path.
                assert!(gate.reconcile_blocking());
                let recovery = ctx.reconcile_account_recovery().await;
                if valid {
                    recovery.unwrap();
                } else {
                    assert!(recovery.unwrap_err().contains("TWAP fill gap"));
                }
            }
            check_force(&ctx, valid, false).await;
            assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
        });
    }
}

#[test]
fn force_rejects_a_flat_endpoint_with_an_impossible_first_opening() {
    flat_after_two_cuts("-0.002", false);
}

#[test]
fn force_retains_the_verified_sell_after_a_valid_late_buy() {
    flat_after_two_cuts("0", true);
}

#[test]
fn a_later_buy_cannot_fund_the_original_buy_or_an_earlier_external_trade() {
    for (parent, start, valid) in [(42, "0", true), (42, "0.002", false), (41, "0.004", false)] {
        with_market(move |ctx, state| async move {
            let t = first_buy(&ctx, &state).await;
            let second = next_parent(&ctx, &state, false).await;
            assert!(t + 1 < second);
            {
                let mut p = state.native_twap.lock().unwrap();
                if parent == 41 {
                    p.rows.as_mut().unwrap().push((41, "terminated"));
                    p.starts.insert(41, t);
                    p.executed_by_id.insert(41, "0.002");
                    *state.current_qty.lock().unwrap() = Some("0.006");
                }
                p.slices = vec![child(parent, 754, false, t + 1, start)];
            }
            query_account_twaps(&ctx).await;
            for _ in 0..2 {
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), valid, "{result:?}");
                assert_eq!(ctx.risk_gate().reconcile_blocking(), !valid);
                reconnect_account(&ctx);
            }
        });
    }
}

fn fragment(id: u64, oid: u64, time: u64, start: &str) -> Value {
    let mut trade = child(id, oid, false, time, start);
    trade["fill"]["sz"] = json!("0.001");
    trade
}

#[test]
fn out_of_order_partial_details_keep_each_parent_quantity_at_its_own_cut() {
    for wrong_parent in [false, true] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let t = state.native_twap.lock().unwrap().starts[&42];
            tokio::time::sleep(Duration::from_millis(12)).await;
            for (status, amount, net) in [
                ("activated", "0.001", "0.002"),
                ("terminated", "0.002", "0.004"),
            ] {
                {
                    let mut p = state.native_twap.lock().unwrap();
                    p.starts.insert(43, t);
                    p.rows = Some(vec![(42, status), (43, status)]);
                    p.executed_by_id.extend([(42, amount), (43, amount)]);
                }
                settle(&ctx, &state, Some(net)).await;
            }
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows.as_mut().unwrap().push((44, "terminated"));
                p.starts.insert(44, t + 6);
                p.sides.insert(44, "A");
                p.executed_by_id.insert(44, "0.002");
            }
            settle(&ctx, &state, Some("0.002")).await;
            // Only the penultimate trade arrives. Both parents still have
            // unobserved details in the first cut. The last cut is untouched.
            let late = fragment(if wrong_parent { 43 } else { 42 }, 762, t + 3, "0.002");
            let first = fragment(42, 760, t + 1, "0");
            let second = fragment(if wrong_parent { 42 } else { 43 }, 761, t + 2, "0.001");
            for (phase, rows) in [
                vec![late.clone()],
                vec![],
                vec![second.clone(), first.clone()],
                vec![
                    child(44, 764, true, t + 7, "0.004"),
                    fragment(43, 763, t + 4, "0.003"),
                    late,
                    second,
                    first,
                ],
            ]
            .into_iter()
            .enumerate()
            {
                state.native_twap.lock().unwrap().slices = rows;
                refill_query_budget().await;
                query_account_twaps(&ctx).await;
                reconnect_account(&ctx);
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(
                    result.is_err(),
                    phase >= 2 && wrong_parent,
                    "{phase}: {result:?}"
                );
                assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
            }
        });
    }
}

#[test]
fn an_independent_private_trade_must_follow_both_summary_cuts() {
    for early in [false, true] {
        with_market(move |ctx, state| async move {
            import_limit(&ctx, &state, false, false).await;
            let t = first_buy(&ctx, &state).await;
            let second = next_parent(&ctx, &state, false).await;
            let time = if early { t + 3 } else { second + 2 };
            private_buy(&ctx, &state, time, "0.004").await;
            state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
            *state.current_qty.lock().unwrap() = Some("0.005");
            for rows in [
                vec![],
                vec![child(42, 765, false, t + 1, "0")],
                vec![child(43, 766, false, second + 1, "0.002")],
            ] {
                state.native_twap.lock().unwrap().slices = rows;
                query_account_twaps(&ctx).await;
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_err(), early, "{result:?}");
                assert_eq!(ctx.risk_gate().reconcile_blocking(), early);
                reconnect_account(&ctx);
            }
        });
    }
}

#[test]
fn a_shared_cut_can_only_use_an_already_started_sibling_for_the_missing_prefix() {
    for available in [true, false] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let t = state.native_twap.lock().unwrap().starts[&42];
            tokio::time::sleep(Duration::from_millis(10)).await;
            let other = if available { t + 1 } else { t + 5 };
            {
                let mut p = state.native_twap.lock().unwrap();
                p.starts.insert(43, other);
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.executed_by_id.extend([(42, "0.002"), (43, "0.002")]);
            }
            settle(&ctx, &state, Some("0.004")).await;
            for rows in [
                vec![child(42, 770, false, t + 4, "0.002")],
                vec![child(43, 771, false, other, "0")],
            ] {
                state.native_twap.lock().unwrap().slices = rows;
                query_account_twaps(&ctx).await;
                let result = ctx.reconcile_account_recovery().await;
                assert_eq!(result.is_ok(), available, "{result:?}");
                assert_eq!(ctx.risk_gate().reconcile_blocking(), !available);
                assert_eq!(ctx.risk_gate().status().total_open_notional, Decimal::ZERO);
            }
        });
    }
}

#[test]
fn a_private_fill_between_two_submissions_survives_reverse_detail_delivery() {
    with_market(move |ctx, state| async move {
        import_limit(&ctx, &state, false, false).await;
        let buy = first_buy(&ctx, &state).await;
        private_buy(&ctx, &state, buy + 3, "0.002").await;
        state.native_twap.lock().unwrap().orders[0]["sz"] = json!("0.001");
        settle(&ctx, &state, Some("0.003")).await;
        place(&ctx, &state, BUY).await;
        let later = {
            let mut p = state.native_twap.lock().unwrap();
            p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
            p.executed_by_id.insert(43, "0.002");
            p.starts[&43]
        };
        tokio::time::sleep(Duration::from_millis(4)).await;
        settle(&ctx, &state, Some("0.005")).await;
        let first = child(42, 780, false, buy + 1, "0");
        let last = child(43, 781, false, later + 1, "0.003");
        for rows in [
            vec![last.clone()],
            vec![first.clone()],
            vec![],
            vec![first, last],
        ] {
            state.native_twap.lock().unwrap().slices = rows;
            query_account_twaps(&ctx).await;
            reconnect_account(&ctx);
            ctx.reconcile_account_recovery().await.unwrap();
            let gate = ctx.risk_gate();
            assert!(!gate.reconcile_blocking());
            assert_eq!(gate.status().total_open_notional, Decimal::from(49));
        }
    });
}
