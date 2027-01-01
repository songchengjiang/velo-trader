//! A later submission must preserve proof of the path into its account image.
use super::*;

#[path = "native_twap_queue.rs"]
mod queue;

fn half(id: u64, oid: u64, sell: bool, time: u64, start: &str) -> Value {
    let mut fill = child(id, oid, sell, time, start);
    fill["fill"]["sz"] = json!("0.001");
    fill
}

async fn settle_twice(ctx: &LiveNodeContext, valid: bool) {
    for pass in 0..2 {
        if pass == 1 {
            reconnect_account(ctx);
        }
        let r = recover_when_stable(ctx).await;
        assert_eq!(r.is_ok(), valid, "{r:?}");
        if let Err(error) = &r {
            assert!(error.contains("TWAP"), "{error}");
        }
        assert_eq!(ctx.risk_gate().reconcile_blocking(), !valid);
        if valid {
            assert!(ctx.risk_gate().status().total_open_notional.is_zero());
        }
    }
}

async fn zero_followers(ctx: &LiveNodeContext, state: &MockLiveState, count: u64) {
    for next in 43..43 + count {
        place(ctx, state, BUY).await;
        state.native_twap.lock().unwrap().rows =
            Some((42..=next).map(|id| (id, "activated")).collect());
        recover_when_stable(ctx).await.unwrap();
    }
    let mut p = state.native_twap.lock().unwrap();
    p.rows = Some((42..43 + count).map(|id| (id, "terminated")).collect());
}

fn bridge(state: &MockLiveState, time: u64, sale: Value, size: &'static str) {
    let mut p = state.native_twap.lock().unwrap();
    let id = sale["twapId"].as_u64().unwrap();
    p.rows.as_mut().unwrap().push((id, "terminated"));
    p.starts.insert(id, time);
    p.sides.insert(id, "A");
    p.executed_by_id.insert(id, size);
    p.slices.push(sale);
}

#[test]
fn repeated_submissions_cannot_erase_a_missing_sale_before_a_flat_read() {
    for (followers, early, force) in [(1, false, true), (2, false, false), (2, true, false)] {
        with_venue_clock(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            recover_when_stable(&ctx).await.unwrap();
            let time = get_atomic_clock_realtime().get_time_ms();
            VenueClock::advance(10);
            zero_followers(&ctx, &state, followers).await;
            let held = Decimal::from(103 * (followers + 1));
            assert_eq!(ctx.risk_gate().status().total_open_notional, held);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.executed_by_id.insert(42, "0.002");
                p.slices.push(child(42, 922, false, time + 3, "-0.002"));
            }
            if force {
                for _ in 0..2 {
                    assert_halted(&ctx, &state).await;
                }
            }
            if !early {
                query_account_twaps(&ctx).await;
                settle_twice(&ctx, false).await;
                assert_eq!(ctx.risk_gate().status().total_open_notional, held);
                if !force {
                    assert_eq!(
                        open_limit(&ctx, "0.002").await.unwrap_err(),
                        "recovery_in_progress"
                    );
                }
            }
            refill_query_budget().await;
            bridge(&state, time, child(41, 921, true, time + 1, "0"), "0.002");
            query_account_twaps(&ctx).await;
            settle_twice(&ctx, true).await;
            assert!(state.native_twap.lock().unwrap().exits.is_empty());
        });
    }
}

#[test]
fn a_previously_counted_private_trade_still_constrains_a_late_first_child() {
    for (copy, force) in [(false, true), (false, false), (true, false)] {
        with_venue_clock(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let time = signed_limit(&ctx, &state, "0").await;
            *state.current_qty.lock().unwrap() = Some("0.001");
            VenueClock::advance(12);
            zero_followers(&ctx, &state, 1).await;
            let mut fill = half(42, 932, false, time + 6, "0");
            if copy {
                fill["fill"]["oid"] = json!(90000);
                fill["fill"]["tid"] = json!(90000);
                fill["fill"]["time"] = json!(time);
            }
            {
                let mut p = state.native_twap.lock().unwrap();
                p.executed_by_id.insert(42, "0.001");
                p.slices.push(fill);
            }
            if force {
                assert_halted(&ctx, &state).await;
                return;
            }
            if !copy {
                settle_twice(&ctx, false).await;
                assert_eq!(
                    ctx.risk_gate().status().total_open_notional,
                    Decimal::from(206)
                );
                bridge(
                    &state,
                    time + 1,
                    half(41, 931, true, time + 3, "0.001"),
                    "0.001",
                );
            }
            query_account_twaps(&ctx).await;
            settle_twice(&ctx, true).await;
        });
    }
}

async fn prepare_intervals(ctx: &LiveNodeContext, state: &MockLiveState) -> u64 {
    place(ctx, state, BUY).await;
    let first = state.native_twap.lock().unwrap().starts[&42];
    state
        .native_twap
        .lock()
        .unwrap()
        .executed_by_id
        .insert(42, "0.001");
    for net in ["0.001", "0.002"] {
        *state.current_qty.lock().unwrap() = Some(net);
        recover_when_stable(ctx).await.unwrap();
    }
    place(ctx, state, BUY).await;
    {
        let mut p = state.native_twap.lock().unwrap();
        p.rows = Some(vec![(42, "activated"), (43, "terminated")]);
        p.executed_by_id.insert(43, "0.002");
    }
    *state.current_qty.lock().unwrap() = Some("0.004");
    first
}

fn publish_children(state: &MockLiveState, first: u64, split: bool, bad: bool) {
    let mut p = state.native_twap.lock().unwrap();
    let second = p.starts[&43];
    assert!(first + 2 < second);
    p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
    p.executed_by_id.insert(42, "0.002");
    p.slices = vec![child(43, 943, false, second + 1, "0.002")];
    let from = if bad { "0.001" } else { "0" };
    if split {
        p.slices.push(half(42, 942, false, first + 2, "0.001"));
        p.slices.push(half(42, 941, false, first + 1, from));
    } else {
        p.slices.push(child(42, 941, false, first + 1, from));
    }
}

#[test]
fn an_execution_can_finish_between_two_covered_intervals_without_changing_identity() {
    check_interval_recovery(false);
}

#[test]
fn explicit_progress_preserves_the_same_interval_constraints() {
    check_interval_recovery(true);
}

fn check_interval_recovery(explicit: bool) {
    for (split, bad) in [(false, false), (true, false), (false, true), (true, true)] {
        with_market(move |ctx, state| async move {
            let first = prepare_intervals(&ctx, &state).await;
            recover_when_stable(&ctx).await.unwrap();
            publish_children(&state, first, split, bad);
            if explicit {
                query_account_twaps(&ctx).await;
            }
            settle_twice(&ctx, !bad).await;
            if bad {
                assert_eq!(
                    ctx.risk_gate().status().total_open_notional,
                    Decimal::from(103)
                );
            }
        });
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Arrival {
    Before,
    Together,
    After,
}

#[test]
fn a_signed_fill_before_a_new_summary_preserves_the_opening_for_the_next_parent() {
    use Arrival::*;
    for (when, sell, gap) in [
        (Before, false, false),
        (Together, false, false),
        (After, false, false),
        (Before, true, false),
        (Together, true, false),
        (After, true, false),
        (Together, true, true),
        (After, false, true),
    ] {
        signed_fill_then_summary(when, sell, gap, 5);
    }
}

#[test]
fn an_already_started_summary_keeps_its_proven_position_after_the_private_fill() {
    use Arrival::*;
    for (when, sell, offset, gap) in [
        (Before, false, -5, false),
        (Together, false, -5, false),
        (After, true, -5, false),
        (Together, true, 0, false),
        (Before, true, -5, true),
        (After, false, 0, true),
    ] {
        signed_fill_then_summary(when, sell, gap, offset);
    }
}

fn signed_fill_then_summary(when: Arrival, sell: bool, gap: bool, offset: i64) {
    use Arrival::*;
    with_venue_clock(move |ctx, state| async move {
        place(&ctx, &state, BUY).await;
        let a = state.native_twap.lock().unwrap().starts[&42];
        VenueClock::advance(2); // The initial account image includes the child at a + 1.
        end_parent(&state, "0.002");
        *state.current_qty.lock().unwrap() = Some("0.002");
        recover_when_stable(&ctx).await.unwrap();
        let old = child(42, 952, false, a + 1, "0");
        if when == Before {
            state.native_twap.lock().unwrap().slices.push(old.clone());
            recover_when_stable(&ctx).await.unwrap();
        }
        VenueClock::advance(12);
        let time = signed_limit(&ctx, &state, "0.002").await;
        VenueClock::advance(10);
        {
            let mut p = state.native_twap.lock().unwrap();
            p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
            p.starts
                .insert(43, time.checked_add_signed(offset).unwrap());
            if sell {
                p.sides.insert(43, "A");
            }
            if when == Together {
                p.slices.push(old.clone());
            }
        }
        let end = if sell { "0.001" } else { "0.005" };
        *state.current_qty.lock().unwrap() = Some("0.003");
        assert!(
            recover_when_stable(&ctx)
                .await
                .unwrap_err()
                .contains("TWAP")
        );
        *state.current_qty.lock().unwrap() = Some(end);
        recover_when_stable(&ctx).await.unwrap();
        if when == After {
            state.native_twap.lock().unwrap().slices.push(old);
            query_account_twaps(&ctx).await;
        }
        settle_twice(&ctx, true).await;
        {
            let mut p = state.native_twap.lock().unwrap();
            p.rows.as_mut().unwrap().push((44, "terminated"));
            p.starts.insert(44, time + 8);
            p.slices.push(child(
                44,
                954,
                false,
                time + 9,
                if gap { "0.003" } else { end },
            ));
        }
        // The next account image can have an identical +0.002 adjustment.
        // Give it a distinct timestamp so it cannot reuse the previous repair ID.
        VenueClock::advance(1);
        *state.current_qty.lock().unwrap() = Some(if sell { "0.003" } else { "0.007" });
        // The reconnect above may still own a shared account read.
        // Publish the new child first so that read cannot stand in
        // for the verification of 44.
        query_account_twaps(&ctx).await;
        settle_twice(&ctx, !gap).await;
    });
}

#[test]
fn an_old_child_cannot_hide_a_gap_across_a_flat_submission() {
    for (followers, recover_first, sale) in [(1, false, false), (2, true, false), (1, true, true)] {
        with_venue_clock(move |ctx, state| async move {
            let old = get_atomic_clock_realtime().get_time_ms() - 30_000;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.start = Some(old);
                p.starts.insert(41, old);
                p.rows = Some(vec![(41, "terminated")]);
                p.executed_by_id.insert(41, "0");
            }
            query_account_twaps(&ctx).await;
            recover_when_stable(&ctx).await.unwrap();
            place(&ctx, &state, BUY).await;
            state
                .native_twap
                .lock()
                .unwrap()
                .rows
                .as_mut()
                .unwrap()
                .push((42, "activated"));
            recover_when_stable(&ctx).await.unwrap();
            let t = get_atomic_clock_realtime().get_time_ms();
            VenueClock::advance(12);
            if sale {
                let mut p = state.native_twap.lock().unwrap();
                p.starts.insert(40, t + 1);
                p.sides.insert(40, "A");
                p.rows.as_mut().unwrap().push((40, "terminated"));
                p.executed_by_id.insert(40, "0");
            }
            zero_followers(&ctx, &state, followers).await;
            let gate = ctx.risk_gate();
            let held = Decimal::from(103 * (followers + 1));
            assert_eq!(gate.status().total_open_notional, held);
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows.as_mut().unwrap().push((41, "terminated"));
                p.executed_by_id.extend([(41, "0.002"), (42, "0.002")]);
                p.slices = vec![
                    child(42, 962, false, t + 6, "-0.002"),
                    child(
                        41,
                        961,
                        false,
                        old + 2,
                        if sale { "-0.002" } else { "-0.004" },
                    ),
                ];
            }
            if sale {
                // Only a proved sale after the first submission can connect
                // its flat net to the opening of the second buy.
                bridge(&state, t + 1, child(40, 960, true, t + 3, "0"), "0.002");
            }
            if recover_first {
                query_account_twaps(&ctx).await;
                settle_twice(&ctx, sale).await;
                if !sale {
                    assert_eq!(
                        open_limit(&ctx, "0.002").await.unwrap_err(),
                        "recovery_in_progress"
                    );
                }
            }
            if !sale {
                for _ in 0..2 {
                    assert_halted(&ctx, &state).await;
                    assert_eq!(gate.status().total_open_notional, held);
                }
                let error = recover_when_stable(&ctx).await.unwrap_err();
                assert!(
                    error.contains("verified 0") && error.contains("replay reached -0.002"),
                    "{error}"
                );
                assert!(gate.reconcile_blocking());
            }
        });
    }
}

#[test]
fn a_closed_millisecond_group_uses_the_preceding_net_in_either_delivery_order() {
    for (followers, reverse, wrong) in [
        (0, false, false),
        (1, true, false),
        (2, false, false),
        (2, true, true),
    ] {
        with_venue_clock(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            recover_when_stable(&ctx).await.unwrap();
            let time = get_atomic_clock_realtime().get_time_ms() + 3;
            VenueClock::advance(12);
            zero_followers(&ctx, &state, followers).await;
            bridge(
                &state,
                time - 1,
                child(41, 971, true, time, if wrong { "-0.001" } else { "0" }),
                "0.002",
            );
            {
                let mut p = state.native_twap.lock().unwrap();
                p.executed_by_id.insert(42, "0.002");
                p.slices.push(child(
                    42,
                    972,
                    false,
                    time,
                    if wrong { "-0.003" } else { "-0.002" },
                ));
                if reverse {
                    p.slices.reverse();
                }
            }
            let result = ctx
                .nuke_manager()
                .execute_nuke(true, true, None)
                .await
                .unwrap();
            let expected = if wrong {
                NukeTaskState::HaltedForManualReview
            } else {
                NukeTaskState::CompletedLatched
            };
            assert_eq!(result.state, expected, "{result:?}");
            assert_eq!(result.verified_at_ms.is_some(), !wrong);
            assert!(
                result.close_attempts.is_empty()
                    && state.native_twap.lock().unwrap().exits.is_empty()
            );
            query_account_twaps(&ctx).await;
            settle_twice(&ctx, !wrong).await;
        });
    }
}
