//! A later submission must preserve proof of the path into its account image.
use super::*;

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
    p.rows.as_mut().unwrap().push((41, "terminated"));
    p.starts.insert(41, time);
    p.sides.insert(41, "A");
    p.executed_by_id.insert(41, size);
    p.slices.push(sale);
}

#[test]
fn repeated_submissions_cannot_erase_a_missing_sale_before_a_flat_read() {
    for (followers, early, force) in [(1, false, true), (2, false, false), (2, true, false)] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            recover_when_stable(&ctx).await.unwrap();
            let time = get_atomic_clock_realtime().get_time_ms();
            tokio::time::sleep(Duration::from_millis(10)).await;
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
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let time = signed_limit(&ctx, &state, "0").await;
            *state.current_qty.lock().unwrap() = Some("0.001");
            tokio::time::sleep(Duration::from_millis(12)).await;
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

#[test]
fn an_execution_can_finish_between_two_covered_intervals_without_changing_identity() {
    for (split, bad) in [(false, false), (true, false), (false, true), (true, true)] {
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let first = state.native_twap.lock().unwrap().starts[&42];
            tokio::time::sleep(Duration::from_millis(8)).await;
            state
                .native_twap
                .lock()
                .unwrap()
                .executed_by_id
                .insert(42, "0.001");
            for net in ["0.001", "0.002"] {
                *state.current_qty.lock().unwrap() = Some(net);
                recover_when_stable(&ctx).await.unwrap();
            }
            place(&ctx, &state, BUY).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "activated"), (43, "terminated")]);
                p.executed_by_id.insert(43, "0.002");
            }
            *state.current_qty.lock().unwrap() = Some("0.004");
            recover_when_stable(&ctx).await.unwrap();
            {
                let mut p = state.native_twap.lock().unwrap();
                let second = p.starts[&43];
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
            settle_twice(&ctx, !bad).await;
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
        with_market(move |ctx, state| async move {
            place(&ctx, &state, BUY).await;
            let a = state.native_twap.lock().unwrap().starts[&42];
            end_parent(&state, "0.002");
            *state.current_qty.lock().unwrap() = Some("0.002");
            recover_when_stable(&ctx).await.unwrap();
            let old = child(42, 952, false, a + 1, "0");
            if when == Before {
                state.native_twap.lock().unwrap().slices.push(old.clone());
                recover_when_stable(&ctx).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            let time = signed_limit(&ctx, &state, "0.002").await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            {
                let mut p = state.native_twap.lock().unwrap();
                p.rows = Some(vec![(42, "terminated"), (43, "terminated")]);
                p.starts.insert(43, time + 5);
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
            *state.current_qty.lock().unwrap() = Some(if sell { "0.003" } else { "0.007" });
            // The reconnect above may still own a shared account read.
            // Publish the new child first so that read cannot stand in
            // for the verification of 44.
            query_account_twaps(&ctx).await;
            settle_twice(&ctx, !gap).await;
        });
    }
}
