//! A queued mutex permit alone says nothing about which account image was read.
use super::*;

#[derive(Debug)]
struct Batch {
    accounts: usize,
    history: Vec<(String, String)>,
    slices: Vec<Vec<(u64, u64)>>,
    held: Decimal,
    blocked: bool,
}

fn batch(ctx: &LiveNodeContext, state: &MockLiveState, orders: &mut usize) -> Batch {
    let reads = state.twap_reads.lock().unwrap().replace(vec![]).unwrap();
    let mut history = vec![];
    let mut slices = vec![];
    for read in reads {
        let rows = read[1].as_array().unwrap();
        if read[0] == "twapHistory" {
            let Some(parent) = rows.iter().find(|r| r["twapId"] == 42) else {
                continue;
            };
            history.push((
                parent["status"]["status"].as_str().unwrap().to_owned(),
                parent["state"]["executedSz"].as_str().unwrap().to_owned(),
            ));
        } else {
            slices.push(
                rows.iter()
                    .filter(|r| r["twapId"] == 42)
                    .map(|r| {
                        (
                            r["fill"]["oid"].as_u64().unwrap(),
                            r["fill"]["tid"].as_u64().unwrap(),
                        )
                    })
                    .collect(),
            );
        }
    }
    let count = state.order_snapshots.load(Ordering::Relaxed);
    let accounts = count - *orders;
    *orders = count;
    Batch {
        accounts,
        history,
        slices,
        held: ctx.risk_gate().status().total_open_notional,
        blocked: ctx.risk_gate().reconcile_blocking(),
    }
}

fn verify(result: Result<(), String>, seen: &Batch, bad: bool) {
    assert_eq!(seen.accounts, 1, "{seen:?} {result:?}");
    assert_eq!(seen.blocked, bad);
    assert_eq!(seen.held, Decimal::from(if bad { 103 } else { 0 }));
    if bad {
        let err = result.unwrap_err();
        assert!(err.contains("TWAP"), "{err}");
    } else {
        result.unwrap();
    }
}

// Park a waiter behind a real .004 read. Its FIFO permit is reserved as
// soon as that read finishes. Queue the next two readers before releasing
// it. Neither has joined the completed .004 read.
async fn queued(ctx: &LiveNodeContext, state: &MockLiveState, split: bool, bad: bool) {
    let first = prepare_intervals(ctx, state).await;
    let mut orders = state.order_snapshots.load(Ordering::Relaxed);
    *state.twap_reads.lock().unwrap() = Some(vec![]);
    let mut owner = Box::pin(ctx.reconcile_account_recovery());
    assert!(futures_util::poll!(&mut owner).is_pending());
    assert!(ctx.risk_gate().reconcile_blocking());
    let mut waiter = Box::pin(ctx.reconcile_account_recovery());
    assert!(futures_util::poll!(&mut waiter).is_pending());
    owner.await.unwrap();
    let initial = batch(ctx, state, &mut orders);
    eprintln!("QUEUE .004 owner done, waiter pending {initial:?}");
    assert_eq!(initial.accounts, 1);
    assert_eq!(initial.history, [("activated".into(), "0.001".into())]);
    assert_eq!(initial.held, Decimal::from(103));
    assert!(!initial.blocked);

    publish_children(state, first, split, bad);
    let mut next = Box::pin(ctx.reconcile_account_recovery());
    let mut joined = Box::pin(ctx.reconcile_account_recovery());
    assert!(futures_util::poll!(&mut next).is_pending());
    assert!(futures_util::poll!(&mut joined).is_pending());
    drop(waiter);
    let idle = batch(ctx, state, &mut orders);
    eprintln!(
        "QUEUE 42 terminal injected split={split} bad={bad}, two pending, permit returned {idle:?}"
    );
    assert_eq!(idle.accounts, 0);
    assert!(idle.history.is_empty() && idle.slices.is_empty());

    let result = next.await;
    let shared = joined.await;
    let first_read = batch(ctx, state, &mut orders);
    eprintln!("QUEUE first={result:?} shared={shared:?} {first_read:?}");
    assert_eq!(result, shared);
    reconnect_account(ctx);
    // On the next generation the first reader owns a real in-flight
    // request. Its success or failure must be shared, with one account read.
    let mut owner = std::pin::pin!(ctx.reconcile_account_recovery());
    assert!(futures_util::poll!(&mut owner).is_pending());
    let mut follower = std::pin::pin!(ctx.reconcile_account_recovery());
    assert!(futures_util::poll!(&mut follower).is_pending());
    let replay = owner.await;
    let joined = follower.await;
    assert_eq!(replay, joined);
    let after = batch(ctx, state, &mut orders);
    eprintln!("QUEUE reconnect={replay:?} shared={joined:?} {after:?}");
    verify(result, &first_read, bad);
    verify(replay, &after, bad);
    for read in [&first_read, &after] {
        assert_eq!(read.history, [("terminated".into(), "0.002".into())]);
        assert!(read.slices.iter().flatten().any(|id| *id == (941, 1041)));
    }
    if bad {
        assert_eq!(
            open_limit(ctx, "0.002").await.unwrap_err(),
            "recovery_in_progress"
        );
    }
}

#[test]
fn a_cancelled_waiter_cannot_certify_a_new_child() {
    with_market(|ctx, state| async move { queued(&ctx, &state, false, true).await });
}

#[test]
fn a_cancelled_waiter_cannot_hide_a_valid_interval() {
    with_market(|ctx, state| async move { queued(&ctx, &state, false, false).await });
}

#[test]
fn a_cancelled_waiter_cannot_hide_a_valid_split_interval() {
    with_market(|ctx, state| async move { queued(&ctx, &state, true, false).await });
}

#[test]
fn a_split_gap_is_shared_without_another_snapshot() {
    with_market(|ctx, state| async move { queued(&ctx, &state, true, true).await });
}

#[test]
fn a_cancelled_owner_does_not_count_as_a_completed_recovery() {
    with_market(|ctx, state| async move {
        let mut orders = state.order_snapshots.load(Ordering::Relaxed);
        let mut owner = Box::pin(ctx.reconcile_account_recovery());
        assert!(futures_util::poll!(&mut owner).is_pending());
        assert!(ctx.risk_gate().reconcile_blocking());
        let mut follower = Box::pin(ctx.reconcile_account_recovery());
        assert!(futures_util::poll!(&mut follower).is_pending());
        drop(owner);
        *state.twap_reads.lock().unwrap() = Some(vec![]);
        let result = follower.await;
        let read = batch(&ctx, &state, &mut orders);
        eprintln!("QUEUE cancelled owner follower={result:?} {read:?}");
        verify(result, &read, false);
    });
}
