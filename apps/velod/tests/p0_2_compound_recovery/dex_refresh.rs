//! Same-connection refreshes in a real daemon with a held DEX response.
use super::*;
use std::sync::Arc;
use tokio::time::timeout;
use venue::dex_round::{Fault, Round};

// Only the real watcher consumes this orderUpdates notification. No
// disconnect or foreground reconciliation is needed to start the sweep.
async fn hold_refresh(venue: &Venue, daemon: &Daemon, fault: Fault) -> Arc<Round> {
    venue.seed_external_order(EXTERNAL_CLOID);
    let round = venue.arm_dex_refresh(fault);
    venue.terminal(9000);
    timeout(Duration::from_secs(4), round.wait_for_slow_request())
        .await
        .expect("background refresh");
    // Observe the failed gate before the 6s timeout. HTTP delivery alone
    // cannot establish that the adapter has processed the response.
    if fault != Fault::Healthy {
        timeout(
            Duration::from_secs(2),
            until("known failure", || async {
                (daemon.status().await.state == RecoveryState::WaitingForReconciliation)
                    .then_some(())
            }),
        )
        .await
        .expect("bad DEX evidence left the account tradable");
    }
    // Other queries may run normally. Only the captured sibling stays held.
    round.allow_new_queries();
    round
}

async fn small_order(venue: &Venue, daemon: &Daemon) -> u64 {
    let conn = daemon.begin("limit buy 0.00020 at 50000 for BTC").await;
    venue.wait_count("small", |c| c.order_attempts == 1).await;
    let oid = venue.orders()[0].oid;
    venue.order_update(oid);
    Daemon::finish("small", conn).await.unwrap();
    oid
}

async fn exercise(fault: Fault) {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    daemon
        .command("connect max-account-exposure 500")
        .await
        .unwrap();
    ready(&daemon).await;
    let connections = venue.counts().fill_subscriptions;
    assert_eq!(connections, 1);
    let drift = if fault == Fault::Drift {
        Some(small_order(&venue, &daemon).await)
    } else {
        None
    };
    let round = hold_refresh(&venue, &daemon, fault).await;
    let status = daemon.status().await;
    assert!(status.execution_connected);
    let count = venue.counts().order_attempts;
    if fault == Fault::Healthy {
        assert_eq!(status.state, RecoveryState::Ready);
        let conn = daemon.begin(BUY).await;
        timeout(
            Duration::from_secs(2),
            venue.wait_count("healthy opening", |c| c.order_attempts > count),
        )
        .await
        .unwrap();
        assert_eq!(venue.counts().order_attempts, count + 1);
        assert_eq!(round.ws_openings(), 1);
        eprintln!("DEX {fault:?} Ready held=true ws_openings=1 subscriptions={connections}");
        round.release();
        Daemon::finish(BUY, conn).await.unwrap();
    } else {
        let err = timeout(Duration::from_secs(2), daemon.command(BUY))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code, "reconciliation_required");
        assert_eq!(venue.counts().order_attempts, count);
        if let Some(oid) = drift {
            // Change the local cache after the bad reply and make all further
            // reads healthy. An internal cache-drift retry must not erase it.
            venue.fills(vec![venue.book_fill(oid, 66555, quantity("0.00020"))]);
            venue.complete_fill(oid);
            timeout(
                Duration::from_secs(2),
                until("cache fill", || async {
                    (!cached_fills(&daemon).await.is_empty()).then_some(())
                }),
            )
            .await
            .unwrap();
        }
        assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
        assert_eq!(round.ws_openings(), 0);
        eprintln!(
            "DEX {fault:?} state={:?} held=true error={} ws_openings=0 subscriptions={connections}",
            status.state, err.code
        );
        round.release();
        let detail = timeout(
            Duration::from_secs(2),
            until("original error", || async {
                daemon.status().await.last_error
            }),
        )
        .await
        .expect("failed round was lost");
        let expected = match fault {
            Fault::Malformed => "missing assetPositions array",
            Fault::Conflict => "Conflicting open orders for oid 70001",
            _ => "unknown non-zero position",
        };
        assert!(detail.contains(expected), "{detail}");
        let reads = round.xyz_reads();
        let snapshots = venue.counts().snapshot_reads;
        assert_eq!(venue.counts().order_attempts, count);
        ready(&daemon).await;
        assert!(round.xyz_reads() > reads);
        assert!(venue.counts().snapshot_reads > snapshots);
        assert_eq!(round.ws_openings(), 0);
        daemon.command(BUY).await.unwrap();
        assert_eq!(venue.counts().order_attempts, count + 1);
        assert_eq!(round.ws_openings(), 1);
        eprintln!(
            "DEX {fault:?} release_error={detail} fresh=Ready ws_openings=1 subscriptions={}",
            venue.counts().fill_subscriptions
        );
    }
    assert_eq!(venue.counts().fill_subscriptions, connections);
    daemon.crash();
}

#[tokio::test]
async fn unknown_position() {
    exercise(Fault::Unknown).await
}
#[tokio::test]
async fn malformed_position() {
    exercise(Fault::Malformed).await
}
#[tokio::test]
async fn conflicting_orders() {
    exercise(Fault::Conflict).await
}
#[tokio::test]
async fn cache_drift() {
    exercise(Fault::Drift).await
}
#[tokio::test]
async fn healthy_refresh() {
    exercise(Fault::Healthy).await
}

#[tokio::test]
async fn safety_actions_while_bad_snapshot_is_pending() {
    for action in ["cancel all for BTC", "close", "nuke --all"] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let daemon = case.spawn(&venue, &[]).await;
        daemon
            .command("connect max-account-exposure 500")
            .await
            .unwrap();
        ready(&daemon).await;
        let close = action == "close";
        if close {
            venue.seed_position(quantity("0.01"));
        } else {
            small_order(&venue, &daemon).await;
        }
        let round = hold_refresh(&venue, &daemon, Fault::Unknown).await;
        let before = venue.counts();
        let conn = daemon.begin(action).await;
        timeout(
            Duration::from_secs(3),
            venue.wait_count(action, |c| {
                if close {
                    c.order_attempts > before.order_attempts
                } else {
                    c.cancel_attempts > before.cancel_attempts
                }
            }),
        )
        .await
        .unwrap_or_else(|_| panic!("no safety action for {action}"));
        let after = venue.counts();
        assert_eq!(
            after.order_attempts,
            before.order_attempts + usize::from(close)
        );
        if close {
            let leg = venue.orders().into_iter().find(|o| o.oid != 9000).unwrap();
            assert!(leg.reduce_only);
            assert_eq!(leg.side, "A");
            assert_eq!(leg.quantity, quantity("0.01"));
        } else {
            assert_eq!(after.cancel_attempts, before.cancel_attempts + 1);
        }
        assert_eq!(round.ws_openings(), 0);
        eprintln!(
            "DEX safety={action} held=true cancels={} reduce={} opening=0",
            after.cancel_attempts - before.cancel_attempts,
            close
        );
        round.release();
        Daemon::finish(action, conn).await.unwrap();
        daemon.crash();
    }
}
