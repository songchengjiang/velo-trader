//! Real-process fault injection against the loopback-only Hyperliquid adapter.

#[path = "p0_2_compound_recovery/process.rs"]
mod process;
#[path = "p0_2_compound_recovery/venue.rs"]
mod venue;

use std::{collections::BTreeSet, fs, path::Path};

use nautilus_model::{enums::OrderStatus, identifiers::AccountId};
use rusqlite::{Connection, OpenFlags};
use rust_decimal::Decimal;
use serde_json::json;
use velo_command::{
    protocol::{ExchangeResult, NukeTaskState, RecoveryState, SmartOrderSummary},
    strategy::{StrategyState, StrategyStatus},
};
use velo_engine::{CURRENT_SCHEMA_VERSION, MIGRATIONS, VeloIntentDatabase};

use process::{Case, Daemon, until};
use venue::{Venue, now_ms};

const BUY: &str = "limit buy 0.01000 at 49000 for BTC";
const EXTERNAL_CLOID: &str = "0x0000000000000000000000000000f001";

fn quantity(raw: &str) -> Decimal {
    Decimal::from_str_exact(raw).unwrap()
}

fn read_db(path: &Path) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).expect("read daemon WAL")
}

fn intents(path: &Path) -> BTreeSet<String> {
    let db = read_db(path);
    let mut stmt = db.prepare("SELECT cloid FROM order_intents").unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn parent_status(path: &Path, id: &str) -> String {
    read_db(path)
        .query_row(
            "SELECT status FROM smart_order_parents WHERE parent_id = ?",
            [id],
            |row| row.get(0),
        )
        .unwrap()
}

async fn ready(daemon: &Daemon) {
    let status = until("execution Ready", || async {
        let status = daemon.status().await;
        (status.state == RecoveryState::Ready).then_some(status)
    })
    .await;
    assert!(status.execution_connected);
    assert!(
        status
            .db
            .as_ref()
            .is_some_and(|db| db.integrity_ok && db.writable)
    );
}

async fn connect(daemon: &Daemon, path: &Path) {
    daemon
        .command("connect")
        .await
        .expect("activate execution on owned loopback venue");
    ready(daemon).await;
    assert_eq!(
        read_db(path)
            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
}

async fn exchange(daemon: &Daemon, expression: &str) -> ExchangeResult {
    daemon
        .command(expression)
        .await
        .unwrap_or_else(|error| panic!("{expression}: {error:?}"))
        .expect("exchange result")
}

async fn assert_fills(daemon: &Daemon, venue: &Venue, expected_ids: &[u64], amount: &str) {
    // The adapter derives TradeId from common HTTP and WS fields. Match the exchange
    // order, quantity and timestamp, and require an independent TradeId for each fill.
    let expected: BTreeSet<_> = expected_ids.iter().map(|&id| venue.fill_key(id)).collect();
    assert_eq!(
        expected.len(),
        expected_ids.len(),
        "fixture fills must be distinguishable"
    );
    let (keys, unique_ids, total, count) = until("reconciled independent fills", || async {
        let ExchangeResult::Fills(fills) = exchange(daemon, "query fills for BTC").await else {
            panic!("fills reply")
        };
        // Nautilus may synthesize position reconciliation events. The loopback venue uses
        // numeric order IDs, so only its independent fills belong in this assertion.
        let venue_fills: Vec<_> = fills
            .iter()
            .filter_map(|fill| {
                fill.venue_order_id
                    .as_str()
                    .parse::<u64>()
                    .ok()
                    .map(|oid| (fill, oid))
            })
            .collect();
        let ids: BTreeSet<_> = venue_fills.iter().map(|(fill, _)| fill.trade_id).collect();
        let keys: BTreeSet<_> = venue_fills
            .iter()
            .map(|(fill, oid)| (*oid, fill.last_qty.as_decimal(), fill.ts_event.as_millis()))
            .collect();
        let total: Decimal = venue_fills
            .iter()
            .map(|(fill, _)| fill.last_qty.as_decimal())
            .sum();
        (keys.is_superset(&expected) || venue_fills.len() >= expected.len()).then_some((
            keys,
            ids.len(),
            total,
            venue_fills.len(),
        ))
    })
    .await;
    assert_eq!(keys, expected);
    assert_eq!(unique_ids, expected.len());
    assert_eq!(
        count,
        expected.len(),
        "each execution ID must appear exactly once"
    );
    assert_eq!(total, quantity(amount));
}

async fn assert_position(daemon: &Daemon, venue: &Venue, expected: &str) {
    venue.block_position_details(true);
    let result = exchange(daemon, "query positions for BTC").await;
    venue.block_position_details(false);
    let ExchangeResult::Positions(positions) = result else {
        panic!("daemon position cache reply: {result:?}")
    };
    assert_eq!(
        positions.len(),
        1,
        "expected a single BTC position: {positions:?}"
    );
    assert_eq!(positions[0].signed_decimal_qty, quantity(expected));
}

fn assert_sends(venue: &Venue, expected_attempts: usize, expected_cloids: usize) {
    let counts = venue.counts();
    eprintln!(
        "client order attempts={}, venue accepted unique cloids={}",
        counts.order_attempts, counts.accepted_cloids
    );
    assert_eq!(
        counts.order_attempts, expected_attempts,
        "actual client order legs at both ingress transports"
    );
    assert_eq!(
        counts.accepted_cloids, expected_cloids,
        "deduplicated venue receipt count"
    );
}

#[tokio::test]
async fn s1_durable_unsent_and_lost_ack_then_two_restarts_and_ws_reconnect() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let first = case.spawn(&venue, &["--ws-action-inflight", "1"]).await;
    connect(&first, &path).await;

    // The first ACK is suppressed after the independent ledger synchronizes its receipt.
    // Its sole action slot stays occupied while a second, distinct cloid commits to the WAL.
    venue.lose_next_order_reply();
    let _lost = first.begin(BUY).await;
    venue
        .wait_count("durable venue receipt without ACK", |counts| {
            counts.accepted_cloids == 1
        })
        .await;
    let accepted = venue.orders().pop().unwrap();
    let _unsent = first.begin("limit buy 0.02000 at 48000 for BTC").await;
    let pending = until(
        "second intent committed independently of the network",
        || async {
            let rows = intents(&path);
            (rows.len() == 2).then_some(rows)
        },
    )
    .await;
    assert!(pending.contains(&accepted.cloid));
    assert_sends(&venue, 1, 1);
    first.crash();
    assert_eq!(
        intents(&path),
        pending,
        "both intents must survive the crash"
    );

    // Crash again while a real startup snapshot is held at the venue.
    let second = case.spawn(&venue, &[]).await;
    let initial_reads = venue.counts().snapshot_reads;
    venue.hold_snapshot(true);
    let _recovering = second.begin("connect").await;
    venue
        .wait_count("second daemon requests recovery snapshot", |counts| {
            counts.snapshot_reads > initial_reads
        })
        .await;
    second.crash();
    assert_sends(&venue, 1, 1);
    venue.hold_snapshot(false);

    let third = case.spawn(&venue, &[]).await;
    connect(&third, &path).await;
    let before = venue.counts().fill_subscriptions;
    assert!(before > 0);
    venue.disconnect_execution();
    venue
        .wait_count("execution WS re-subscribes after close", |counts| {
            counts.fill_subscriptions > before
        })
        .await;
    let fill1 = venue.book_fill(accepted.oid, 201, quantity("0.00300"));
    let fill2 = venue.book_fill(accepted.oid, 202, quantity("0.00200"));
    venue.fills(vec![fill2.clone(), fill1.clone(), fill2, fill1]);
    assert_fills(&third, &venue, &[201, 202], "0.00500").await;
    assert_position(&third, &venue, "0.00500").await;
    assert_eq!(venue.fill_ids(), BTreeSet::from([201, 202]));
    assert_sends(&venue, 1, 1);
    third.crash();
}

async fn only_parent(daemon: &Daemon) -> SmartOrderSummary {
    let ExchangeResult::SmartOrders(mut parents) = exchange(daemon, "query algos for BTC").await
    else {
        panic!("algos reply")
    };
    assert_eq!(parents.len(), 1, "unexpected parents: {parents:?}");
    parents.pop().unwrap()
}

async fn runs(daemon: &Daemon, command: &str) -> Vec<StrategyStatus> {
    let ExchangeResult::StrategyRuns(runs) = exchange(daemon, command).await else {
        panic!("strategy reply")
    };
    runs
}

#[tokio::test]
async fn s2_strategy_stop_fences_in_flight_cancel_and_late_fills() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &["--max-market-exposure", "1250"]).await;
    connect(&daemon, &case.db_path()).await;
    case.strategy("fence", include_str!("fixtures/p0_2_fence.ts"));
    let run = runs(&daemon, "strat start fence for BTC").await.remove(0);
    venue
        .wait_count("strategy submits active child", |counts| {
            counts.accepted_cloids == 1
        })
        .await;
    let order = venue.orders().pop().unwrap();
    let parent = only_parent(&daemon).await;
    assert_eq!(parent.status, "active");
    assert!(parent.owner_strategy_id.is_some());
    venue.hold_cancels(true);
    let stop = format!("strat stop {}", run.run_id);
    let stopping = daemon.begin(&stop).await;
    venue
        .wait_count("stop dispatches cancel before late executions", |counts| {
            counts.cancel_attempts > 0
        })
        .await;

    let fill1 = venue.book_fill(order.oid, 301, quantity("0.00600"));
    let fill2 = venue.book_fill(order.oid, 302, quantity("0.00400"));
    venue.fills(vec![fill2.clone(), fill1.clone(), fill2]);
    assert_fills(&daemon, &venue, &[301, 302], "0.01000").await;
    let probe = "limit buy 0.00700 at 49000 for BTC";
    let pre_terminal = daemon.command(probe).await;
    assert_eq!(
        pre_terminal
            .expect_err("partial fills must retain the remaining reservation")
            .code,
        "risk_market_limit"
    );
    assert_sends(&venue, 1, 1);
    venue.terminal(order.oid);
    let stopped = Daemon::finish(&stop, stopping)
        .await
        .expect("strategy stop completed");
    let Some(ExchangeResult::StrategyRuns(stopped)) = stopped else {
        panic!("strategy stop reply: {stopped:?}")
    };
    let old = stopped
        .iter()
        .find(|status| status.run_id == run.run_id)
        .expect("stopped run receipt");
    assert_eq!(old.state, StrategyState::Stopped);
    assert!(!old.recent_logs.iter().any(|log| log == "late-execution"));

    case.strategy(
        "fence",
        r#"export default {
  on_order_event(ctx) { ctx.log("late-execution"); },
  on_position_event(ctx) { ctx.log("late-execution"); },
  on_smart_order_event(ctx) { ctx.log("late-execution"); },
};"#,
    );
    let next = runs(&daemon, "strat start fence for BTC").await.remove(0);
    assert_ne!(next.run_id, run.run_id);
    let next_status = format!("strat status {}", next.run_id);
    until("replacement strategy is running", || async {
        (runs(&daemon, &next_status).await[0].state == StrategyState::Running).then_some(())
    })
    .await;
    let fill3 = venue.book_fill(order.oid, 303, quantity("0.00100"));
    venue.fills(vec![fill3.clone(), fill1, fill3]);
    venue.terminal(order.oid);
    assert_fills(&daemon, &venue, &[301, 302, 303], "0.01100").await;
    assert_position(&daemon, &venue, "0.01100").await;
    let old_status = format!("strat status {}", run.run_id);
    assert!(
        runs(&daemon, &old_status).await.is_empty(),
        "frozen run must stay unregistered"
    );
    let next = runs(&daemon, &next_status).await.remove(0);
    assert!(
        !next.recent_logs.iter().any(|log| log == "late-execution"),
        "late fill delivered to the new run"
    );
    assert_sends(&venue, 1, 1);
    exchange(&daemon, probe).await;
    venue
        .wait_count(
            "explicit post-terminal probe can use the released reservation",
            |counts| counts.accepted_cloids == 2,
        )
        .await;
    assert_eq!(
        daemon
            .command(BUY)
            .await
            .expect_err("prior fills and the live probe still consume exposure")
            .code,
        "risk_market_limit"
    );
    assert_sends(&venue, 2, 2);
    daemon.crash();
}

#[tokio::test]
async fn s3_terminal_sqlite_failure_retains_reservation_and_blocks_disconnect() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let daemon = case.spawn(&venue, &["--max-market-exposure", "600"]).await;
    connect(&daemon, &path).await;
    let ExchangeResult::SmartOrder(parent) =
        exchange(&daemon, "chase buy 0.01000 to 49000 for BTC").await
    else {
        panic!("chase reply")
    };
    venue
        .wait_count("active chase child accepted", |counts| {
            counts.accepted_cloids == 1
        })
        .await;
    let oid = venue.orders()[0].oid;
    let fault = Connection::open(&path).unwrap();
    fault
        .execute_batch(
            "CREATE TRIGGER p02_terminal_fault BEFORE UPDATE ON smart_order_parents
        WHEN NEW.status = 'canceled' BEGIN SELECT RAISE(ABORT, 'p02 terminal fault'); END;",
        )
        .unwrap();
    venue.hold_cancels(true);
    let command = format!("cancel algo {}", parent.parent_id);
    let cancel = daemon.begin(&command).await;
    venue
        .wait_count("terminal write fault: cancel submitted", |counts| {
            counts.cancel_attempts > 0
        })
        .await;
    assert_eq!(parent_status(&path, &parent.parent_id), "canceling");
    venue.terminal(oid);
    let failure = Daemon::finish(&command, cancel)
        .await
        .expect_err("terminal SQLite error must be reported");
    assert_eq!(failure.code, "algo_persist_failed", "{failure:?}");
    assert_eq!(
        parent_status(&path, &parent.parent_id),
        "canceling",
        "uncommitted terminal state must not be published"
    );
    let denied = daemon
        .command("limit buy 0.00400 at 49000 for BTC")
        .await
        .expect_err("reservation still consumes the market limit");
    eprintln!(
        "terminal failure={}, additional opening denied={}",
        failure.code, denied.code
    );
    let disconnect = daemon
        .command("disconnect")
        .await
        .expect_err("disconnect must fail closed while terminal persistence is pending");
    eprintln!("disconnect denied={}", disconnect.code);
    assert!(daemon.status().await.execution_connected);
    assert_sends(&venue, 1, 1);
    drop(fault);
    daemon.crash();

    Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER p02_terminal_fault;")
        .unwrap();
    venue.hold_cancels(false);
    let restarted = case.spawn(&venue, &[]).await;
    connect(&restarted, &path).await;
    until("terminal parent committed after restart", || async {
        (parent_status(&path, &parent.parent_id) == "canceled").then_some(())
    })
    .await;
    assert_sends(&venue, 1, 1);
    exchange(&restarted, "limit buy 0.01200 at 49000 for BTC").await;
    venue
        .wait_count("explicit opening after release is accepted", |counts| {
            counts.accepted_cloids == 2
        })
        .await;
    let too_much = restarted
        .command("limit buy 0.00100 at 49000 for BTC")
        .await;
    assert_eq!(
        too_much
            .expect_err("release must leave existing reservations intact")
            .code,
        "risk_market_limit"
    );
    assert_sends(&venue, 2, 2);
    restarted.crash();
}

#[tokio::test]
async fn s4_waiting_snapshot_rejects_open_and_allows_safety_action_and_late_fill() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let before = case.spawn(&venue, &[]).await;
    connect(&before, &path).await;
    exchange(&before, BUY).await;
    venue
        .wait_count("resting GTC", |counts| counts.accepted_cloids == 1)
        .await;
    let oid = venue.orders()[0].oid;
    before.crash();

    let after = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
    venue.hold_position_snapshot(true);
    let pending = after.begin("connect").await;
    venue
        .wait_count("held post-TWAP position snapshot", |counts| {
            counts.recovery_position_holds > 0
        })
        .await;
    Daemon::finish("connect", pending)
        .await
        .expect("degraded connect");
    let status = after.status().await;
    assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
    let denial = after
        .command(BUY)
        .await
        .expect_err("opening while waiting must be denied");
    eprintln!("degraded opening denied={}", denial.code);
    venue.order_update(oid);
    until(
        "owned order delivered through WS during held snapshot",
        || async {
            match exchange(&after, "query orders for BTC").await {
                ExchangeResult::Orders(orders) => (!orders.is_empty()).then_some(()),
                other => panic!("open orders reply: {other:?}"),
            }
        },
    )
    .await;
    venue.hold_cancels(true);
    let cancel = after.begin("cancel all for BTC").await;
    venue
        .wait_count(
            "cancel reaches venue while snapshot remains held",
            |counts| counts.cancel_attempts > 0,
        )
        .await;
    let fill = venue.book_fill(oid, 401, quantity("0.00200"));
    venue.fills(vec![fill.clone(), fill]);
    assert_fills(&after, &venue, &[401], "0.00200").await;
    assert_eq!(
        after.status().await.state,
        RecoveryState::WaitingForReconciliation
    );
    venue.terminal(oid);
    let result = Daemon::finish("cancel all", cancel).await.unwrap();
    let Some(ExchangeResult::CancelBatch(batch)) = result else {
        panic!("cancel batch reply: {result:?}")
    };
    assert_eq!(batch.canceled, 1);
    venue.hold_position_snapshot(false);
    venue.hold_cancels(false);
    ready(&after).await;
    assert_fills(&after, &venue, &[401], "0.00200").await;
    assert_position(&after, &venue, "0.00200").await;
    assert_sends(&venue, 1, 1);
    after.crash();
}

#[tokio::test]
async fn s5_interrupted_nuke_stays_latched_with_ambiguous_native_twap() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let before = case.spawn(&venue, &[]).await;
    connect(&before, &path).await;
    exchange(&before, BUY).await;
    venue
        .wait_count("owned order for nuke", |counts| counts.accepted_cloids == 1)
        .await;
    let _twap = before.begin("twap buy 0.01000 over 15 for BTC").await;
    venue
        .wait_count(
            "native TWAP request accepted without a unique reply",
            |counts| counts.twap_attempts == 1,
        )
        .await;
    venue.add_ambiguous_twaps();
    venue.hold_cancels(true);
    let _nuke = before.begin("nuke --all").await;
    let task_id = until("nuke Canceling committed to WAL", || async {
        read_db(&path)
            .query_row(
                "SELECT task_id FROM nuke_tasks WHERE state = 'canceling'",
                [],
                |row| row.get::<_, String>(0),
            )
            .ok()
    })
    .await;
    venue
        .wait_count("nuke cancellation in flight", |counts| {
            counts.cancel_attempts > 0
        })
        .await;
    before.crash();

    venue.hold_cancels(false);
    let after = case.spawn(&venue, &[]).await;
    after
        .command("connect")
        .await
        .expect("reconnect latched account");
    let resumed = until("nuke restart elects operator review", || async {
        after.status().await.nuke_task.filter(|task| {
            matches!(
                task.state,
                NukeTaskState::HaltedForManualReview | NukeTaskState::CompletedLatched
            )
        })
    })
    .await;
    assert_eq!(resumed.task_id, task_id);
    assert_eq!(
        resumed.state,
        NukeTaskState::HaltedForManualReview,
        "ambiguous native TWAP must prohibit success: {resumed:?}"
    );
    assert!(resumed.latched);
    assert!(after.command(BUY).await.is_err());
    assert_eq!(venue.counts().twap_attempts, 1);
    assert_eq!(venue.counts().twap_cancels, 0);
    assert_eq!(after.status().await.native_unconfirmed_count, 1);
    assert_sends(&venue, 1, 1);
    after.crash();
}

#[tokio::test]
async fn s6_reduce_only_ioc_keeps_actual_fill_and_cancels_remainder_after_restart() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    venue.seed_position(quantity("0.03000"));
    let before = case.spawn(&venue, &[]).await;
    connect(&before, &path).await;
    venue.partial_next_ioc(quantity("0.00743"));
    exchange(&before, "sell 0.01000 reduce for BTC").await;
    venue
        .wait_count("partial IOC accepted", |counts| counts.accepted_cloids == 1)
        .await;
    let order = venue.orders().remove(0);
    assert!(order.reduce_only);
    assert_eq!(order.tif, "Ioc");
    assert_eq!(order.remaining, quantity("0.00257"));
    assert_eq!(order.status, "canceled");
    before.crash();

    let after = case.spawn(&venue, &[]).await;
    connect(&after, &path).await;
    let ExchangeResult::Orders(open) = exchange(&after, "query orders for BTC").await else {
        panic!("open orders reply")
    };
    assert!(open.is_empty(), "terminal IOC cannot appear open: {open:?}");
    let ExchangeResult::OrderHistory(history) = exchange(&after, "query history for BTC").await
    else {
        panic!("order history reply")
    };
    let closed = history
        .iter()
        .find(|report| report.venue_order_id.to_string() == order.oid.to_string())
        .expect("terminal IOC report");
    assert_eq!(closed.order_status, OrderStatus::Canceled);
    assert_eq!(closed.filled_qty.as_decimal(), quantity("0.00743"));
    assert_fills(&after, &venue, &[order.oid + 100_000], "0.00743").await;
    assert_position(&after, &venue, "0.02257").await;
    assert_sends(&venue, 1, 1);
    let pending = after.status().await.pending_count;
    let intent_retained = intents(&path).contains(&order.cloid);
    eprintln!(
        "terminal reduce-only IOC fill=0.00743, canceled remainder=0.00257, pending={pending}, intent retained={intent_retained}"
    );
    assert_eq!(
        pending, 0,
        "terminal IOC must leave no pending intent after recovery"
    );
    after.crash();
}

fn init_db(path: &Path) -> VeloIntentDatabase {
    VeloIntentDatabase::open(path, AccountId::from("HYPERLIQUID-001"))
        .expect("seed with current real schema")
}

#[tokio::test]
async fn s6_pr27_historical_reduce_only_ioc_sample_preserves_all_independent_fills() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let sample = venue.seed_pr27_ioc_sample();
    let ids: Vec<_> = venue.fill_ids().into_iter().collect();
    assert_eq!(ids.len(), 36);
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    let ExchangeResult::Orders(open) = exchange(&daemon, "query orders for BTC").await else {
        panic!("open orders reply")
    };
    assert!(open.is_empty());
    let ExchangeResult::OrderHistory(history) = exchange(&daemon, "query history for BTC").await
    else {
        panic!("history reply")
    };
    for (oid, expected) in sample {
        let closed = history
            .iter()
            .find(|order| order.venue_order_id.to_string() == oid.to_string())
            .expect("terminal order from #27");
        assert_eq!(closed.order_status, OrderStatus::Canceled);
        assert_eq!(closed.quantity.as_decimal(), Decimal::ONE);
        assert_eq!(closed.filled_qty.as_decimal(), expected);
    }
    assert_fills(&daemon, &venue, &ids, "0.14861").await;
    assert_sends(&venue, 0, 0);
    daemon.crash();
}

async fn must_refuse(case: &Case, venue: &Venue, expected: Option<&str>) {
    let path = case.db_path();
    let bytes = fs::read(&path).unwrap();
    let daemon = case.spawn(venue, &[]).await;
    let reply = daemon.command("connect").await;
    let after = fs::read(&path).unwrap();
    let unchanged = bytes == after;
    let execution_enabled = daemon.info().await.execute_enabled;
    eprintln!(
        "connect reply={reply:?}, execution enabled={execution_enabled}, database file preserved={unchanged}"
    );
    let error = reply.expect_err("connect must refuse the incompatible state DB");
    if let Some(code) = expected {
        assert_eq!(error.code, code);
    }
    assert!(!execution_enabled);
    assert!(unchanged, "database was overwritten");
    assert_sends(venue, 0, 0);
    daemon.crash();
}

#[tokio::test]
async fn incompatible_database_is_refused_and_preserved() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    drop(init_db(&path));
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO schema_migrations VALUES (?1, 'future schema', 1)",
            [CURRENT_SCHEMA_VERSION + 1],
        )
        .unwrap();
    must_refuse(&case, &venue, Some("db_schema_version_too_new")).await;
}

#[tokio::test]
async fn supported_old_database_is_refused_and_preserved() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let backup_dir = case.root().join("old-backups");
    drop(
        VeloIntentDatabase::open_with_migrations_for_test(
            &path,
            AccountId::from("HYPERLIQUID-001"),
            Some(&backup_dir),
            &MIGRATIONS[..2],
        )
        .unwrap(),
    );
    must_refuse(&case, &venue, None).await;
}

#[tokio::test]
async fn interrupted_database_creation_is_refused_and_preserved() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    Connection::open(case.db_path()).unwrap().execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL);").unwrap();
    must_refuse(&case, &venue, Some("db_migration_checksum_mismatch")).await;
}

#[tokio::test]
async fn corrupt_database_and_missing_same_version_shape_are_refused_and_preserved() {
    for fault in ["truncated database", "missing table", "missing column"] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let path = case.db_path();
        drop(init_db(&path));
        let error = match fault {
            "truncated database" => {
                let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
                file.set_len(64).unwrap();
                "db_integrity_check_failed"
            }
            "missing table" => {
                Connection::open(&path)
                    .unwrap()
                    .execute_batch("DROP TABLE nuke_tasks;")
                    .unwrap();
                "testnet_execution_init_failed"
            }
            _ => {
                Connection::open(&path)
                    .unwrap()
                    .execute_batch(
                        "ALTER TABLE account_risk_settings RENAME COLUMN paused TO wrong_paused;",
                    )
                    .unwrap();
                "testnet_execution_init_failed"
            }
        };
        eprintln!("invalid database fault={fault}");
        must_refuse(&case, &venue, Some(error)).await;
    }
}

#[tokio::test]
async fn new_database_with_orphan_order_reconciles_read_only_and_blocks_opening() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    venue.seed_external_order(EXTERNAL_CLOID);
    let daemon = case.spawn(&venue, &[]).await;
    assert!(!case.db_path().exists());
    assert!(!daemon.info().await.execute_enabled);
    assert!(!matches!(
        daemon.command(BUY).await,
        Ok(Some(ExchangeResult::Order(_)))
    ));
    assert_sends(&venue, 0, 0);
    daemon
        .command("connect")
        .await
        .expect("read venue state on connect");
    let status = daemon.status().await;
    let attempt = daemon.command(BUY).await;
    if matches!(attempt, Ok(Some(ExchangeResult::Order(_)))) {
        venue
            .wait_count("opening admitted next to an orphan order", |counts| {
                counts.order_attempts != 0
            })
            .await;
    }
    eprintln!(
        "orphan reconciliation state={:?}, opening result={attempt:?}",
        status.state
    );
    assert!(
        !intents(&case.db_path()).contains(EXTERNAL_CLOID),
        "orphan order became owned"
    );
    assert_eq!(venue.orders()[0].status, "open");
    assert_sends(&venue, 0, 0);
    assert!(
        attempt.is_err(),
        "opening must remain blocked beside an unreconciled orphan"
    );
    daemon.crash();
}

#[tokio::test]
async fn restored_old_backup_books_late_fill_without_resubmission() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let backup = case.root().join("old.sqlite3");
    init_db(&path)
        .backup_to(&backup)
        .expect("create real pre-trade backup");
    let before = case.spawn(&venue, &[]).await;
    connect(&before, &path).await;
    exchange(&before, BUY).await;
    venue
        .wait_count("post-backup venue receipt", |counts| {
            counts.accepted_cloids == 1
        })
        .await;
    let order = venue.orders().remove(0);
    let owner_epoch = before.status().await.db.unwrap().owner_epoch;
    before.crash();

    VeloIntentDatabase::restore_from_backup(&backup, &path).expect("restore actual old snapshot");
    assert!(intents(&path).is_empty());
    let after = case.spawn(&venue, &[]).await;
    connect(&after, &path).await;
    assert!(after.status().await.db.unwrap().owner_epoch > owner_epoch);
    let fill = venue.book_fill(order.oid, 501, quantity("0.00200"));
    venue.fills(vec![fill.clone(), fill]);
    assert_fills(&after, &venue, &[501], "0.00200").await;
    assert_position(&after, &venue, "0.00200").await;
    assert!(
        intents(&path).is_empty(),
        "stale backup must not claim the orphan intent"
    );
    assert_sends(&venue, 1, 1);
    after.crash();
}

#[tokio::test]
async fn pr30_candle_drop_invalidates_indicator_and_keeps_execution_reports() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    case.strategy("candle_gap", include_str!("fixtures/p0_2_candle_gap.ts"));
    let run = runs(&daemon, "strat start candle_gap candle 1m for BTC")
        .await
        .remove(0);
    let status_command = format!("strat status {}", run.run_id);
    venue
        .wait_count("candle subscription", |counts| {
            counts.candle_subscriptions > 0
        })
        .await;
    let minute = 60_000;
    let start = (now_ms() / minute + 10) * minute;
    let frame = |index: u64| {
        let open = start + index * minute;
        json!({"t": open, "T": open + minute - 1, "s": "BTC", "i": "1m", "o": "50000.0",
            "h": "50001.0", "l": "49999.0", "c": "50000.0", "v": "1.0", "n": 1})
    };
    venue.push("candle", (0..=3).map(frame).collect());
    venue
        .wait_count("strategy submits after indicator warmup", |counts| {
            counts.accepted_cloids == 1
        })
        .await;
    let oid = venue.orders()[0].oid;
    let baseline_fill = venue.book_fill(oid, 600, quantity("0.00100"));
    venue.fills(vec![baseline_fill]);
    assert_fills(&daemon, &venue, &[600], "0.00100").await;
    until(
        "strategy sees execution before market queue congestion",
        || async {
            let status = runs(&daemon, &status_command).await.remove(0);
            status
                .recent_logs
                .iter()
                .any(|entry| entry == "execution-fill:0.001")
                .then_some(())
        },
    )
    .await;
    assert_eq!(
        runs(&daemon, &format!("strat pause {}", run.run_id)).await[0].state,
        StrategyState::Paused
    );
    venue.push("candle", (4..=4_123).map(frame).collect());
    let dropped = until("strategy observes its exact market queue drop", || async {
        let status = runs(&daemon, &status_command).await.remove(0);
        (status.bars_dropped >= 24).then_some(status)
    })
    .await;
    let resumed = runs(&daemon, &format!("strat resume {}", run.run_id))
        .await
        .remove(0);
    assert_eq!(resumed.state, StrategyState::Running);
    assert!(
        resumed.bars_processed < 4099,
        "the market backlog must still be pending at resume"
    );
    let fill = venue.book_fill(oid, 601, quantity("0.00300"));
    venue.fills(vec![fill.clone(), fill]);
    assert_fills(&daemon, &venue, &[600, 601], "0.00400").await;
    until("backlogged closed bars drained", || async {
        let status = runs(&daemon, &status_command).await.remove(0);
        (status.bars_processed >= 4099).then_some(())
    })
    .await;
    venue.push("candle", (4_124..=4_128).map(frame).collect());
    let status = until("post-drop closed bars delivered", || async {
        let status = runs(&daemon, &status_command).await.remove(0);
        (status.bars_processed >= 4104).then_some(status)
    })
    .await;
    assert_eq!(status.bars_dropped, 24);
    assert_eq!(dropped.bars_dropped, status.market_events_dropped);
    eprintln!(
        "candle drops={}, indicator and execution markers={:?}",
        status.bars_dropped, status.recent_logs
    );
    assert_sends(&venue, 1, 1);
    let rewarm: Vec<_> = status
        .recent_logs
        .iter()
        .filter(|entry| entry.starts_with("post-drop-ema:"))
        .map(String::as_str)
        .collect();
    let execution_count = status
        .recent_logs
        .iter()
        .filter(|entry| *entry == "execution-fill:0.003")
        .count();
    assert_eq!(
        (rewarm.as_slice(), execution_count),
        (
            [
                "post-drop-ema:1:warming",
                "post-drop-ema:2:warming",
                "post-drop-ema:3:ready"
            ]
            .as_slice(),
            1
        ),
        "indicator must invalidate and rewarm from contiguous bars, and execution must survive market queue congestion"
    );
    daemon.crash();
}
