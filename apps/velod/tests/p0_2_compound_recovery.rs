//! Real-process fault injection against the loopback-only Hyperliquid adapter.

#[path = "p0_2_compound_recovery/dex_refresh.rs"]
mod dex_refresh;
#[path = "p0_2_compound_recovery/external_ioc.rs"]
mod external_ioc;
#[path = "p0_2_compound_recovery/process.rs"]
mod process;
#[path = "p0_2_compound_recovery/venue.rs"]
mod venue;

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use nautilus_model::{
    enums::{OrderSide, OrderStatus},
    identifiers::{AccountId, ClientOrderId, TradeId},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use rust_decimal::Decimal;
use serde_json::json;
use velo_command::{
    protocol::{
        CommandError, Environment, ExchangeResult, NukeTaskState, PendingOrders, RecoveryState,
        RecoveryStatus, SmartOrderSummary,
    },
    strategy::{HANDOVER_DAEMON_TIMEOUT, StrategyState, StrategyStatus},
};
use velo_storage::{CURRENT_SCHEMA_VERSION, VeloIntentDatabase, deterministic_cloid_hex};

use process::{Case, Daemon, until};
use venue::{POSITION_SNAPSHOT_FAULT, Venue, now_ms};

const BUY: &str = "limit buy 0.01000 at 49000 for BTC";
const EXTERNAL_CLOID: &str = "0x0000000000000000000000000000f001";
const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ACCOUNT_ID: &str = "HYPERLIQUID-001";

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

async fn ready(daemon: &Daemon) -> RecoveryStatus {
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
    status
}

async fn connect(daemon: &Daemon, path: &Path) -> RecoveryStatus {
    daemon
        .command("connect")
        .await
        .expect("activate execution on owned loopback venue");
    let published = ready(daemon).await;
    assert_eq!(
        read_db(path)
            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    published
}

async fn exchange(daemon: &Daemon, expression: &str) -> ExchangeResult {
    daemon
        .command(expression)
        .await
        .unwrap_or_else(|error| panic!("{expression}: {error:?}"))
        .expect("exchange result")
}

async fn venue_fills(daemon: &Daemon) -> Vec<FillReport> {
    let ExchangeResult::Fills(fills) = exchange(daemon, "query fills for BTC").await else {
        panic!("venue fills reply")
    };
    fills
}

async fn cached_fills(daemon: &Daemon) -> Vec<FillReport> {
    let ExchangeResult::Fills(fills) = exchange(daemon, "query ledger fills for BTC").await else {
        panic!("fills reply")
    };
    fills
}

async fn assert_fills(
    daemon: &Daemon,
    venue: &Venue,
    expected_ids: &[u64],
    amount: &str,
) -> BTreeSet<TradeId> {
    // The adapter derives TradeId from common HTTP and WS fields. Match the exchange
    // order, quantity and timestamp, and require an independent TradeId for each fill.
    let mut expected: Vec<_> = expected_ids.iter().map(|&id| venue.fill_key(id)).collect();
    expected.sort_unstable();
    let (keys, unique_ids, total, count) = until("reconciled independent fills", || async {
        let fills = cached_fills(daemon).await;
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
        let mut keys: Vec<_> = venue_fills
            .iter()
            .map(|(fill, oid)| (*oid, fill.last_qty.as_decimal(), fill.ts_event.as_millis()))
            .collect();
        let total: Decimal = venue_fills
            .iter()
            .map(|(fill, _)| fill.last_qty.as_decimal())
            .sum();
        keys.sort_unstable();
        (venue_fills.len() >= expected.len()).then_some((keys, ids, total, venue_fills.len()))
    })
    .await;
    assert_eq!(keys, expected);
    assert_eq!(unique_ids.len(), expected.len());
    assert_eq!(
        count,
        expected.len(),
        "each execution ID must appear exactly once"
    );
    assert_eq!(total, quantity(amount));
    unique_ids
}

#[tokio::test]
async fn s1_ws_same_tid_distinct_start_positions_survive_alias_replay() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &[]).await;
    connect(&daemon, &case.db_path()).await;
    exchange(&daemon, "limit buy 0.01000 at 50000 for BTC").await;
    let oid = venue.orders()[0].oid;
    let first = venue.book_fill(oid, 211, quantity("0.002"));
    let second = venue.book_same_transaction_fill(oid, 212, quantity("0.002"), 211);
    assert_eq!(first["tid"], second["tid"]);
    assert_ne!(first["startPosition"], second["startPosition"]);
    venue.fills(vec![first.clone(), second.clone()]);
    let ids = assert_fills(&daemon, &venue, &[211, 212], "0.004").await;
    // HTTP backfill after reconnect uses different scales from the WS originals.
    venue.replace_fill_row(211, equivalent_fill(first.clone()));
    venue.replace_fill_row(212, equivalent_fill(second.clone()));
    let reads = || {
        venue
            .trace()
            .iter()
            .filter(|row| row["event"] == "fill_snapshot" && row["fill_ids"] == json!([211, 212]))
            .count()
    };
    let before = reads();
    let subscriptions = venue.counts().fill_subscriptions;
    venue.disconnect_execution();
    venue
        .wait_count("execution resubscribed", |c| {
            c.fill_subscriptions > subscriptions
        })
        .await;
    until("reconnect reads alternate decimals", || async {
        (reads() > before).then_some(())
    })
    .await;
    assert_eq!(
        ids,
        assert_fills(&daemon, &venue, &[211, 212], "0.004").await
    );
    let sentinel = venue.book_fill(oid, 213, quantity("0.001"));
    venue.fills(vec![
        equivalent_fill(first),
        equivalent_fill(second),
        sentinel,
    ]);
    assert!(ids.is_subset(&assert_fills(&daemon, &venue, &[211, 212, 213], "0.005").await));
    assert_positions(&daemon, &venue, "0", "0.005").await;
    assert_sends(&venue, 1, 1);
}

#[tokio::test]
async fn s1_same_transaction_fill_identity_survives_http_then_ws_replay() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let before = case.spawn(&venue, &[]).await;
    connect(&before, &path).await;
    // Match this fixture's authoritative clearinghouse entry price. Otherwise
    // startup correctly rejects the synthetic position for a different reason.
    exchange(&before, "limit buy 0.01000 at 50000 for BTC").await;
    let order = venue.orders().remove(0);
    before.crash();

    let first = venue.book_fill(order.oid, 211, quantity("0.002"));
    let second = venue.book_same_transaction_fill(order.oid, 212, quantity("0.002"), 211);
    assert_ne!(first["startPosition"], second["startPosition"]);
    let mut pair_without_start = [first.clone(), second.clone()];
    for row in &mut pair_without_start {
        row.as_object_mut().unwrap().remove("startPosition");
    }
    assert_eq!(pair_without_start[0], pair_without_start[1]);
    let after = case.spawn(&venue, &[]).await;
    connect(&after, &path).await;
    let from_http = assert_fills(&after, &venue, &[211, 212], "0.004").await;
    assert!(
        venue
            .trace()
            .iter()
            .any(|row| row["event"] == "fill_snapshot" && row["fill_ids"] == json!([211, 212]))
    );
    assert_positions(&after, &venue, "0", "0.004").await;
    let sentinel = venue.book_fill(order.oid, 213, quantity("0.001"));
    venue.fills(vec![second, first, sentinel]);
    let after_replay = assert_fills(&after, &venue, &[211, 212, 213], "0.005").await;
    assert!(from_http.is_subset(&after_replay));
    eprintln!(
        "same-transaction fill IDs: HTTP {}, after WS duplicates plus sentinel {}",
        from_http.len(),
        after_replay.len()
    );
    assert_positions(&after, &venue, "0", "0.005").await;
    after.crash();
    assert_sends(&venue, 1, 1);
}

async fn assert_positions(daemon: &Daemon, venue: &Venue, seed: &str, expected: &str) {
    let fills = cached_fills(daemon).await;
    let mut local_net = quantity(seed);
    for fill in fills
        .iter()
        .filter(|fill| fill.venue_order_id.as_str().parse::<u64>().is_ok())
    {
        assert_eq!(fill.account_id.as_str(), ACCOUNT_ID);
        assert_eq!(fill.instrument_id.to_string(), BTC);
        let qty = fill.last_qty.as_decimal();
        local_net += match fill.order_side {
            OrderSide::Buy => qty,
            OrderSide::Sell => -qty,
        };
    }
    assert_eq!(
        local_net,
        quantity(expected),
        "signed daemon fill book plus seed"
    );

    // Live position queries read the independent clearinghouse. They do not expose
    // the daemon's per-strategy cache. Query only after the local fill barrier.
    let trace_start = venue.trace().len();
    let result = exchange(daemon, "query positions for BTC").await;
    let ExchangeResult::PositionDetails(positions) = result else {
        panic!("authoritative position reply: {result:?}")
    };
    assert_eq!(
        positions.len(),
        1,
        "expected a single venue BTC position: {positions:?}"
    );
    let position = &positions[0].position;
    assert_eq!(position.account_id.as_str(), ACCOUNT_ID);
    assert_eq!(position.instrument_id.to_string(), BTC);
    assert_eq!(position.signed_decimal_qty, quantity(expected));
    assert!(venue.trace()[trace_start..].iter().any(|row| {
        row["event"] == "position_snapshot"
            && row["market"] == "BTC"
            && row["quantity"].as_str().map(quantity) == Some(quantity(expected))
    }));
    eprintln!(
        "BTC position evidence: daemon signed fills plus seed={local_net}, venue snapshot={}",
        position.signed_decimal_qty
    );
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
async fn close_all_wide_receipt_keeps_the_full_journal_and_counts_only_positions() {
    use velo_command::protocol::{CloseBatchSummary, Reply};

    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    venue.list_rate_limited_markets(320);
    let daemon = case
        .spawn(&venue, &["--max-order-submit-rate", "1/00:01:00"])
        .await;
    connect(&daemon, &case.db_path()).await;
    venue.seed_position(quantity("0.01000"));
    venue.partial_next_ioc(quantity("0.00743"));
    let (text, batch) =
        tokio::time::timeout(Duration::from_secs(45), case.close_all_via_cli(&daemon))
            .await
            .expect("close all CLI deadline");
    assert_sends(&venue, 1, 1);
    let journal = case.close_journal();
    let line = fs::read_to_string(&journal).unwrap();
    assert_eq!(line.lines().count(), 1);
    let mut record: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(record["event"], "close_batch_receipt");
    let Reply::CommandResult { result, .. } =
        serde_json::from_value(record["reply"].take()).unwrap()
    else {
        panic!("missing journal reply");
    };
    let Some(ExchangeResult::CloseBatch(full)) = result.exchange else {
        panic!("missing batch")
    };
    let summary = CloseBatchSummary {
        total: 321,
        submitted: 1,
        incomplete: 1,
        failed: 320,
        ..Default::default()
    };
    assert_eq!(full.omitted, 0);
    assert_eq!(full.items.len(), 321);
    assert_eq!(CloseBatchSummary::from_items(&full.items), summary);
    assert_eq!(full.summary, Some(summary));
    assert_eq!(batch.summary, full.summary);
    assert!(batch.omitted > 0 && batch.omitted < 321);
    let retained = 321 - batch.omitted;
    assert_eq!(batch.items.len(), retained + 1);
    assert_eq!(CloseBatchSummary::from_items(&batch.items).total, retained);
    assert!(
        batch
            .items
            .last()
            .unwrap()
            .outcome
            .is_truncation_indicator()
    );
    assert_eq!(text.matches("OMITTED").count(), 1);
    assert!(text.contains(journal.to_str().unwrap()));
    assert!(!text.contains("No open perpetual positions"));
    let counts = text
        .lines()
        .find(|line| line.trim_start().starts_with("321 "))
        .expect("Total 321");
    assert!(
        counts.split('|').map(str::trim).eq([
            "321",
            "1",
            "0",
            "1",
            "0",
            "320",
            "0",
            &batch.omitted.to_string(),
        ]),
        "{counts}"
    );
    eprintln!("real={retained} omitted={} CLI={counts}", batch.omitted);
}

fn assert_cache_exposure(
    error: &CommandError,
    position_qty: &str,
    entry_px: Decimal,
    open: Decimal,
) {
    assert_gross_exposure(error, position_qty, entry_px, open, false);
}

fn exposure_components(error: &CommandError) -> (Decimal, Decimal) {
    let observed = error
        .message
        .split_once("(venue ")
        .and_then(|(_, tail)| tail.split_once(", reserved "))
        .map(|(observed, rest)| (quantity(observed), rest))
        .expect("risk refusal with a local exposure breakdown");
    let (reserved, _) = observed
        .1
        .split_once(", new ")
        .expect("reservation breakdown");
    let reserved = quantity(reserved);
    (observed.0, reserved)
}

fn assert_gross_exposure(
    error: &CommandError,
    position_qty: &str,
    entry_px: Decimal,
    open: Decimal,
    cold_position: bool,
) {
    assert_eq!(error.code, "risk_market_limit");
    // The risk gate reports gross local Cache exposure and its independent reservations.
    // With these single-price, same-side fills, either the fixed quote midpoint or
    // the entry price supplies the position mark, depending on quote subscription.
    let (gross, reserved) = exposure_components(error);
    // A cold-start position delta is itself reserved until the execution
    // cache catches up. Resting orders may also have a pending reservation.
    let position = if cold_position {
        quantity(position_qty) * entry_px.max(quantity("50000"))
    } else {
        Decimal::ZERO
    };
    assert!(
        reserved >= Decimal::ZERO && reserved <= open + position,
        "{error:?}"
    );
    assert!(gross >= Decimal::ZERO, "{error:?}");
    assert!(
        [entry_px, quantity("50000")]
            .iter()
            .any(|px| quantity(position_qty) * px + open == gross + reserved),
        "unexpected position plus resting order exposure {open}: {error:?}"
    );
    eprintln!("local risk cache gross={}, reservations={reserved}", gross);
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
    let unsent_cloid = pending
        .iter()
        .find(|cloid| *cloid != &accepted.cloid)
        .unwrap();
    let accepted_cid = ioc_intent(&path, &accepted.cloid).unwrap().0;
    let unsent_intent = ioc_intent(&path, unsent_cloid).expect("original committed unsent row");
    let unsent_cid = &unsent_intent.0;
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
    let recovered = cached_order(&third, &accepted_cid)
        .await
        .expect("lost ACK order recovered by original CID");
    assert_eq!(recovered.venue_order_id.as_str(), accepted.oid.to_string());
    assert!(venue_order(&third, unsent_cid).await.is_none());
    let recovered_unsent = cached_order(&third, unsent_cid)
        .await
        .expect("unsent intent remains visible under its original CID");
    assert_eq!(recovered_unsent.order_status, OrderStatus::Submitted);
    assert_eq!(
        recovered_unsent
            .client_order_id
            .as_ref()
            .map(|id| id.as_str()),
        Some(unsent_cid.as_str())
    );
    assert_eq!(recovered_unsent.venue_order_id.as_str(), unsent_cid);
    assert!(recovered_unsent.filled_qty.as_decimal().is_zero());
    assert!(
        !venue
            .orders()
            .iter()
            .any(|order| order.cloid == *unsent_cloid)
    );
    let unsent_pending = pending_orders(&third).await.orders.iter().any(|row| {
        &row.request_id == unsent_cid && row.cloid.as_deref() == Some(unsent_cloid.as_str())
    });
    eprintln!(
        "S1 recovered accepted OID={}, unsent cached status={:?}, same CID/cloid in IPC pending={unsent_pending}",
        accepted.oid, recovered_unsent.order_status
    );
    assert!(unsent_pending);
    assert_eq!(
        ioc_intent(&path, unsent_cloid).as_ref(),
        Some(&unsent_intent)
    );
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
    assert_positions(&third, &venue, "0", "0.00500").await;
    assert_eq!(venue.fill_ids(), BTreeSet::from([201, 202]));
    third.crash();
    assert_eq!(ioc_intent(&path, unsent_cloid), Some(unsent_intent));
    assert_sends(&venue, 1, 1);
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

async fn strategy_status(daemon: &Daemon, id: &str) -> StrategyStatus {
    runs(daemon, &format!("strat status {id}"))
        .await
        .into_iter()
        .find(|run| run.run_id == id)
        .expect("registered strategy run")
}

async fn staged_handover(
    case: &Case,
    daemon: &Daemon,
    venue: &Venue,
) -> (StrategyStatus, SmartOrderSummary, venue::Order) {
    case.strategy("handover_fence", include_str!("fixtures/p0_2_fence.ts"));
    let source = runs(daemon, "strat start handover_fence for BTC")
        .await
        .remove(0);
    venue
        .wait_count("source has an actual open child", |counts| {
            counts.accepted_cloids == 1
        })
        .await;
    let parent = only_parent(daemon).await;
    assert_eq!(parent.status, "active");
    assert_eq!(
        parent.owner_strategy_id.as_deref(),
        Some(format!("VELO-STRAT-{}", source.run_id).as_str())
    );
    assert_eq!(parent.account_id, ACCOUNT_ID);
    assert_eq!(parent.instrument_id, BTC);
    assert_eq!(
        parent.owner_epoch,
        daemon.status().await.db.unwrap().owner_epoch
    );
    assert_eq!(
        committed_parent(&case.db_path(), &parent.parent_id),
        ("active".to_owned(), parent.owner_epoch, source.run_epoch),
    );
    let child = venue.orders().remove(0);
    let active_child_id = parent
        .active_child_id
        .as_deref()
        .expect("active strategy child");
    assert_eq!(deterministic_cloid_hex(active_child_id.into()), child.cloid);
    assert_eq!(parent.run_epoch, source.run_epoch);
    case.strategy(
        "handover_fence",
        include_str!("fixtures/p0_2_handover_target.ts"),
    );
    (source, parent, child)
}

async fn wait_frozen_handover(
    daemon: &Daemon,
    venue: &Venue,
    source: &StrategyStatus,
    child: &venue::Order,
) {
    until(
        "handover reaches venue cancellation for the exact source child",
        || async {
            venue.trace().into_iter().find(|row| {
                row["event"] == "cancel_attempt"
                    && (row["oid"] == child.oid || row["cloid"] == child.cloid)
            })
        },
    )
    .await;
    let frozen = strategy_status(daemon, &source.run_id).await;
    assert_eq!(frozen.state, StrategyState::Paused);
    assert!(!frozen.recent_logs.iter().any(|log| log == "late-execution"));
    assert_eq!(
        runs(daemon, "strat status")
            .await
            .iter()
            .filter(|run| run.name == "handover_fence")
            .count(),
        1
    );
    let command = format!("strat cmd {} fence_probe", source.run_id);
    let ExchangeResult::StrategyCommandResult(probe) = exchange(daemon, &command).await else {
        panic!("frozen source command receipt")
    };
    assert_eq!(probe.data["accepted"], false);
    assert!(
        probe.data["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("read-only"))
    );
}

fn fills_for_child(
    book: &[FillReport],
    order: &venue::Order,
    cid: &str,
    amounts: &[&str],
) -> Vec<(TradeId, Decimal, u64)> {
    assert_eq!(deterministic_cloid_hex(cid.into()), order.cloid);
    let oid = order.oid.to_string();
    let mut executions = Vec::new();
    for fill in book
        .iter()
        .filter(|report| report.venue_order_id.as_str() == oid)
    {
        assert_eq!(fill.client_order_id.unwrap().as_str(), cid);
        assert_eq!(fill.account_id.as_str(), ACCOUNT_ID);
        assert_eq!(fill.instrument_id.to_string(), BTC);
        assert_eq!(fill.order_side, OrderSide::Buy);
        executions.push((
            fill.trade_id,
            fill.last_qty.as_decimal(),
            fill.ts_event.as_millis(),
        ));
    }
    assert_eq!(executions.len(), amounts.len());
    executions.sort_unstable();
    assert!(executions.windows(2).all(|pair| pair[0].0 != pair[1].0));
    let mut observed: Vec<_> = executions.iter().map(|entry| entry.1).collect();
    observed.sort_unstable();
    let expected: Vec<_> = amounts.iter().map(|amount| quantity(amount)).collect();
    assert_eq!(observed, expected);
    executions
}

#[tokio::test]
async fn s2_handover_fences_old_cloid_releases_on_terminal_and_delivers_new_fill() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &["--max-market-exposure", "1250"]).await;
    connect(&daemon, &case.db_path()).await;
    let (source, parent, child) = staged_handover(&case, &daemon, &venue).await;
    let source_cid = parent.active_child_id.as_deref().unwrap();
    let source_owner = parent.owner_strategy_id.as_deref().unwrap();
    let source_position = format!("{BTC}-{source_owner}");
    case.strategy(
        "sibling",
        r#"export default { on_start(ctx) {
      void ctx.trade.limit({ side: "BUY", amount: "0.002", price: "48800" });
    }};"#,
    );
    let sibling = runs(&daemon, "strat start sibling for BTC").await.remove(0);
    venue
        .wait_count(
            "sibling has independently accepted resting order",
            |counts| counts.accepted_cloids == 2,
        )
        .await;
    let sibling_order = venue
        .orders()
        .into_iter()
        .find(|order| order.oid != child.oid)
        .unwrap();
    let sibling_oid = sibling_order.oid;
    until("sibling resting exposure in daemon cache", || async {
        cached_order(&daemon, &sibling_oid.to_string())
            .await
            .filter(|report| report.order_status == OrderStatus::Accepted)
    })
    .await;
    let command = format!("handover {} to handover_fence", source.run_id);
    venue.hold_cancels(true);
    let transfer = daemon.begin(&command).await;
    wait_frozen_handover(&daemon, &venue, &source, &child).await;
    assert_eq!(
        parent_status(&case.db_path(), &parent.parent_id),
        "canceling"
    );
    let first = venue.book_fill(child.oid, 310, quantity("0.006"));
    let second = venue.book_fill(child.oid, 311, quantity("0.004"));
    venue.fills(vec![second.clone(), first.clone()]);
    assert_fills(&daemon, &venue, &[310, 311], "0.010").await;
    let frozen_fills = fills_for_child(
        &cached_fills(&daemon).await,
        &child,
        source_cid,
        &["0.004", "0.006"],
    );
    venue.fills(vec![second.clone(), first.clone()]);
    assert!(
        !strategy_status(&daemon, &source.run_id)
            .await
            .recent_logs
            .iter()
            .any(|log| log == "late-execution")
    );
    let attempted = daemon.command("limit buy 0.007 at 49000 for BTC").await;
    let attempted = attempted.expect_err("canceling parent must still reserve the remainder");
    assert_cache_exposure(
        &attempted,
        "0.010",
        child.price,
        quantity("0.010") * child.price + sibling_order.quantity * sibling_order.price,
    );
    assert_sends(&venue, 2, 2);

    venue.terminal(child.oid);
    let Some(ExchangeResult::StrategyHandover(receipt)) = Daemon::finish(&command, transfer)
        .await
        .expect("actual handover completion")
    else {
        panic!("handover reply")
    };
    assert_eq!(receipt.from_run_id, source.run_id);
    assert_eq!(receipt.old_run_epoch, source.run_epoch);
    assert!(receipt.new_run_epoch > receipt.old_run_epoch);
    assert_eq!(receipt.canceled_orders, 1);
    // The terminal order update followed the duplicate fills on the execution WS.
    assert_eq!(
        fills_for_child(
            &cached_fills(&daemon).await,
            &child,
            source_cid,
            &["0.004", "0.006"]
        ),
        frozen_fills,
    );
    eprintln!(
        "frozen source execution book: both replays left the same two raw records and TradeIds, total 0.010"
    );
    assert!(
        runs(&daemon, &format!("strat status {}", source.run_id))
            .await
            .is_empty()
    );
    eprintln!(
        "handover complete: canceled {}, source epoch {}, same-name target epoch {}",
        receipt.canceled_orders, receipt.old_run_epoch, receipt.new_run_epoch
    );
    let target = strategy_status(&daemon, &receipt.to_run_id).await;
    assert_eq!(target.name, source.name);
    assert_eq!(target.run_epoch, receipt.new_run_epoch);
    assert_eq!(target.state, StrategyState::Running);
    assert!(target.recent_logs.iter().any(|log| log == "target-started"));
    let late = venue.book_fill(child.oid, 312, quantity("0.001"));
    venue.fills(vec![late.clone()]);
    venue.terminal(child.oid);
    assert_fills(&daemon, &venue, &[310, 311, 312], "0.011").await;
    let source_fills = fills_for_child(
        &cached_fills(&daemon).await,
        &child,
        source_cid,
        &["0.001", "0.004", "0.006"],
    );
    assert!(frozen_fills.iter().all(|fill| source_fills.contains(fill)));
    assert_positions(&daemon, &venue, "0", "0.011").await;
    assert_sends(&venue, 2, 2);
    venue.quote("49990", "50010");
    until(
        "replacement has processed a quote after old execution reports",
        || async {
            let status = strategy_status(&daemon, &target.run_id).await;
            status
                .recent_logs
                .iter()
                .any(|log| log == "target-quote-barrier")
                .then_some(status)
        },
    )
    .await;
    let flat_probe = format!("strat cmd {} target_flat_probe", target.run_id);
    assert!(matches!(
        exchange(&daemon, &flat_probe).await,
        ExchangeResult::StrategyCommandResult(_)
    ));
    let flat_result = until("target local close probe completion", || async {
        strategy_status(&daemon, &target.run_id)
            .await
            .recent_logs
            .into_iter()
            .find_map(|line| line.strip_prefix("target-flat:").map(str::to_owned))
    })
    .await;
    assert_eq!(flat_result, "no_open_position");
    assert_sends(&venue, 2, 2);
    eprintln!(
        "target flat behind source position: {flat_result}; attempts/unique unchanged at 2/2"
    );
    let target_probe = format!("strat cmd {} target_probe", target.run_id);
    assert!(matches!(
        exchange(&daemon, &target_probe).await,
        ExchangeResult::StrategyCommandResult(_)
    ));
    venue
        .wait_count(
            "explicit target probe accepted after terminal release",
            |counts| counts.accepted_cloids == 3,
        )
        .await;
    let new_order = venue.orders().pop().unwrap();
    let extra = daemon.command("limit buy 0.006 at 49000 for BTC").await;
    assert_cache_exposure(
        &extra.expect_err("sibling exposure must still reserve headroom"),
        "0.011",
        child.price,
        quantity("440.6"),
    );
    let fill = venue.book_fill(new_order.oid, 313, quantity("0.001"));
    venue.fills(vec![late, second, first, fill.clone(), fill]);
    let fill_marker = format!("target-fill:{}:", new_order.oid);
    let delivered = until(
        "replacement receives its own fill and position callbacks on the execution channel",
        || async {
            let status = strategy_status(&daemon, &target.run_id).await;
            let owns_fill = status.recent_logs.iter().any(|log| {
                log.strip_prefix(&fill_marker)
                    .is_some_and(|owner| owner.ends_with(&target.run_id))
            });
            let owns_position = status
                .recent_logs
                .iter()
                .any(|log| log.starts_with("target-position:") && log.ends_with(&target.run_id));
            (owns_fill && owns_position).then_some(status)
        },
    )
    .await;
    let fills: Vec<_> = delivered
        .recent_logs
        .iter()
        .filter(|log| log.starts_with("target-fill:"))
        .collect();
    assert_eq!(fills.len(), 1, "unexpected fill callback: {fills:?}");
    assert_fills(&daemon, &venue, &[310, 311, 312, 313], "0.012").await;
    assert_positions(&daemon, &venue, "0", "0.012").await;
    let book = cached_fills(&daemon).await;
    assert_eq!(
        fills_for_child(&book, &child, source_cid, &["0.001", "0.004", "0.006"]),
        source_fills,
    );
    let target_report = cached_order(&daemon, &new_order.oid.to_string())
        .await
        .unwrap();
    let target_cid = target_report.client_order_id.as_ref().unwrap().as_str();
    let target_fills = fills_for_child(&book, &new_order, target_cid, &["0.001"]);
    let direct = venue_fills(&daemon).await;
    assert_eq!(
        fills_for_child(&direct, &child, source_cid, &["0.001", "0.004", "0.006"]),
        source_fills,
    );
    assert_eq!(
        fills_for_child(&direct, &new_order, target_cid, &["0.001"]),
        target_fills
    );
    assert_eq!(
        venue_order(&daemon, &new_order.oid.to_string())
            .await
            .unwrap()
            .client_order_id,
        target_report.client_order_id
    );
    let target_owner = format!("VELO-STRAT-{}", target.run_id);
    let position_callbacks: Vec<_> = delivered
        .recent_logs
        .iter()
        .filter_map(|log| log.strip_prefix("target-position:"))
        .collect();
    let [position] = position_callbacks.as_slice() else {
        panic!("expected only the target's own position callback: {position_callbacks:?}")
    };
    let fields: Vec<_> = position.split(':').collect();
    let [position_id, opening_cid, signed_qty, owner] = fields.as_slice() else {
        panic!("target position identity, quantity, and owner");
    };
    assert_eq!(*opening_cid, target_cid);
    assert!(position_id.ends_with(&target_owner));
    assert_ne!(*position_id, source_position.as_str());
    assert_eq!(quantity(signed_qty), quantity("0.001"));
    assert_eq!(*owner, target_owner);
    let execution: Vec<_> = fills[0].split(':').collect();
    let [
        "target-fill",
        oid,
        cid,
        trade_id,
        qty,
        fill_position,
        fill_owner,
    ] = execution.as_slice()
    else {
        panic!("target fill callback identity");
    };
    assert_eq!(*oid, new_order.oid.to_string());
    assert_eq!(*cid, target_cid);
    assert_eq!(*trade_id, target_fills[0].0.as_str());
    assert_eq!(quantity(qty), target_fills[0].1);
    assert_eq!(*fill_position, *position_id);
    assert_eq!(*fill_owner, target_owner);
    let source_parent = format!("target-smart-order:{}:", parent.parent_id);
    assert!(
        !delivered.recent_logs.iter().any(|log| {
            ["target-fill:", "target-position:", "target-smart-order:"]
                .iter()
                .any(|prefix| log.starts_with(prefix))
                && (log.ends_with(source_owner)
                    || log.contains(source_cid)
                    || log.contains(&source_position)
                    || log.starts_with(&source_parent))
        }),
        "old source ownership after target execution barrier: {:?}",
        delivered.recent_logs
    );
    eprintln!("handover execution barrier: target fill and position received, no source events");
    let sibling_after = strategy_status(&daemon, &sibling.run_id).await;
    assert_eq!(sibling_after.state, StrategyState::Running);
    assert_eq!(sibling_after.run_epoch, sibling.run_epoch);
    assert!(
        venue
            .orders()
            .iter()
            .any(|order| order.oid == sibling_oid && order.status == "open")
    );
    assert_eq!(venue.counts().cancel_attempts, 1);
    daemon.crash();
    assert_sends(&venue, 3, 3);
}

#[tokio::test]
async fn s2_handover_cancel_timeout_keeps_source_frozen_and_reservation_held() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let daemon = case.spawn(&venue, &["--max-market-exposure", "1250"]).await;
    connect(&daemon, &case.db_path()).await;
    let (source, parent, child) = staged_handover(&case, &daemon, &venue).await;
    let command = format!("handover {} to handover_fence", source.run_id);
    venue.hold_cancels(true);
    let transfer = daemon.begin(&command).await;
    wait_frozen_handover(&daemon, &venue, &source, &child).await;
    let error = Daemon::finish_with_timeout(
        &command,
        transfer,
        HANDOVER_DAEMON_TIMEOUT + Duration::from_secs(5),
    )
    .await
    .expect_err("unresolved source cancel must abort handover");
    assert_eq!(error.code, "handover_unresolved_orders");
    assert!(error.message.contains(&parent.parent_id));
    eprintln!(
        "handover timeout code={}, same parent remained unresolved",
        error.code
    );
    wait_frozen_handover(&daemon, &venue, &source, &child).await;
    assert_eq!(
        parent_status(&case.db_path(), &parent.parent_id),
        "canceling"
    );
    assert_eq!(venue.orders()[0].status, "open");
    assert_eq!(
        daemon
            .command("limit buy 0.007 at 49000 for BTC")
            .await
            .expect_err("unresolved parent holds exposure")
            .code,
        "risk_market_limit"
    );
    daemon.crash();
    assert_sends(&venue, 1, 1);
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
    assert_positions(&daemon, &venue, "0", "0.01100").await;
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
    assert_cache_exposure(
        &daemon
            .command(BUY)
            .await
            .expect_err("prior fills and the live probe still consume exposure"),
        "0.011",
        order.price,
        quantity("343"),
    );
    assert_sends(&venue, 2, 2);
    daemon.crash();
}

#[tokio::test]
async fn s3_terminal_sqlite_failure_retains_reservation_and_blocks_disconnect() {
    run_parent_commit_fault(true).await;
}

#[tokio::test]
async fn s3_terminal_sqlite_fault_can_retry_in_place_without_resubmission() {
    run_parent_commit_fault(false).await;
}

fn committed_parent(path: &Path, parent_id: &str) -> (String, u64, u64) {
    let (status, owner, run): (String, i64, i64) = read_db(path)
        .query_row(
            "SELECT status, owner_epoch, run_epoch FROM smart_order_parents WHERE parent_id=?1",
            [parent_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("same parent and its epochs in committed SQLite");
    (status, owner.try_into().unwrap(), run.try_into().unwrap())
}

async fn run_parent_commit_fault(restart: bool) {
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
    let committed_before = ("canceling".to_owned(), parent.owner_epoch, parent.run_epoch);
    assert_eq!(committed_parent(&path, &parent.parent_id), committed_before);
    let listed = only_parent(&daemon).await;
    assert_eq!(listed.parent_id, parent.parent_id);
    assert_eq!(
        (listed.owner_epoch, listed.run_epoch),
        (parent.owner_epoch, parent.run_epoch)
    );
    assert!(listed.owner_strategy_id.is_none());
    eprintln!(
        "terminal write failed, manual parent={}, owner/run epochs={}/{}, IPC={}, WAL={}",
        listed.parent_id, listed.owner_epoch, listed.run_epoch, listed.status, committed_before.0
    );
    let denied = daemon
        .command("limit buy 0.00400 at 49000 for BTC")
        .await
        .expect_err("reservation still consumes the market limit");
    assert_eq!(denied.code, "risk_market_limit");
    assert!(denied.message.contains("reserved"));
    eprintln!(
        "terminal failure={}, additional opening denied={}",
        failure.code, denied.code
    );
    let disconnect = daemon
        .command("disconnect")
        .await
        .expect_err("disconnect must fail closed while terminal persistence is pending");
    assert_eq!(disconnect.code, "active_algos_present");
    eprintln!("disconnect denied={}", disconnect.code);
    assert!(daemon.status().await.execution_connected);
    assert_sends(&venue, 1, 1);
    let recovered = if restart {
        drop(fault);
        daemon.crash();
        assert_eq!(committed_parent(&path, &parent.parent_id), committed_before);
        Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TRIGGER p02_terminal_fault;")
            .unwrap();
        venue.hold_cancels(false);
        let daemon = case.spawn(&venue, &[]).await;
        connect(&daemon, &path).await;
        daemon
    } else {
        fault
            .execute_batch("DROP TRIGGER p02_terminal_fault;")
            .unwrap();
        drop(fault);
        venue.hold_cancels(false);
        daemon
    };
    let terminal = until(
        "terminal state actually commits for the original parent",
        || async {
            let committed = committed_parent(&path, &parent.parent_id);
            (committed.0 == "canceled").then_some(committed)
        },
    )
    .await;
    let published = only_parent(&recovered).await;
    assert_eq!(published.parent_id, parent.parent_id);
    assert_eq!(
        (published.status, published.owner_epoch, published.run_epoch),
        terminal
    );
    assert_eq!(terminal.2, parent.run_epoch);
    if !restart {
        assert_eq!(terminal.1, parent.owner_epoch);
    }
    eprintln!(
        "terminal committed after {}; same parent {}, owner/run epochs={}/{}",
        if restart { "restart" } else { "in-place retry" },
        parent.parent_id,
        terminal.1,
        terminal.2
    );
    assert_sends(&venue, 1, 1);
    exchange(&recovered, "limit buy 0.01200 at 49000 for BTC").await;
    venue
        .wait_count("explicit opening after release is accepted", |counts| {
            counts.accepted_cloids == 2
        })
        .await;
    let too_much = recovered
        .command("limit buy 0.00100 at 49000 for BTC")
        .await;
    assert_eq!(
        too_much
            .expect_err("release must leave existing reservations intact")
            .code,
        "risk_market_limit"
    );
    assert_sends(&venue, 2, 2);
    recovered.crash();
    assert_eq!(
        listed.status, "canceling",
        "the first daemon must not publish a parent terminal state before its SQLite commit"
    );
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
    assert_eq!(denial.code, "reconciliation_required");
    assert!(denial.message.contains("reconcil"));
    assert_eq!(
        after.status().await.state,
        RecoveryState::WaitingForReconciliation
    );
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
    assert_positions(&after, &venue, "0", "0.00200").await;
    let trace_start = venue.trace().len();
    venue.block_position_details(true);
    let refused = after.command("query positions for BTC").await;
    venue.block_position_details(false);
    let error = refused.expect_err("live position query must propagate a snapshot failure");
    assert_eq!(error.code, "venue_snapshot_invalid");
    assert!(error.message.contains(POSITION_SNAPSHOT_FAULT));
    assert!(
        venue.trace()[trace_start..]
            .iter()
            .any(|row| row["event"] == "position_snapshot_fault")
    );
    let error = after
        .command("limit buy 0.10000 at 49000 for BTC")
        .await
        .expect_err("probe must exceed the exposure limit even with no open position");
    assert_cache_exposure(&error, "0.002", quantity("49000"), Decimal::ZERO);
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
    assert!(
        resumed
            .failure_reasons
            .iter()
            .any(|reason| reason.contains("unconfirmed OutcomeUnknown native order")),
        "unexpected manual-review reasons: {:?}",
        resumed.failure_reasons
    );
    assert!(
        pending_orders(&after)
            .await
            .orders
            .iter()
            .any(|row| row.cloid.is_none() && row.intent.starts_with("twap "))
    );
    let denied = after
        .command(BUY)
        .await
        .expect_err("latched nuke prohibits opening");
    assert_eq!(denied.code, "risk_paused");
    assert!(denied.message.contains("Opening orders are paused"));
    eprintln!(
        "nuke halt for unconfirmed native TWAP, opening denied={}",
        denied.code
    );
    assert_eq!(venue.counts().twap_attempts, 1);
    assert_eq!(venue.counts().twap_cancels, 0);
    assert_eq!(after.status().await.native_unconfirmed_count, 1);
    after.crash();
    assert_sends(&venue, 1, 1);
}

async fn pending_orders(daemon: &Daemon) -> PendingOrders {
    let ExchangeResult::PendingOrders(pending) = exchange(daemon, "query pending").await else {
        panic!("pending orders reply")
    };
    pending
}

async fn venue_order(daemon: &Daemon, id: &str) -> Option<OrderStatusReport> {
    let ExchangeResult::OrderStatus(report) =
        exchange(daemon, &format!("query order {id} for BTC")).await
    else {
        panic!("venue order lookup reply")
    };
    report
}

async fn cached_order(daemon: &Daemon, id: &str) -> Option<OrderStatusReport> {
    let ExchangeResult::OrderStatus(report) =
        exchange(daemon, &format!("query ledger order {id} for BTC")).await
    else {
        panic!("order lookup reply")
    };
    report
}

fn ioc_intent(path: &Path, cloid: &str) -> Option<(String, String)> {
    read_db(path).query_row(
        "SELECT client_order_id, order_json FROM order_intents WHERE account_id = 'HYPERLIQUID-001' AND cloid = ?1 COLLATE NOCASE",
        [cloid],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional().expect("read same-account IOC from WAL")
}

type IocPending = (u32, bool, bool);

const IOC_CLEARED: IocPending = (0, false, false);

async fn ioc_pending(daemon: &Daemon, path: &Path, cloid: &str, global: u32) -> IocPending {
    let wal_has_order = ioc_intent(path, cloid).is_some();
    let ipc_has_order = pending_orders(daemon)
        .await
        .orders
        .iter()
        .any(|row| row.cloid.as_deref() == Some(cloid));
    (global, ipc_has_order, wal_has_order)
}

async fn observe_ioc_cleanup(daemon: &Daemon, path: &Path, cloid: &str, stage: &str) -> IocPending {
    let mut latest = None;
    let committed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let global = daemon.status().await.pending_count;
            let result = ioc_pending(daemon, path, cloid, global).await;
            latest = Some(result);
            if result == IOC_CLEARED {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .is_ok();
    let (global, ipc_has_order, wal_has_order) =
        latest.expect("obtained both IPC and WAL measurements within 3s");
    eprintln!(
        "IOC {stage} cleanup: committed absence={committed}, pending_count={global}, same cloid in query pending={ipc_has_order}, same cloid in WAL={wal_has_order}"
    );
    (global, ipc_has_order, wal_has_order)
}

async fn check_close_exposure(daemon: &Daemon, expected: Decimal) {
    let refused = daemon
        .command("limit buy 0.200 at 49000 for BTC")
        .await
        .expect_err("probe exceeds the market limit even with no position");
    assert_gross_exposure(
        &refused,
        &expected.to_string(),
        quantity("50000"),
        Decimal::ZERO,
        true,
    );
}

async fn delayed_close_case(expression: &str, size: &str, local: &str, clipped: bool) {
    use velo_command::protocol::{CloseBatchOutcome, is_incomplete_close_order};
    const LIMIT: &[&str] = &["--max-market-exposure", "4000"];
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let part = quantity(size);
    let requested = quantity("0.01000");
    let local = quantity(local);
    venue.seed_position(local);
    let mut daemon = case.spawn(&venue, LIMIT).await;
    connect(&daemon, &path).await;
    // Freeze publication of the next full account snapshot, not the price
    // feed or orderStatus. This makes the two positions distinguishable:
    // the local fill book starts at 0.03 and the other client reduced the
    // actual clearinghouse to 0.01 before this close was submitted.
    let snapshots = venue.counts().recovery_position_holds;
    if local != requested {
        venue.hold_position_snapshot(true);
    }
    venue.seed_position(requested);
    check_close_exposure(&daemon, local).await;
    venue.partial_next_ioc(part);
    if clipped {
        venue.set_fill_fee("0.00012345");
        venue.lose_next_order_reply();
        venue.hold_ioc_snapshots(true);
    } else {
        venue.hold_ioc_ack(true);
    }
    let submitting = daemon.begin(expression).await;
    venue
        .wait_count("one IOC submission", |c| c.order_attempts == 1)
        .await;
    let order = venue.orders().remove(0);
    assert_eq!(order.quantity, requested);
    assert!(order.reduce_only && order.tif == "Ioc" && order.side == "A");
    let (cid, _) = ioc_intent(&path, &order.cloid).unwrap();
    let cid = ClientOrderId::from(cid);
    assert_eq!(deterministic_cloid_hex(cid), order.cloid);
    if clipped {
        assert_eq!(order.remaining, requested - part);
        venue.override_order_status(order.clipped_ioc());
        venue.hold_ioc_snapshots(false);
    } else {
        venue.hold_ioc_ack(false);
    }
    let receipt = Daemon::finish(expression, submitting)
        .await
        .unwrap()
        .unwrap();
    let report = match receipt {
        ExchangeResult::Order(report) if expression == "close" => report,
        ExchangeResult::CloseBatch(mut batch) if expression == "close all" => {
            assert_eq!(batch.items.len(), 1);
            let CloseBatchOutcome::Submitted(report) = batch.items.remove(0).outcome else {
                panic!("missing submitted close")
            };
            report
        }
        other => panic!("unexpected close receipt {other:?}"),
    };
    assert!(is_incomplete_close_order(&report));
    assert_eq!(report.client_order_id, Some(cid));
    assert_eq!(report.venue_order_id.as_str(), order.oid.to_string());
    assert_eq!(report.order_status, OrderStatus::Canceled);
    assert_eq!(report.filled_qty.as_decimal(), part);
    assert!(
        venue
            .trace()
            .iter()
            .any(|row| row["event"] == "ioc_snapshot" && row["feed"] == "orderStatus")
    );
    let tid = order.oid + 100_000;
    if clipped {
        let trace = venue.trace();
        assert!(trace.iter().any(|row| {
            let status = &row["orders"][0];
            row["event"] == "ioc_snapshot"
                && row["feed"] == "orderStatus"
                && status["oid"] == order.oid
                && status["status"] == "filled"
                && status["origSz"] == size
                && status["remaining"] == "0"
        }));
        assert!(trace.iter().any(|row| row["event"] == "fill_snapshot"
            && row["feed"] == "userFills"
            && row["fill_ids"] == json!([tid])));
        assert_eq!(report.quantity.as_decimal(), requested);
        let cached = cached_order(&daemon, cid.as_str()).await.unwrap();
        assert_eq!(cached.venue_order_id, report.venue_order_id);
        assert_eq!(cached.order_status, OrderStatus::Canceled);
        assert_eq!(cached.filled_qty.as_decimal(), part);
        assert_eq!(
            observe_ioc_cleanup(&daemon, &path, &order.cloid, "clipped receipt").await,
            IOC_CLEARED
        );
    }
    let real = venue.book_fill(order.oid, tid, part);
    if clipped {
        assert_eq!(real["fee"], "0.00012345");
    }
    let mut identity = None;
    for restart in 0..=2 {
        let position = if restart == 0 { local } else { requested } - part;
        for replay in 0..=2 {
            if replay > 0 {
                venue.fills(vec![real.clone()]);
                if !clipped {
                    venue.order_update(order.oid);
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            let cached = cached_order(&daemon, report.venue_order_id.as_str())
                .await
                .unwrap();
            assert_eq!(cached.order_status, OrderStatus::Canceled);
            assert_eq!(cached.quantity.as_decimal(), requested);
            assert_eq!(cached.filled_qty.as_decimal(), part);
            if restart == 0 {
                assert_eq!(cached.client_order_id, Some(cid));
            }
            let ids = assert_fills(&daemon, &venue, &[tid], size).await;
            assert_eq!(identity.get_or_insert_with(|| ids.clone()), &ids);
            let fill = cached_fills(&daemon)
                .await
                .into_iter()
                .find(|fill| fill.venue_order_id == report.venue_order_id)
                .unwrap();
            assert_eq!(fill.client_order_id, cached.client_order_id);
            assert_eq!(fill.order_side, OrderSide::Sell);
            assert_eq!(fill.last_px.as_decimal(), order.price);
            assert_eq!(
                fill.commission.as_decimal(),
                quantity(real["fee"].as_str().unwrap())
            );
            assert_eq!(fill.commission.currency.to_string(), "USDC");
            eprintln!(
                "{}, seed={local}, restart={restart}, replay={replay}, CID={:?}, OID={}, {:?} {}, trade={} ts={} {:?} {} @ {} fee={}, local={position}",
                if clipped { "clipped close" } else { expression },
                cached.client_order_id,
                cached.venue_order_id,
                cached.order_status,
                cached.filled_qty,
                fill.trade_id,
                fill.ts_event,
                fill.order_side,
                fill.last_qty,
                fill.last_px,
                fill.commission,
            );
            check_close_exposure(&daemon, position).await;
            assert_sends(&venue, 1, 1);
        }
        if restart == 0 && local != requested {
            venue
                .wait_count("account refresh after execution", |c| {
                    c.recovery_position_holds > snapshots
                })
                .await;
            venue.hold_position_snapshot(false);
            until(
                "account exposure switches to the independent clearinghouse",
                || async {
                    let refused = daemon
                        .command("limit buy 0.200 at 49000 for BTC")
                        .await
                        .unwrap_err();
                    assert_eq!(refused.code, "risk_market_limit");
                    let (gross, reserved) = exposure_components(&refused);
                    if gross + reserved == (requested - part) * quantity("50000") {
                        return Some(());
                    }
                    assert_eq!(gross + reserved, (local - part) * quantity("50000"));
                    None
                },
            )
            .await;
            check_close_exposure(&daemon, requested - part).await;
            assert_fills(&daemon, &venue, &[tid], size).await;
            assert_sends(&venue, 1, 1);
        }
        assert_positions(&daemon, &venue, "0.01000", &(requested - part).to_string()).await;
        assert_eq!(
            observe_ioc_cleanup(&daemon, &path, &order.cloid, "after replay").await,
            IOC_CLEARED
        );
        daemon.crash();
        if restart == 2 {
            break;
        }
        daemon = case.spawn(&venue, LIMIT).await;
        connect(&daemon, &path).await;
    }
}

#[tokio::test]
async fn late_ioc_fill_is_booked_once_before_and_after_restarts() {
    for expression in ["close", "close all"] {
        for local in ["0.01000", "0.03000"] {
            for size in ["0.00300", "0.00500", "0.00743"] {
                delayed_close_case(expression, size, local, false).await;
            }
        }
    }
}

#[tokio::test]
async fn close_ioc_query_does_not_skip_an_older_fill_on_reconnect() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    venue.seed_position(quantity("0.01000"));
    let daemon = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
    connect(&daemon, &case.db_path()).await;

    let buy = "limit buy 0.004 at 49000 for BTC";
    let submitting = daemon.begin(buy).await;
    venue
        .wait_count("ordinary buy", |c| c.order_attempts == 1)
        .await;
    let old = venue.orders().remove(0);
    venue.order_update(old.oid);
    Daemon::finish(buy, submitting).await.unwrap();
    let missed = venue.book_fill(old.oid, 180_000, quantity("0.00200"));
    // Seeding a position can generate a synthetic reconciliation trade.
    // Neither that trade nor the HTTP query may book this venue execution.
    assert_fills(&daemon, &venue, &[], "0").await;
    let direct = venue_fills(&daemon).await;
    assert_eq!(direct.len(), 1);
    assert_eq!(direct[0].last_qty.as_decimal(), quantity("0.00200"));
    assert_eq!(direct[0].venue_order_id.as_str(), old.oid.to_string());
    assert_fills(&daemon, &venue, &[], "0").await;
    assert!(
        cached_order(&daemon, &old.oid.to_string())
            .await
            .unwrap()
            .filled_qty
            .is_zero()
    );

    // Only account history knows about this trade. Make it older than the
    // reconnect overlap before querying a different order, without a POST
    // reply, so the HTTP cancellation itself is parked and later released.
    tokio::time::sleep(Duration::from_secs(32)).await;
    // Refresh only the market-data cache after the gap. A live close checks
    // the cached quote's age, independently of the private execution stream.
    let refresh = now_ms();
    daemon.command("query quote").await.unwrap();
    let quote = venue
        .trace()
        .into_iter()
        .rev()
        .find(|row| row["event"] == "btc_quote")
        .unwrap();
    let quoted_at = quote["time"].as_u64().unwrap();
    assert!(quoted_at >= refresh);
    assert_eq!(quote["bid"], "49999.0");
    assert_eq!(quote["ask"], "50001.0");
    assert_fills(&daemon, &venue, &[], "0").await;
    venue.lose_next_order_reply();
    venue.partial_next_ioc(quantity("0.00500"));
    let ExchangeResult::Order(closed) = exchange(&daemon, "close").await else {
        panic!("missing IOC receipt")
    };
    assert_eq!(closed.order_status, OrderStatus::Canceled);
    assert_eq!(closed.filled_qty.as_decimal(), quantity("0.00500"));
    let ioc = venue.orders().pop().unwrap();
    let tid = ioc.oid + 100_000;
    assert_eq!(closed.venue_order_id.as_str(), ioc.oid.to_string());
    let missed_at = venue.fill_key(180_000).2;
    let closed_at = venue.fill_key(tid).2;
    assert!(closed_at > missed_at + 30_000);
    eprintln!("missed={missed_at} refreshed quote={quoted_at} close={closed_at}");
    let initial = assert_fills(&daemon, &venue, &[tid], "0.00500").await;

    let reads = || {
        venue
            .trace()
            .iter()
            .filter(|row| {
                row["event"] == "fill_snapshot"
                    && row["feed"] == "userFills"
                    && row["fill_ids"] == json!([tid, 180_000])
            })
            .count()
    };
    let before = reads();
    assert!(before > 0);
    let subscriptions = venue.counts().fill_subscriptions;
    venue.disconnect_execution();
    venue
        .wait_count("execution resubscribed", |c| {
            c.fill_subscriptions > subscriptions
        })
        .await;
    until("initial and follow-up account reads", || async {
        (reads() >= before + 2).then_some(())
    })
    .await;
    let both = assert_fills(&daemon, &venue, &[180_000, tid], "0.00700").await;
    assert!(initial.is_subset(&both));
    eprintln!(
        "IOC {} 0.00500 ids={initial:?}, after reconnect with {} 0.00200 ids={both:?}",
        ioc.oid, old.oid
    );
    let duplicate = venue.book_fill(ioc.oid, tid, quantity("0.00500"));
    let sentinel = venue.book_fill(old.oid, 180_001, quantity("0.00100"));
    venue.fills(vec![duplicate, missed, sentinel]);
    let replayed = assert_fills(&daemon, &venue, &[180_000, tid, 180_001], "0.00800").await;
    assert!(both.is_subset(&replayed));
    assert_sends(&venue, 2, 2);
}

#[tokio::test]
async fn close_ioc_ws_fill_during_order_query_releases_the_http_cancel_once() {
    ws_before_http(false).await;
}

#[tokio::test]
async fn ioc_ws_alias_before_http_query_uses_one_trade_and_fee() {
    ws_before_http(true).await;
}

fn equivalent_fill(mut row: serde_json::Value) -> serde_json::Value {
    for field in ["px", "sz", "startPosition"] {
        let value = row[field].as_str().unwrap();
        let suffix = if value.contains('.') { "0" } else { ".0" };
        let alias = format!("{value}{suffix}");
        assert_eq!(quantity(value), quantity(&alias));
        row[field] = json!(alias);
    }
    row
}

async fn ws_before_http(alias: bool) {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    venue.seed_position(quantity("0.01000"));
    let daemon = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
    connect(&daemon, &path).await;

    // No POST or order update can close the order. Hold the inflight query
    // until WS has delivered the execution, then let HTTP confirm the remainder.
    venue.set_fill_fee("0.00123");
    venue.lose_next_order_reply();
    venue.partial_next_ioc(quantity("0.00500"));
    venue.hold_ioc_snapshots(true);
    let submitting = daemon.begin("close").await;
    venue
        .wait_count("inflight IOC query", |c| c.ioc_snapshot_holds > 0)
        .await;
    let order = venue.orders().remove(0);
    let tid = order.oid + 100_000;
    let fill = venue.book_fill(order.oid, tid, quantity("0.00500"));
    if alias {
        venue.fills(vec![equivalent_fill(fill.clone()), fill.clone()]);
    } else {
        venue.fills(vec![fill.clone(), fill.clone()]);
    }
    let first = assert_fills(&daemon, &venue, &[tid], "0.00500").await;
    venue.hold_ioc_snapshots(false);
    Daemon::finish("close", submitting).await.unwrap();
    let terminal = until("HTTP cancellation", || async {
        cached_order(&daemon, &order.oid.to_string())
            .await
            .filter(|report| report.order_status == OrderStatus::Canceled)
    })
    .await;
    assert_eq!(terminal.filled_qty.as_decimal(), quantity("0.00500"));
    until("HTTP trade replay", || async {
        venue
            .trace()
            .iter()
            .any(|row| {
                row["event"] == "fill_snapshot"
                    && row["feed"] == "userFills"
                    && row["fill_ids"] == json!([tid])
            })
            .then_some(())
    })
    .await;
    assert_eq!(
        assert_fills(&daemon, &venue, &[tid], "0.00500").await,
        first
    );
    venue.fills(vec![equivalent_fill(fill.clone()), fill]);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        assert_fills(&daemon, &venue, &[tid], "0.00500").await,
        first
    );
    let fees: Vec<_> = cached_fills(&daemon)
        .await
        .into_iter()
        .filter(|f| f.venue_order_id == terminal.venue_order_id)
        .map(|f| f.commission.as_decimal())
        .collect();
    assert_eq!(fees, [quantity("0.00123")]);
    check_close_exposure(&daemon, quantity("0.00500")).await;
    assert_sends(&venue, 1, 1);
}

#[tokio::test]
async fn ioc_query_duplicate_scale_stays_pending_until_the_real_split_arrives() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    venue.seed_position(quantity("0.01000"));
    let daemon = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
    connect(&daemon, &path).await;
    venue.partial_next_ioc(quantity("0.00500"));
    venue.split_ioc_without_fill_history();
    venue.lose_next_order_reply();
    venue.hold_ioc_snapshots(true);
    let submitting = daemon.begin("close").await;
    venue
        .wait_count("held query", |c| c.ioc_snapshot_holds > 0)
        .await;
    let order = venue.orders().remove(0);
    let row = ioc_intent(&path, &order.cloid).unwrap();
    let tid = order.oid + 100_000;
    let first = venue.book_fill(order.oid, tid, quantity("0.00250"));
    let alias = equivalent_fill(first.clone());
    let second = venue.replace_fill_row(tid + 1, alias.clone());
    venue.restore_fill_history();
    venue.hold_ioc_snapshots(false);
    assert_eq!(
        Daemon::finish("close", submitting).await.unwrap_err().code,
        "order_outcome_unknown"
    );
    assert!(venue.trace().iter().any(|r| r["event"] == "fill_snapshot"
        && r["feed"] == "userFills"
        && r["fill_ids"] == json!([tid, tid + 1])));
    assert_fills(&daemon, &venue, &[], "0").await;
    assert_eq!(
        ioc_pending(
            &daemon,
            &path,
            &order.cloid,
            daemon.status().await.pending_count
        )
        .await,
        (1, true, true)
    );
    assert_eq!(ioc_intent(&path, &order.cloid), Some(row));
    check_close_exposure(&daemon, quantity("0.01000")).await;
    venue.fills(vec![alias.clone(), first.clone()]);
    let one = assert_fills(&daemon, &venue, &[tid], "0.00250").await;
    assert!(ioc_intent(&path, &order.cloid).is_some());
    check_close_exposure(&daemon, quantity("0.00750")).await;
    venue.replace_fill_row(tid + 1, second.clone());
    venue.fills(vec![second.clone(), first, alias, equivalent_fill(second)]);
    assert_eq!(
        observe_ioc_cleanup(&daemon, &path, &order.cloid, "complete").await,
        IOC_CLEARED
    );
    assert!(one.is_subset(&assert_fills(&daemon, &venue, &[tid, tid + 1], "0.00500").await));
    let terminal = cached_order(&daemon, &order.oid.to_string()).await.unwrap();
    assert_eq!(terminal.order_status, OrderStatus::Canceled);
    assert_eq!(terminal.filled_qty.as_decimal(), quantity("0.00500"));
    for f in cached_fills(&daemon)
        .await
        .into_iter()
        .filter(|f| f.venue_order_id == terminal.venue_order_id)
    {
        assert_eq!(f.commission.as_decimal(), quantity("0.00123"));
    }
    check_close_exposure(&daemon, quantity("0.00500")).await;
    assert_sends(&venue, 1, 1);
}

#[tokio::test]
async fn close_ioc_requires_complete_history_only_for_its_own_oid() {
    for unlisted_oid in [91_234, 10_000] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let path = case.db_path();
        venue.seed_position(quantity("0.01000"));
        let daemon = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
        connect(&daemon, &path).await;
        venue.add_unlisted_fill(unlisted_oid);
        venue.partial_next_ioc(quantity("0.00500"));
        let receipt = daemon.command("close").await;
        let order = venue.orders().remove(0);
        let tid = order.oid + 100_000;
        assert_eq!(order.oid, 10_000);
        assert!(venue.trace().iter().any(|row| {
            row["event"] == "fill_snapshot"
                && row["feed"] == "userFills"
                && row["fill_ids"] == json!([tid, unlisted_oid + 200_000])
        }));
        let invalid = daemon.command("query fills for BTC").await.unwrap_err();
        assert_eq!(invalid.code, "venue_transport_error");
        if unlisted_oid == order.oid {
            assert_eq!(receipt.unwrap_err().code, "order_outcome_unknown");
            assert!(ioc_intent(&path, &order.cloid).is_some());
            assert_fills(&daemon, &venue, &[], "0").await;
            check_close_exposure(&daemon, quantity("0.01000")).await;
            let actual = venue.book_fill(order.oid, tid, quantity("0.00500"));
            venue.fills(vec![actual.clone(), actual]);
        } else {
            let Some(ExchangeResult::Order(report)) = receipt.unwrap() else {
                panic!("unrelated history blocked the close")
            };
            assert_eq!(report.order_status, OrderStatus::Canceled);
            assert_eq!(report.filled_qty.as_decimal(), quantity("0.00500"));
        }
        assert_eq!(
            observe_ioc_cleanup(&daemon, &path, &order.cloid, "complete").await,
            IOC_CLEARED
        );
        assert_fills(&daemon, &venue, &[tid], "0.00500").await;
        let terminal = cached_order(&daemon, &order.oid.to_string()).await.unwrap();
        assert_eq!(terminal.order_status, OrderStatus::Canceled);
        assert_eq!(terminal.filled_qty.as_decimal(), quantity("0.00500"));
        check_close_exposure(&daemon, quantity("0.00500")).await;
        assert_sends(&venue, 1, 1);
    }
}

#[tokio::test]
async fn close_ioc_clipped_filled_snapshot_cancels_the_remainder_without_post_or_ws_status() {
    delayed_close_case("close", "0.00500", "0.01000", true).await;
}

#[tokio::test]
async fn clipped_ioc_history_at_first_ready_with_original_intent() {
    clipped_history_case(true, "0.00321").await;
}

#[tokio::test]
async fn clipped_ioc_history_at_first_ready_without_original_intent() {
    clipped_history_case(false, "0.00500").await;
}

#[tokio::test]
async fn clipped_ioc_history_at_first_ready_keeps_proven_full_fill() {
    clipped_history_case(true, "0.01000").await;
}

async fn clipped_history_case(held: bool, amount: &str) {
    for rows in [1, 1_999, 2_000] {
        clipped_history_at_depth(held, amount, rows).await;
    }
}

async fn clipped_history_at_depth(held: bool, amount: &str, rows: usize) {
    const LIMIT: &[&str] = &["--max-market-exposure", "4000"];
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let original = quantity("0.01000");
    let actual = quantity(amount);
    venue.seed_position(original);
    let daemon = case.spawn(&venue, LIMIT).await;
    connect(&daemon, &path).await;
    venue.partial_next_ioc(actual);
    venue.set_fill_fee("0.00012345");
    venue.lose_next_order_reply();
    venue.hold_ioc_snapshots(true);
    let task = daemon.begin("close").await;
    venue.wait_count("sent", |c| c.order_attempts == 1).await;
    let order = venue.orders().remove(0);
    let (cid, _) = ioc_intent(&path, &order.cloid).unwrap();
    let tid = order.oid + 100_000;
    let wire = venue.book_fill(order.oid, tid, actual);
    if !held {
        venue.override_order_status(order.clipped_ioc());
        venue.hold_ioc_snapshots(false);
        Daemon::finish("close", task).await.unwrap();
        assert_eq!(
            observe_ioc_cleanup(&daemon, &path, &order.cloid, "receipt").await,
            IOC_CLEARED
        );
    }
    daemon.crash();
    venue.hold_ioc_snapshots(false);
    venue.clip_ioc_history(order.oid, rows, false);
    let mut trade = None;
    for restart in 1..=2 {
        let known = held && restart == 1;
        assert_eq!(ioc_intent(&path, &order.cloid).is_some(), known);
        let daemon = case.spawn(&venue, LIMIT).await;
        let first = connect(&daemon, &path).await;
        assert_eq!(first.pending_count, 0);
        assert_eq!(
            ioc_pending(&daemon, &path, &order.cloid, first.pending_count).await,
            IOC_CLEARED
        );
        for replay in [false, true] {
            if replay {
                venue.fills(vec![wire.clone()]);
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            let report = cached_order(&daemon, &order.oid.to_string())
                .await
                .expect("visible immediately");
            let direct = venue_order(&daemon, &order.oid.to_string()).await.unwrap();
            assert_eq!(direct.client_order_id, report.client_order_id);
            assert_eq!(direct.order_status, report.order_status);
            assert_eq!(direct.quantity, report.quantity);
            assert_eq!(direct.filled_qty, report.filled_qty);
            assert_eq!(direct.cancel_reason, report.cancel_reason);
            assert_eq!(report.venue_order_id.as_str(), order.oid.to_string());
            assert_eq!(report.account_id.as_str(), ACCOUNT_ID);
            assert_eq!(report.instrument_id.to_string(), BTC);
            assert_eq!(report.order_side, Some(OrderSide::Sell));
            assert_eq!(report.filled_qty.as_decimal(), actual);
            assert_eq!(
                report.client_order_id.unwrap().as_str(),
                if known { &cid } else { &order.cloid }
            );
            if known {
                assert_eq!(report.quantity.as_decimal(), original);
                assert_eq!(
                    report.order_status,
                    if original == actual {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::Canceled
                    }
                );
            } else {
                assert_ne!(report.order_status, OrderStatus::Filled);
                assert_eq!(report.order_status, OrderStatus::Canceled);
                assert_eq!(report.quantity.as_decimal(), actual);
                assert_eq!(
                    report.cancel_reason.as_deref(),
                    Some("original_quantity_unknown")
                );
                assert_eq!(report.price.unwrap().as_decimal(), order.price);
            }
            let ExchangeResult::OrderHistory(history) =
                exchange(&daemon, "query history for BTC").await
            else {
                panic!("order history reply")
            };
            let mut matches = history
                .iter()
                .filter(|o| o.venue_order_id == report.venue_order_id);
            let entry = matches.next().expect("same order in history");
            assert!(matches.next().is_none());
            assert_eq!(entry.client_order_id, report.client_order_id);
            assert_eq!(entry.order_status, report.order_status);
            assert_eq!(entry.cancel_reason, report.cancel_reason);
            assert_eq!(entry.quantity, report.quantity);
            assert_eq!(entry.filled_qty, report.filled_qty);
            let fills = cached_fills(&daemon).await;
            let sells: Vec<_> = fills
                .iter()
                .filter(|f| f.order_side == OrderSide::Sell)
                .collect();
            assert_eq!(sells.len(), 1, "no additional position adjustment");
            let f = sells[0];
            let direct_fills = venue_fills(&daemon).await;
            let direct_fill = direct_fills
                .iter()
                .find(|trade| trade.trade_id == f.trade_id)
                .unwrap();
            assert_eq!(direct_fill.client_order_id, report.client_order_id);
            assert_eq!(direct_fill.last_qty, f.last_qty);
            assert_eq!(f.venue_order_id, report.venue_order_id);
            assert_eq!(f.client_order_id, report.client_order_id);
            assert_eq!(f.account_id, report.account_id);
            assert_eq!(f.instrument_id, report.instrument_id);
            assert_eq!(trade.get_or_insert(f.trade_id), &f.trade_id);
            assert_eq!(f.ts_event.as_millis(), wire["time"].as_u64().unwrap());
            assert_eq!(f.last_qty.as_decimal(), actual);
            assert_eq!(f.last_px.as_decimal(), order.price);
            assert_eq!(f.commission.as_decimal(), quantity("0.00012345"));
            assert_eq!(f.commission.currency.to_string(), wire["feeToken"]);
            eprintln!(
                "clipped rows={rows} held={held} restart={restart} replay={replay} status={:?} reason={:?} qty={} cumulative={} cid={:?} trade={} wire={wire}",
                report.order_status,
                report.cancel_reason,
                report.quantity,
                report.filled_qty,
                report.client_order_id,
                f.trade_id
            );
            assert_eq!(
                ioc_pending(
                    &daemon,
                    &path,
                    &order.cloid,
                    daemon.status().await.pending_count
                )
                .await,
                IOC_CLEARED
            );
            check_close_exposure(&daemon, original - actual).await;
            assert_sends(&venue, 1, 1);
        }
        daemon.crash();
    }
}

#[tokio::test]
async fn fill_identity_survives_rejected_traffic_after_ioc_cleanup_and_during_buy() {
    const LIMIT: &[&str] = &["--max-market-exposure", "4000"];
    let case = Case::new();
    let path = case.db_path();
    let venue = Venue::new(case.root()).await;
    venue.seed_position(quantity("0.01000"));
    let d = case.spawn(&venue, LIMIT).await;
    connect(&d, &path).await;
    venue.partial_next_ioc(quantity("0.00500"));
    venue.set_fill_fee("0.00012345");
    venue.lose_next_order_reply();
    venue.hold_ioc_snapshots(true);
    let _waiting = d.begin("close").await;
    venue.wait_count("sent", |c| c.order_attempts == 1).await;
    let close = venue.orders().remove(0);
    let tid = close.oid + 100_000;
    let sell = venue.book_fill(close.oid, tid, quantity("0.00500"));
    assert!(ioc_intent(&path, &close.cloid).is_some());
    d.crash();
    venue.hold_ioc_snapshots(false);
    venue.clip_ioc_history(close.oid, 1, false);
    let noise = venue.rejected_stream(close.clone(), sell.clone());

    let d = case.spawn(&venue, LIMIT).await;
    let ready = connect(&d, &path).await;
    assert_eq!(
        ioc_pending(&d, &path, &close.cloid, ready.pending_count).await,
        IOC_CLEARED
    );
    let invalid = d.command("query fills for BTC").await.unwrap_err();
    assert_eq!(invalid.code, "venue_transport_error");
    let mut ids = assert_fills(&d, &venue, &[tid], "0.005").await;
    check_close_exposure(&d, quantity("0.005")).await;
    exchange(&d, "limit buy 0.01000 at 50000 for BTC").await;
    let buy = venue.orders().into_iter().find(|o| o.side == "B").unwrap();
    let intent = ioc_intent(&path, &buy.cloid).unwrap();
    let first = venue.book_fill(buy.oid, 211, quantity("0.00500"));
    venue.fills(vec![first.clone()]);
    let mut keys = vec![tid, 211];
    let mut sent = 0;
    eprintln!("pressure originals sell={sell} buy={first}");
    // The first buy is itself a new key for the IOC. Each real marker
    // fences the preceding WS frames and advances both FIFO counts.
    for (i, limit) in [0, 9998, 9998, 9998, 10100].into_iter().enumerate() {
        while sent < limit {
            let end = limit.min(sent + 500);
            venue.fills(
                (sent..end)
                    .map(|n| {
                        let mut row = noise.clone();
                        row["tid"] = json!(9_000_001 + n);
                        row["hash"] = json!(format!("0x{:064x}", 9_000_001 + n));
                        row
                    })
                    .collect(),
            );
            sent = end;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        if i > 0 {
            for row in [&sell, &first] {
                let mut alias = row.clone();
                alias["sz"] = json!("0.005000");
                venue.fills(vec![alias, row.clone()]);
            }
            keys.push(211 + i as u64);
            venue.fills(vec![venue.book_fill(
                buy.oid,
                *keys.last().unwrap(),
                quantity("0.00050"),
            )]);
        }
        let bought = quantity("0.00500") + Decimal::new(i as i64 * 50, 5);
        let net = bought + quantity("0.00500");
        let current = assert_fills(&d, &venue, &keys, &net.to_string()).await;
        assert!(ids.is_subset(&current));
        ids = current;
        let global = d.status().await.pending_count;
        for (order, status, qty, pending) in [
            (&close, OrderStatus::Canceled, quantity("0.00500"), false),
            (&buy, OrderStatus::PartiallyFilled, bought, true),
        ] {
            let report = cached_order(&d, &order.oid.to_string()).await.unwrap();
            assert_eq!(report.order_status, status);
            assert_eq!(report.quantity.as_decimal(), order.quantity);
            assert_eq!(report.filled_qty.as_decimal(), qty);
            assert_eq!(
                ioc_pending(&d, &path, &order.cloid, global).await,
                (1, pending, pending)
            );
            assert_eq!(
                ioc_intent(&path, &order.cloid).as_ref(),
                pending.then_some(&intent)
            );
            let trades: Vec<_> = cached_fills(&d)
                .await
                .into_iter()
                .filter(|f| f.venue_order_id == report.venue_order_id)
                .collect();
            for f in &trades {
                assert_eq!(f.last_px.as_decimal(), order.price);
                assert_eq!(f.commission.as_decimal(), quantity("0.00012345"));
                assert_eq!(f.commission.currency.to_string(), "USDC");
                assert_eq!(
                    f.order_side,
                    if pending {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    }
                );
            }
            eprintln!(
                "pressure stage={i} rejected={sent} global={global} pending={pending} report={report:?} trades={trades:?}"
            );
        }
        assert_positions(&d, &venue, "0.01000", &net.to_string()).await;
        let risk = d
            .command("limit buy 0.200 at 49000 for BTC")
            .await
            .unwrap_err();
        assert_cache_exposure(
            &risk,
            &net.to_string(),
            buy.price,
            (buy.quantity - bought) * buy.price,
        );
        assert_sends(&venue, 2, 2);
    }
}

#[tokio::test]
async fn ioc_evidence_duplicate_scale_cannot_replace_missing_execution() {
    for rows in [1_999, 2_000] {
        ioc_evidence_case(rows, None, false).await;
    }
}

#[tokio::test]
async fn ioc_evidence_local_attributes_must_match_before_cleanup() {
    for attrs in [(false, "Ioc"), (true, "Gtc")] {
        ioc_evidence_case(2_000, Some(attrs), false).await;
    }
}

#[tokio::test]
async fn conflicting_ioc_without_its_trade_stays_blocked_until_verified() {
    for attrs in [(false, "Ioc"), (true, "Gtc")] {
        for rows in [1, 2_000] {
            ioc_evidence_case(rows, Some(attrs), true).await;
        }
    }
}

async fn ioc_evidence_case(rows: usize, conflict: Option<(bool, &str)>, hide: bool) {
    const LIMIT: &[&str] = &["--max-market-exposure", "4000"];
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    let original = quantity("0.01000");
    let split = conflict.is_none();
    let actual = if split { quantity("0.00500") } else { original };
    let other = (hide && rows > 1).then(|| venue.seed_opening_fill(EXTERNAL_CLOID, 901));
    if other.is_none() {
        venue.seed_position(original);
    }
    let daemon = case.spawn(&venue, LIMIT).await;
    connect(&daemon, &path).await;
    if split {
        venue.split_ioc_without_fill_history();
    }
    venue.partial_next_ioc(actual);
    venue.set_fill_fee("0.00012345");
    venue.lose_next_order_reply();
    venue.hold_ioc_snapshots(true);
    let _waiting = daemon.begin("close").await;
    venue
        .wait_count("one close", |c| c.order_attempts == 1)
        .await;
    let order = venue.orders().into_iter().find(|o| o.side == "A").unwrap();
    let intent = ioc_intent(&path, &order.cloid).unwrap();
    daemon.crash();
    venue.hold_ioc_snapshots(false);
    venue.restore_fill_history();
    venue.clip_ioc_history(order.oid, rows, false);
    let tid = order.oid + 100_000;
    let size = if split { actual / Decimal::TWO } else { actual };
    let mut trades = vec![venue.book_fill(order.oid, tid, size)];
    if let Some((reduce_only, tif)) = conflict {
        venue.set_ioc_attributes(order.oid, reduce_only, tif);
    } else {
        let missing = venue.replace_fill_row(tid + 1, trades[0].clone());
        assert_ne!(missing["tid"], trades[0]["tid"]);
        assert_ne!(missing["startPosition"], trades[0]["startPosition"]);
        trades.push(missing);
    }

    let mut ids = None;
    let mut other_id = None;
    // Two boots with bad evidence, then two after restoring the real row.
    for boot in 1..=4 {
        if boot == 2 && split {
            assert_eq!(
                venue.replace_fill_row(tid + 1, equivalent_fill(trades[0].clone())),
                trades[0]
            );
        }
        if boot == 3 {
            if split {
                venue.replace_fill_row(tid + 1, trades[1].clone());
            } else {
                venue.set_ioc_attributes(order.oid, true, "Ioc");
            }
        }
        let held = boot < 4;
        let invalid = boot <= 2;
        let expected = if invalid {
            (1, true, true)
        } else {
            IOC_CLEARED
        };
        assert_eq!(
            ioc_intent(&path, &order.cloid).as_ref(),
            held.then_some(&intent)
        );
        if hide && invalid {
            venue.toggle_fill(&trades[0], false);
            assert_eq!(venue.fill_ids().len(), usize::from(other.is_some()));
        }
        let daemon = case.spawn(&venue, LIMIT).await;
        let ready = connect(&daemon, &path).await;
        assert_eq!(ready.pending_count, expected.0);
        for stage in 0..=2 {
            if stage > 0 {
                if hide && invalid {
                    if stage == 1 {
                        venue.toggle_fill(&trades[0], true);
                    } else {
                        venue.order_update(order.oid);
                    }
                    if (boot, stage) == (2, 1) {
                        let subs = venue.counts().fill_subscriptions;
                        let reads = || {
                            venue
                                .trace()
                                .iter()
                                .filter(|r| r["event"] == "fill_snapshot")
                                .count()
                        };
                        let before = reads();
                        venue.disconnect_execution();
                        venue
                            .wait_count("execution reconnect", |c| c.fill_subscriptions > subs)
                            .await;
                        until("HTTP recovers fill", || async {
                            (reads() > before).then_some(())
                        })
                        .await;
                    }
                }
                let count = if invalid { 1 } else { trades.len() };
                venue.fills(
                    trades[..count]
                        .iter()
                        .cloned()
                        .map(equivalent_fill)
                        .collect(),
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            let report = cached_order(&daemon, &order.oid.to_string()).await;
            let fills = cached_fills(&daemon).await;
            if let Some(oid) = other {
                let buys: Vec<_> = fills
                    .iter()
                    .filter(|f| f.venue_order_id.as_str() == oid.to_string())
                    .collect();
                assert_eq!(buys.len(), 1);
                assert_eq!(buys[0].last_qty.as_decimal(), original);
                assert_eq!(buys[0].ts_event.as_millis(), venue.fill_key(901).2);
                assert_eq!(buys[0].order_side, OrderSide::Buy);
                assert_eq!(buys[0].last_px.as_decimal(), quantity("49000"));
                assert!(buys[0].commission.as_decimal().is_zero());
                assert_eq!(*other_id.get_or_insert(buys[0].trade_id), buys[0].trade_id);
                eprintln!("independent boot={boot} stage={stage} fill={:?}", buys[0]);
            }
            let sells: Vec<_> = fills
                .into_iter()
                .filter(|f| {
                    f.order_side == OrderSide::Sell
                        && (other.is_none() || f.venue_order_id.as_str().parse::<u64>().is_ok())
                })
                .collect();
            let pending = ioc_pending(
                &daemon,
                &path,
                &order.cloid,
                daemon.status().await.pending_count,
            )
            .await;
            let label = if hide { "missing" } else { "evidence" };
            eprintln!(
                "{label} rows={rows} conflict={conflict:?} boot={boot} stage={stage} pending={pending:?} report={report:?} sells={sells:?} wire={}",
                json!(trades)
            );
            assert_eq!(pending, expected);
            assert_eq!(
                ioc_intent(&path, &order.cloid).as_ref(),
                invalid.then_some(&intent)
            );
            let ExchangeResult::OrderHistory(history) =
                exchange(&daemon, "query history for BTC").await
            else {
                panic!("expected history");
            };
            let matches: Vec<_> = history
                .iter()
                .filter(|r| r.venue_order_id.as_str() == order.oid.to_string())
                .collect();
            assert_eq!(history.len(), rows);
            assert_eq!(matches.len(), 1, "the venue still reports the disputed row");
            let ExchangeResult::OrderHistory(ledger) =
                exchange(&daemon, "query ledger history for BTC").await
            else {
                panic!("ledger history")
            };
            assert_eq!(
                ledger
                    .iter()
                    .filter(|r| r.venue_order_id.as_str() == order.oid.to_string())
                    .count(),
                usize::from(report.is_some())
            );
            check_close_exposure(&daemon, original - actual).await;
            assert_sends(&venue, 1, 1);
            if invalid {
                assert_eq!(matches[0].order_status, OrderStatus::Submitted);
                assert!(matches[0].filled_qty.is_zero());
                assert_eq!(
                    matches[0].cancel_reason.as_deref(),
                    Some("execution_unverified")
                );
                assert!(report.is_none() && sells.is_empty());
                continue;
            }
            let report = report.unwrap();
            assert_eq!(matches[0].order_status, report.order_status);
            assert_eq!(matches[0].client_order_id, report.client_order_id);
            assert_eq!(matches[0].quantity, report.quantity);
            assert_eq!(matches[0].filled_qty, report.filled_qty);
            assert_eq!(matches[0].cancel_reason, report.cancel_reason);
            assert_eq!(report.filled_qty.as_decimal(), actual);
            assert_eq!(
                report.client_order_id.unwrap().as_str(),
                if held { &intent.0 } else { &order.cloid }
            );
            assert_eq!(
                report.quantity.as_decimal(),
                if held { original } else { actual }
            );
            assert_eq!(
                report.order_status,
                if held && !split {
                    OrderStatus::Filled
                } else {
                    OrderStatus::Canceled
                }
            );
            if !held {
                assert_eq!(
                    report.cancel_reason.as_deref(),
                    Some("original_quantity_unknown")
                );
            }
            assert_eq!(sells.len(), trades.len());
            let current: BTreeSet<_> = sells.iter().map(|f| f.trade_id).collect();
            assert_eq!(current.len(), trades.len());
            assert_eq!(ids.get_or_insert(current.clone()), &current);
            for wire in &trades {
                let f = sells
                    .iter()
                    .find(|f| f.ts_event.as_millis() == wire["time"].as_u64().unwrap())
                    .unwrap();
                assert_eq!(f.account_id.as_str(), ACCOUNT_ID);
                assert_eq!(f.instrument_id.to_string(), BTC);
                assert_eq!(f.venue_order_id, report.venue_order_id);
                assert_eq!(f.client_order_id, report.client_order_id);
                assert_eq!(f.last_qty.as_decimal(), size);
                assert_eq!(f.last_px.as_decimal(), order.price);
                assert_eq!(f.commission.as_decimal(), quantity("0.00012345"));
                assert_eq!(f.commission.currency.to_string(), wire["feeToken"]);
            }
        }
        daemon.crash();
    }
}

#[tokio::test]
async fn capped_ioc_history_retains_intent_without_terminal_or_complete_trades() {
    for (omit_order, omit_fills) in [(false, true), (true, true), (true, false)] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let path = case.db_path();
        venue.seed_position(quantity("0.01000"));
        let daemon = case.spawn(&venue, &[]).await;
        connect(&daemon, &path).await;
        venue.partial_next_ioc(quantity("0.00500"));
        if omit_fills {
            venue.split_ioc_without_fill_history();
        }
        venue.lose_next_order_reply();
        venue.hold_ioc_snapshots(true);
        let _task = daemon.begin("close").await;
        venue.wait_count("sent", |c| c.order_attempts == 1).await;
        let order = venue.orders().remove(0);
        let intent = ioc_intent(&path, &order.cloid).unwrap();
        let wire = (!omit_fills)
            .then(|| venue.book_fill(order.oid, order.oid + 100_000, quantity("0.00500")));
        daemon.crash();
        venue.hold_ioc_snapshots(false);
        venue.clip_ioc_history(order.oid, 2_000, omit_order);
        if !omit_order {
            venue.truncate_oldest_fill();
        }
        let mut trade = None;
        for restart in 1..=2 {
            let daemon = case.spawn(&venue, &[]).await;
            let first = connect(&daemon, &path).await;
            let pending = ioc_pending(&daemon, &path, &order.cloid, first.pending_count).await;
            let report = cached_order(&daemon, &order.oid.to_string()).await;
            let fills = cached_fills(&daemon).await;
            let sells: Vec<_> = fills
                .iter()
                .filter(|f| f.order_side == OrderSide::Sell)
                .collect();
            eprintln!(
                "incomplete history restart={restart} omit_order={omit_order} omit_fills={omit_fills} pending={pending:?} report={report:?} sells={sells:?}"
            );
            assert_eq!(pending, (1, true, true));
            assert_eq!(ioc_intent(&path, &order.cloid).as_ref(), Some(&intent));
            let direct = venue_order(&daemon, &order.oid.to_string()).await;
            assert!(direct.is_none_or(|r| r.order_status != OrderStatus::Filled));
            if let Some(wire) = &wire {
                // An actual trade may attach to the known local order. It
                // cannot prove a terminal outcome when the order is absent.
                let partial = report.expect("real trade on restored intent");
                assert_eq!(partial.client_order_id.unwrap().as_str(), intent.0);
                assert_eq!(partial.order_status, OrderStatus::PartiallyFilled);
                assert_eq!(partial.quantity.as_decimal(), quantity("0.01000"));
                assert_eq!(partial.filled_qty.as_decimal(), quantity("0.00500"));
                assert_eq!(sells.len(), 1);
                assert_eq!(sells[0].client_order_id, partial.client_order_id);
                assert_eq!(sells[0].venue_order_id, partial.venue_order_id);
                assert_eq!(sells[0].last_qty, partial.filled_qty);
                assert_eq!(sells[0].last_px.as_decimal(), order.price);
                assert_eq!(
                    sells[0].ts_event.as_millis(),
                    wire["time"].as_u64().unwrap()
                );
                assert_eq!(trade.get_or_insert(sells[0].trade_id), &sells[0].trade_id);
            } else {
                assert!(report.is_none());
                assert!(sells.is_empty());
            }
            assert_sends(&venue, 1, 1);
            daemon.crash();
        }
    }
}

#[tokio::test]
async fn close_ioc_query_requires_a_terminal_and_complete_trades_to_cancel() {
    use Snapshot::{ClippedWithoutTrades, Full, OpenPartial};
    enum Snapshot {
        ClippedWithoutTrades,
        OpenPartial,
        Full,
    }
    for snapshot in [ClippedWithoutTrades, OpenPartial, Full] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let path = case.db_path();
        venue.seed_position(quantity("0.01000"));
        let daemon = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
        connect(&daemon, &path).await;
        venue.lose_next_order_reply();
        if !matches!(snapshot, Full) {
            venue.partial_next_ioc(quantity("0.00500"));
        }
        if matches!(snapshot, ClippedWithoutTrades) {
            venue.split_ioc_without_fill_history();
        }
        venue.hold_ioc_snapshots(true);
        let submitting = daemon.begin("close").await;
        venue
            .wait_count("IOC placed", |c| c.order_attempts == 1)
            .await;
        let order = venue.orders().remove(0);
        let tid = order.oid + 100_000;
        match snapshot {
            ClippedWithoutTrades => venue.override_order_status(order.clipped_ioc()),
            OpenPartial => {
                let mut open = order.clone();
                open.status = "open";
                venue.override_order_status(open);
            }
            Full => {}
        }
        venue.hold_ioc_snapshots(false);
        let receipt = Daemon::finish("close", submitting).await;
        assert_sends(&venue, 1, 1);
        if matches!(snapshot, ClippedWithoutTrades) {
            assert_eq!(receipt.unwrap_err().code, "order_outcome_unknown");
            assert!(
                venue
                    .trace()
                    .iter()
                    .any(|row| row["event"] == "fills_unavailable")
            );
            assert_fills(&daemon, &venue, &[], "0").await;
            check_close_exposure(&daemon, quantity("0.01000")).await;
        } else {
            let Some(ExchangeResult::Order(report)) = receipt.unwrap() else {
                panic!("expected close receipt")
            };
            if matches!(snapshot, Full) {
                assert_eq!(report.order_status, OrderStatus::Filled);
                assert_eq!(report.filled_qty.as_decimal(), order.quantity);
                assert_fills(&daemon, &venue, &[tid], "0.01000").await;
                assert_eq!(
                    observe_ioc_cleanup(&daemon, &path, &order.cloid, "full").await,
                    IOC_CLEARED
                );
                continue;
            }
            assert_eq!(report.order_status, OrderStatus::PartiallyFilled);
            assert_fills(&daemon, &venue, &[tid], "0.00500").await;
            check_close_exposure(&daemon, quantity("0.00500")).await;
        }
        assert_eq!(
            ioc_pending(
                &daemon,
                &path,
                &order.cloid,
                daemon.status().await.pending_count
            )
            .await,
            (1, true, true)
        );
    }
}

#[tokio::test]
async fn ioc_status_without_trades_keeps_intent_until_both_distinct_fills_arrive() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    venue.seed_position(quantity("0.01000"));
    let daemon = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
    connect(&daemon, &path).await;
    venue.partial_next_ioc(quantity("0.00500"));
    venue.split_ioc_without_fill_history();
    let submitting = daemon.begin("close").await;
    venue
        .wait_count("one close", |c| c.order_attempts == 1)
        .await;
    let order = venue.orders().remove(0);
    let row = ioc_intent(&path, &order.cloid).unwrap();
    let error = Daemon::finish("close", submitting).await.unwrap_err();
    assert_eq!(error.code, "order_outcome_unknown");
    let trace = venue.trace();
    assert!(
        trace
            .iter()
            .any(|x| x["event"] == "ioc_snapshot" && x["feed"] == "orderStatus")
    );
    assert!(trace.iter().any(|x| x["event"] == "fills_unavailable"));
    assert_eq!(ioc_intent(&path, &order.cloid), Some(row.clone()));
    assert_eq!(
        ioc_pending(
            &daemon,
            &path,
            &order.cloid,
            daemon.status().await.pending_count
        )
        .await,
        (1, true, true)
    );
    assert_fills(&daemon, &venue, &[], "0").await;
    check_close_exposure(&daemon, quantity("0.01000")).await;

    // The trades share a price and size. Deliver the second first, twice.
    let tid = order.oid + 100_000;
    let second = venue.book_fill(order.oid, tid + 1, quantity("0.00250"));
    let first = venue.book_fill(order.oid, tid, quantity("0.00250"));
    venue.fills(vec![second.clone(), second.clone()]);
    let single = assert_fills(&daemon, &venue, &[tid + 1], "0.00250").await;
    let partial = cached_order(&daemon, &row.0).await.unwrap();
    assert_eq!(partial.order_status, OrderStatus::PartiallyFilled);
    assert_eq!(partial.filled_qty.as_decimal(), quantity("0.00250"));
    assert!(ioc_intent(&path, &order.cloid).is_some());
    check_close_exposure(&daemon, quantity("0.00750")).await;
    venue.fills(vec![first.clone(), second.clone(), first.clone()]);
    assert_eq!(
        observe_ioc_cleanup(&daemon, &path, &order.cloid, "split").await,
        IOC_CLEARED
    );
    let ids = assert_fills(&daemon, &venue, &[tid, tid + 1], "0.00500").await;
    assert!(single.is_subset(&ids));
    let terminal = cached_order(&daemon, &row.0).await.unwrap();
    assert_eq!(terminal.order_status, OrderStatus::Canceled);
    assert_eq!(terminal.filled_qty.as_decimal(), quantity("0.00500"));
    for fill in cached_fills(&daemon)
        .await
        .into_iter()
        .filter(|f| f.venue_order_id == terminal.venue_order_id)
    {
        assert_eq!(fill.commission.as_decimal(), quantity("0.00123"));
    }
    check_close_exposure(&daemon, quantity("0.00500")).await;
    daemon.crash();
    venue.restore_fill_history();
    for _ in 0..2 {
        let after = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
        connect(&after, &path).await;
        venue.fills(vec![second.clone(), first.clone()]);
        assert_eq!(
            assert_fills(&after, &venue, &[tid, tid + 1], "0.00500").await,
            ids
        );
        check_close_exposure(&after, quantity("0.00500")).await;
        assert_sends(&venue, 1, 1);
        after.crash();
    }
}

async fn run_partial_ioc(terminal_push: bool) {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    venue.seed_position(quantity("0.03000"));
    let before = case.spawn(&venue, &[]).await;
    connect(&before, &path).await;
    venue.partial_next_ioc(quantity("0.00743"));
    venue.hold_ioc_ack(true);
    venue.hold_ioc_snapshots(true);
    let sell = "sell 0.01000 reduce for BTC";
    let submitting = before.begin(sell).await;
    let held = until(
        "partial IOC response waiting at the real WS transport",
        || async {
            venue
                .trace()
                .into_iter()
                .find(|row| row["event"] == "ioc_ack_waiting")
        },
    )
    .await;
    let order = venue.orders().remove(0);
    assert!(order.reduce_only);
    assert_eq!(order.tif, "Ioc");
    assert_eq!(order.remaining, quantity("0.00257"));
    assert_eq!(order.status, "canceled");
    assert_eq!(held["ack"]["oid"], order.oid);
    assert_eq!(held["ack"]["cloid"], order.cloid);
    assert_eq!(
        held["ack"]["totalSz"].as_str().map(quantity),
        Some(quantity("0.00743"))
    );
    let original =
        ioc_intent(&path, &order.cloid).expect("same cloid committed before the ACK reaches velod");
    let serialized: OrderAny = serde_json::from_str(&original.1).expect("persisted original order");
    assert_eq!(serialized.status(), OrderStatus::Initialized);
    let cid = serialized.client_order_id();
    assert_eq!(original.0, cid.as_str());
    assert_eq!(deterministic_cloid_hex(cid), order.cloid);
    eprintln!(
        "IOC oid={} cloid suffix={} CID matches separate WAL read before partial WS ACK",
        order.oid,
        &order.cloid[order.cloid.len() - 8..]
    );
    venue.hold_ioc_ack(false);
    until("partial IOC ACK was sent on WS", || async {
        venue
            .trace()
            .into_iter()
            .find(|row| row["event"] == "ioc_ack_sent" && row["ack"]["cloid"] == order.cloid)
    })
    .await;
    // Replay only the pre-fill acceptance in both paths, so the IPC acknowledgement
    // need not wait on the HTTP reports we deliberately hold across this crash cut.
    venue.replay_acceptance(order.oid);
    let receipt = Daemon::finish(sell, submitting).await;
    if terminal_push {
        venue.fills(vec![venue.book_fill(
            order.oid,
            order.oid + 100_000,
            quantity("0.00743"),
        )]);
        venue.order_update(order.oid);
        until("terminal IOC WS was sent for the same order", || async {
            venue.trace().into_iter().find(|row| {
                row["event"] == "ioc_terminal_ws_sent"
                    && row["order"]["cloid"] == order.cloid
                    && row["order"]["oid"] == order.oid
            })
        })
        .await;
    }
    let Some(ExchangeResult::Order(ack)) =
        receipt.expect("same order's nonterminal WS acceptance unlocks IPC receipt")
    else {
        panic!("IOC IPC receipt")
    };
    assert_eq!(ack.client_order_id, Some(cid));
    assert_eq!(ack.venue_order_id.as_str(), order.oid.to_string());
    assert_eq!(ack.order_status, OrderStatus::Accepted);
    assert!(ack.filled_qty.as_decimal().is_zero());
    let first_cache = cached_order(&before, cid.as_str())
        .await
        .expect("same original client order in first process");
    assert_eq!(first_cache.client_order_id, Some(cid));
    if !terminal_push {
        assert_eq!(first_cache.order_status, OrderStatus::Accepted);
        assert!(first_cache.filled_qty.as_decimal().is_zero());
    }
    eprintln!(
        "IOC partial ACK sent, terminal WS={terminal_push}, IPC receipt status={:?} fill={}, cache={:?} fill={}, original WAL row={}",
        ack.order_status,
        ack.filled_qty,
        first_cache.order_status,
        first_cache.filled_qty,
        ioc_intent(&path, &order.cloid) == Some(original.clone())
    );
    let live_cleanup = if terminal_push {
        let cache = until(
            "first process cached the same CID's terminal WS",
            || async {
                let report = cached_order(&before, cid.as_str()).await?;
                (report.client_order_id == Some(cid)
                    && report.venue_order_id.as_str() == order.oid.to_string()
                    && report.order_status == OrderStatus::Canceled)
                    .then_some(report)
            },
        )
        .await;
        let measured = observe_ioc_cleanup(&before, &path, &order.cloid, "live WS").await;
        eprintln!(
            "IOC control with HTTP reports still held: status={:?}, fill={}",
            cache.order_status, cache.filled_qty
        );
        Some((measured, cache.order_status, cache.filled_qty.as_decimal()))
    } else {
        None
    };
    let direct = before
        .command(&format!("query order {cid} for BTC"))
        .await
        .unwrap_err();
    assert_eq!(direct.code, "exchange_query_timeout");
    let before_kill = ioc_intent(&path, &order.cloid);
    let wire_before_kill = venue.trace();
    assert!(
        !wire_before_kill
            .iter()
            .any(|row| row["event"] == "ioc_snapshot"),
        "no IOC terminal snapshot is served to the first process"
    );
    assert_eq!(
        wire_before_kill
            .iter()
            .filter(|row| row["event"] == "ioc_terminal_ws_sent")
            .count(),
        usize::from(terminal_push)
    );
    eprintln!(
        "IOC HTTP terminal snapshots served before crash=0, held query count={}",
        venue.counts().ioc_snapshot_holds
    );
    if !terminal_push {
        assert_eq!(before_kill, Some(original));
    }
    before.crash();
    assert_eq!(
        ioc_intent(&path, &order.cloid),
        before_kill,
        "same original row after process reap"
    );
    venue.hold_ioc_snapshots(false);
    eprintln!(
        "IOC terminal WS before crash={terminal_push}, original row after reap={}",
        before_kill.is_some()
    );

    let first = recover_ioc(&case, &venue, &order, cid, "first restart").await;
    let second = recover_ioc(&case, &venue, &order, cid, "second restart").await;
    assert_sends(&venue, 1, 1);
    let mut expected_intent = before_kill;
    let pending = [&first, &second].map(|recovery| recovery.pending);
    for recovery in [&first, &second] {
        assert_eq!(recovery.intent_after_reap.is_some(), recovery.pending.2);
        if expected_intent.is_some() {
            assert!(
                recovery.same_cid,
                "terminal cache must keep the loaded WAL CID; cleanup observations: {pending:?}"
            );
        }
        if recovery.intent_after_reap.is_some() {
            assert_eq!(
                recovery.intent_after_reap, expected_intent,
                "remaining row retains original account/CID/cloid and serialized intent"
            );
        }
        expected_intent = recovery.intent_after_reap.clone();
    }
    assert_eq!(
        first.fills, second.fills,
        "both startups observed exactly the same normalized execution ID"
    );
    if let Some(live) = live_cleanup {
        assert_eq!(
            (live, pending),
            (
                (IOC_CLEARED, OrderStatus::Canceled, quantity("0.00743")),
                [IOC_CLEARED; 2]
            ),
            "explicit terminal WS should clear the exact row before and across restarts"
        );
    }
    // Compare the unmodified first Ready samples as well as the eventual cleanup.
    // Deferred until both daemon lifetimes have been checked and reaped.
    assert_eq!(
        ([first.first_ready, second.first_ready], pending),
        ([IOC_CLEARED; 2], [IOC_CLEARED; 2]),
        "terminal IOC must be clear on each first Ready observation (global pending, same cloid in IPC, same cloid in WAL) and after each bounded cleanup observation"
    );
}

struct IocRecovery {
    first_ready: IocPending,
    pending: IocPending,
    intent_after_reap: Option<(String, String)>,
    same_cid: bool,
    fills: BTreeSet<TradeId>,
}

async fn recover_ioc(
    case: &Case,
    venue: &Venue,
    order: &venue::Order,
    cid: ClientOrderId,
    stage: &str,
) -> IocRecovery {
    let path = case.db_path();
    let trace_start = venue.trace().len();
    let after = case.spawn(venue, &[]).await;
    let published = connect(&after, &path).await;
    let first_ready = ioc_pending(&after, &path, &order.cloid, published.pending_count).await;
    eprintln!(
        "IOC {stage} first observed {:?}: (global pending, query pending, WAL)={first_ready:?}",
        published.state
    );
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
    let same_cid = closed.client_order_id == Some(cid);
    let trace = venue.trace();
    let sourced = trace[trace_start..].iter().any(|row| {
        row["event"] == "ioc_snapshot"
            && row["orders"].as_array().is_some_and(|orders| {
                orders.iter().any(|snapshot| {
                    snapshot["oid"] == order.oid
                        && snapshot["cloid"] == order.cloid
                        && snapshot["status"] == "canceled"
                        && snapshot["remaining"].as_str().map(quantity) == Some(quantity("0.00257"))
                })
            })
    });
    assert!(
        sourced,
        "restart must request terminal snapshot for the same cloid and oid"
    );
    assert!(
        trace[trace_start..]
            .iter()
            .any(|row| row["event"] == "fill_snapshot"
                && row["fill_ids"] == json!([order.oid + 100_000])),
        "restart must request the same filled execution"
    );
    eprintln!(
        "IOC {stage} served matching terminal and fill snapshots; cache OID={} status={:?} filled={}, original CID={same_cid}",
        closed.venue_order_id, closed.order_status, closed.filled_qty
    );
    let fills = assert_fills(&after, venue, &[order.oid + 100_000], "0.00743").await;
    assert_positions(&after, venue, "0.03000", "0.02257").await;
    eprintln!(
        "IOC {stage} realized executions={}, net BTC=0.02257",
        fills.len()
    );
    let pending = observe_ioc_cleanup(&after, &path, &order.cloid, stage).await;
    after.crash();
    let intent_after_reap = ioc_intent(&path, &order.cloid);
    eprintln!(
        "IOC {stage} WAL row after reap={}",
        intent_after_reap.is_some()
    );
    IocRecovery {
        first_ready,
        pending,
        intent_after_reap,
        same_cid,
        fills,
    }
}

#[tokio::test]
async fn s6_reduce_only_ioc_keeps_actual_fill_and_cancels_remainder_after_restart() {
    run_partial_ioc(false).await;
}

#[tokio::test]
async fn s6_reduce_only_ioc_with_live_terminal_ws_clears_before_and_after_restart() {
    run_partial_ioc(true).await;
}

fn init_db(path: &Path) -> VeloIntentDatabase {
    VeloIntentDatabase::open(
        path,
        Environment::Testnet,
        AccountId::from("HYPERLIQUID-001"),
    )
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
        let cloid = format!("0x{oid:032x}");
        assert!(venue.trace().iter().any(|row| {
            row["event"] == "ioc_snapshot"
                && row["orders"].as_array().is_some_and(|orders| {
                    orders.iter().any(|order| {
                        order["oid"] == oid
                            && order["cloid"] == cloid
                            && order["status"] == "filled"
                    })
                })
        }));
        eprintln!(
            "historical IOC oid={oid}, fixture cloid linked on history response, cached fill={expected}, terminal=Canceled"
        );
    }
    assert_fills(&daemon, &venue, &ids, "0.14861").await;
    assert_sends(&venue, 0, 0);
    daemon.crash();
}

fn sqlite_sidecar(path: &Path, suffix: &str) -> PathBuf {
    path.with_file_name(format!(
        "{}-{suffix}",
        path.file_name().unwrap().to_string_lossy()
    ))
}

#[derive(PartialEq, Eq)]
struct DatabaseFiles {
    main: Vec<u8>,
    wal: Option<Vec<u8>>,
}

impl DatabaseFiles {
    fn read(path: &Path) -> Self {
        let main = fs::read(path).unwrap();
        let wal = match fs::read(sqlite_sidecar(path, "wal")) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("read fixture WAL: {error}"),
        };
        Self { main, wal }
    }

    fn copy_to(&self, path: &Path) {
        fs::write(path, &self.main).unwrap();
        if let Some(wal) = &self.wal {
            fs::write(sqlite_sidecar(path, "wal"), wal).unwrap();
        }
    }

    fn log(&self, path: &Path, label: &str, stage: &str) {
        let shm = match fs::metadata(sqlite_sidecar(path, "shm")) {
            Ok(metadata) => Some(metadata.len()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("stat fixture SHM: {error}"),
        };
        eprintln!(
            "SQLite files {label}/{stage}: main length={}, WAL length={:?}, SHM length={shm:?}",
            self.main.len(),
            self.wal.as_ref().map(Vec::len)
        );
        // Optional evidence export copies the exact bytes just compared by the test.
        // The diagnostics runner hashes these copies without reopening SQLite.
        if let Some(root) = std::env::var_os("VELO_P0_2_SNAPSHOT_DIR") {
            static NEXT_SNAPSHOT: AtomicUsize = AtomicUsize::new(0);
            let sequence = NEXT_SNAPSHOT.fetch_add(1, Ordering::Relaxed);
            let name = format!("{}-{sequence:03}-{label}-{stage}", std::process::id());
            let directory = PathBuf::from(root).join(&name);
            fs::create_dir(&directory).expect("create isolated SQLite evidence directory");
            self.copy_to(&directory.join("snapshot.db"));
            eprintln!("SQLite SHA-256 evidence sample: {name}");
        }
    }
}

fn has_marker(message: &str, marker: &str) -> bool {
    message
        .split(|c: char| c.is_ascii_whitespace() || ",;[](){}|".contains(c))
        .any(|token| token == marker)
}

fn rejects_with(error: Option<&CommandError>, code: &str, markers: &[&str]) -> bool {
    error.is_some_and(|error| {
        error.code == code
            && markers
                .iter()
                .all(|marker| has_marker(&error.message, marker))
    })
}

async fn refuses_and_preserves(
    case: &Case,
    venue: &Venue,
    expected: &str,
    markers: &[&str],
) -> bool {
    let path = case.db_path();
    let initial = DatabaseFiles::read(&path);
    initial.log(&path, "velod case", "before startup");
    let daemon = case.spawn(venue, &[]).await;
    let reply = daemon.command("connect").await;
    let enabled = daemon.info().await.execute_enabled;
    let refused = DatabaseFiles::read(&path);
    refused.log(&path, "velod case", "connect returned");
    daemon.crash();
    let reaped = DatabaseFiles::read(&path);
    reaped.log(&path, "velod case", "after reap");
    eprintln!(
        "connect reply={reply:?}, expected code={expected}, markers={markers:?}, execution enabled={enabled}, bytes unchanged={}/{}",
        initial == refused,
        initial == reaped
    );
    assert_sends(venue, 0, 0);
    rejects_with(reply.as_ref().err(), expected, markers)
        && !enabled
        && initial == refused
        && initial == reaped
}

fn fixture_wal_writer(path: &Path) -> Connection {
    let db = Connection::open(path).unwrap();
    db.execute_batch("PRAGMA journal_mode=wal; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    db
}

mod wal_shape {
    use super::*;
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        enums::{OrderSide, TimeInForce},
        identifiers::{InstrumentId, StrategyId, TraderId},
        orders::LimitOrder,
        types::{Price, Quantity},
    };

    #[derive(Debug, PartialEq, Eq)]
    struct ShapeContents {
        schema: String,
        format_version: u32,
        seed: (String, String),
        intent: (String, String),
    }

    fn shape_contents(case: &Case, snapshot: &DatabaseFiles) -> ShapeContents {
        let isolated = tempfile::tempdir_in(case.root()).unwrap();
        let copy = isolated.path().join("inspect.db");
        snapshot.copy_to(&copy);
        let db = read_db(&copy);
        let schema = db
        .query_row(
            "SELECT group_concat(sql, char(10)) FROM (SELECT sql FROM sqlite_schema ORDER BY name)",
            [],
            |row| row.get(0),
        )
        .unwrap();
        let format_version = db
            .query_row(
                "SELECT format_version FROM db_meta WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let seed = db.query_row(
        "SELECT max_order_notional, max_market_exposure FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
        let intent = db
        .query_row(
            "SELECT client_order_id, cloid FROM order_intents WHERE account_id = 'HYPERLIQUID-001'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
        ShapeContents {
            schema,
            format_version,
            seed,
            intent,
        }
    }

    fn shape_fixture_writer(path: &Path) -> Connection {
        let db = fixture_wal_writer(path);
        db.execute_batch(
            "INSERT OR REPLACE INTO account_risk_settings (
                account_id, max_order_notional, max_market_exposure, paused
             ) VALUES ('HYPERLIQUID-001', '1350', '2750', 1);",
        )
        .unwrap();
        let cid = ClientOrderId::from("P02-SHAPE-SEED");
        let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let order = OrderAny::Limit(LimitOrder::new(
            TraderId::from("TRADER-P02"),
            StrategyId::from("STRAT-P02"),
            instrument,
            cid,
            OrderSide::Buy,
            Quantity::from("0.00100"),
            Price::from("49000.0"),
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000_u64),
        ));
        db.execute(
        "INSERT INTO order_intents (
            account_id, client_order_id, cloid, instrument_id, side, qty, price,
            order_type, reduce_only, client_id, order_json
         ) VALUES ('HYPERLIQUID-001', ?1, ?2, ?3, 'BUY', '0.00100', '49000.0', 'LIMIT', 0, NULL, ?4)",
        rusqlite::params![
            cid.as_str(), deterministic_cloid_hex(cid), instrument.to_string(),
            serde_json::to_string(&order).unwrap()
        ],
    ).unwrap();
        db
    }

    fn visible_shape(case: &Case, snapshot: &DatabaseFiles) -> (bool, bool) {
        let dir = tempfile::tempdir_in(case.root()).unwrap();
        let copy = dir.path().join("shape.db");
        snapshot.copy_to(&copy);
        read_db(&copy).query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='nuke_tasks'),
                EXISTS (SELECT 1 FROM pragma_table_info('account_risk_settings') WHERE name='paused')",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap()
    }

    async fn compare_shape_refusal(
        case: &Case,
        venue: &Venue,
        writer: Connection,
        shape: (bool, bool),
        markers: &[&str],
    ) -> bool {
        assert!(
            writer.is_autocommit(),
            "shape and seeds must commit before copying"
        );
        let path = case.db_path();
        let probe_case = Case::new();
        let probe_path = probe_case.db_path();
        let native_path = case.root().join("control.sqlite3");
        let seeded = DatabaseFiles::read(&path);
        assert!(seeded.wal.as_ref().is_some_and(|bytes| bytes.len() > 32));
        for target in [&native_path, &probe_path] {
            seeded.copy_to(target);
            assert!(DatabaseFiles::read(target) == seeded);
        }
        let native_keeper = fixture_wal_writer(&native_path);
        let probe_keeper = fixture_wal_writer(&probe_path);
        assert!(native_keeper.is_autocommit() && probe_keeper.is_autocommit());

        let capture = |stage: &str| {
            [
                (&path, "execution connect"),
                (&native_path, "native only"),
                (&probe_path, "daemon probe only"),
            ]
            .map(|(source, label)| {
                let bytes = DatabaseFiles::read(source);
                assert!(
                    bytes == DatabaseFiles::read(source),
                    "unstable main/WAL for {label} at {stage}"
                );
                bytes.log(source, label, stage);
                bytes
            })
        };
        let initial = capture("before startup");
        assert!(initial.iter().all(|copy| *copy == seeded));
        let probe_venue = Venue::new(probe_case.root()).await;
        let probe = probe_case.spawn(&probe_venue, &[]).await;
        let daemon = case.spawn(venue, &[]).await;
        let reply = daemon.command("connect").await;
        let enabled = daemon.info().await.execute_enabled;
        let probe_enabled = probe.info().await.execute_enabled;
        let refused = capture("connect returned");
        daemon.crash();
        probe.crash();
        let reaped = capture("after reap");
        eprintln!(
            "shape connect reply={reply:?}, expected code=db_schema_incomplete, markers={markers:?}, execution enabled={enabled}, probe execution enabled={probe_enabled}"
        );
        assert_sends(venue, 0, 0);
        assert_sends(&probe_venue, 0, 0);

        let main_only = DatabaseFiles {
            main: seeded.main.clone(),
            wal: None,
        };
        let initial_main_shape = visible_shape(case, &main_only);
        let logical_shape = visible_shape(case, &seeded);
        eprintln!(
            "SQLite shape (nuke_tasks, paused): main only={initial_main_shape:?}, restored main/WAL={logical_shape:?}"
        );
        assert_eq!(initial_main_shape, (true, true));
        assert_eq!(logical_shape, shape);
        let logical = shape_contents(case, &seeded);
        assert_eq!(logical.seed, ("1350".to_owned(), "2750".to_owned()));
        assert_eq!(
            logical.intent,
            (
                "P02-SHAPE-SEED".to_owned(),
                deterministic_cloid_hex(ClientOrderId::from("P02-SHAPE-SEED"))
            )
        );
        let stages = [initial, refused, reaped];
        let logical_results = stages.each_ref().map(|stage| {
            stage
                .each_ref()
                .map(|file| shape_contents(case, file) == logical)
        });
        eprintln!(
            "SQLite snapshot copies: format_version={}, seed={:?}, CID/cloid={:?}, logic unchanged per stage [execution/native/probe]={logical_results:?}",
            logical.format_version, logical.seed, logical.intent
        );
        assert!(
            stages
                .iter()
                .all(|stage| stage[1] == seeded && stage[2] == seeded),
            "native-only and probe-only controls must keep their starting bytes while held"
        );
        drop(writer);
        drop(native_keeper);
        drop(probe_keeper);
        capture("after closing keepers");
        rejects_with(reply.as_ref().err(), "db_schema_incomplete", markers)
            && !enabled
            && !probe_enabled
            && stages.iter().all(|stage| stage[0] == seeded)
            && logical_results.into_iter().flatten().all(|ok| ok)
    }

    #[tokio::test]
    async fn same_version_shape_wal_is_preserved_on_refusal() {
        let mut modified = Vec::new();
        for (label, ddl, shape, markers) in [
            (
                "missing table",
                "DROP TABLE nuke_tasks;",
                (false, true),
                ["reason=missing_table", "table=nuke_tasks"],
            ),
            (
                "missing column",
                "ALTER TABLE account_risk_settings RENAME COLUMN paused TO wrong_paused;",
                (true, false),
                [
                    "reason=missing_column",
                    "column=account_risk_settings.paused",
                ],
            ),
        ] {
            let case = Case::new();
            let venue = Venue::new(case.root()).await;
            let path = case.db_path();
            drop(init_db(&path));
            let writer = shape_fixture_writer(&path);
            writer.execute_batch(ddl).unwrap();
            eprintln!("invalid WAL-only database fault={label}");
            if !compare_shape_refusal(&case, &venue, writer, shape, &markers).await {
                modified.push(label);
            }
        }
        assert!(
            modified.is_empty(),
            "item 142 e2516: preflight refusal and byte preservation must both hold for {modified:?}"
        );
    }
}

#[tokio::test]
async fn incompatible_database_is_refused_and_preserved() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    drop(init_db(&path));
    let fixture_writer = fixture_wal_writer(&path);
    fixture_writer
        .execute(
            "UPDATE db_meta SET format_version = ?1 WHERE id = 1",
            [CURRENT_SCHEMA_VERSION + 1],
        )
        .unwrap();
    assert!(
        refuses_and_preserves(&case, &venue, "db_schema_version_too_new", &[]).await,
        "future schema refusal must preserve main file and WAL"
    );
}

#[tokio::test]
async fn supported_old_database_is_refused_and_preserved() {
    const V1_CHECKSUM: &str = "b5ccc99f255092c16cefc6da846b232e72ff1f499dd97d4c5e4309a07703b31a";
    const V2_CHECKSUM: &str = "2ea4779affc7acb01b1478006a1bba449d167957a20078bb56bdd41967bf1269";
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    let path = case.db_path();
    // The historical schema is checkpointed into the main file. The seed transaction
    // is committed afterwards, with autocheckpoint disabled and the idle keeper held.
    Connection::open(&path)
        .unwrap()
        .execute_batch(include_str!("fixtures/p0_2_legacy_v2.sql"))
        .unwrap();
    let seed_writer = fixture_wal_writer(&path);
    seed_writer
        .execute_batch(
            "INSERT INTO account_risk_settings VALUES ('HYPERLIQUID-001', '1350', '2750', 1);",
        )
        .unwrap();
    assert!(seed_writer.is_autocommit());

    let inspect = |files: &DatabaseFiles| {
        let directory = tempfile::tempdir_in(case.root()).unwrap();
        let copy = directory.path().join("inspect.db");
        files.copy_to(&copy);
        let db = read_db(&copy);
        let inventory: Vec<String> = db
            .prepare("SELECT type || ':' || name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let migrations: Vec<(u32, String)> = db
            .prepare("SELECT version, checksum FROM schema_migrations ORDER BY version")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let meta: (u32, bool) = db
            .query_row(
                "SELECT owner_epoch, restored_requires_reconcile FROM db_meta WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let seed: Option<(String, String, bool)> = db.query_row(
            "SELECT max_order_notional, max_market_exposure, paused FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional().unwrap();
        (inventory, migrations, meta, seed)
    };

    let original = DatabaseFiles::read(&path);
    original.log(&path, "legacy v2", "before startup");
    assert!(original.wal.as_ref().is_some_and(|wal| wal.len() > 32));
    let baseline = inspect(&original);
    assert_eq!(
        baseline.0,
        [
            "index:idx_native_attempts_pending",
            "index:idx_order_intents_account_cloid",
            "table:account_risk_settings",
            "table:db_meta",
            "table:native_order_attempts",
            "table:nuke_tasks",
            "table:order_intents",
            "table:schema_migrations",
        ]
    );
    assert_eq!(
        baseline.1,
        [(1, V1_CHECKSUM.into()), (2, V2_CHECKSUM.into())]
    );
    assert_eq!(baseline.2, (1, false));
    assert_eq!(baseline.3, Some(("1350".into(), "2750".into(), true)));
    let main_only = DatabaseFiles {
        main: original.main.clone(),
        wal: None,
    };
    assert!(
        inspect(&main_only).3.is_none(),
        "committed seed must exist only in the WAL at startup"
    );

    let daemon = case.spawn(&venue, &[]).await;
    let reply = daemon.command("connect").await;
    let enabled = daemon.info().await.execute_enabled;
    let refused = DatabaseFiles::read(&path);
    refused.log(&path, "legacy v2", "connect returned");
    daemon.crash();
    let reaped = DatabaseFiles::read(&path);
    reaped.log(&path, "legacy v2", "after reap");

    let while_running = inspect(&refused);
    let after_reap = inspect(&reaped);
    eprintln!(
        "P0-1 v2 reply={reply:?}, execution enabled={enabled}, inventory={:?}, historical migrations={:?}, seed={:?}; migrations after connect={:?}, after reap={:?}, bytes unchanged={}/{}",
        baseline.0,
        baseline.1,
        baseline.3,
        while_running.1,
        after_reap.1,
        original == refused,
        original == reaped
    );
    assert_sends(&venue, 0, 0);
    assert!(
        rejects_with(
            reply.as_ref().err(),
            "db_schema_version_unsupported",
            &[
                "reason=legacy_schema",
                "actual=2",
                &format!("expected={CURRENT_SCHEMA_VERSION}")
            ]
        ) && !enabled
            && while_running == baseline
            && after_reap == baseline
            && original == refused
            && original == reaped,
        "v5 must refuse old schema with a database schema error and preserve original v2 contents (P0-1 item 142)"
    );
}

#[tokio::test]
async fn interrupted_database_creation_is_refused_and_preserved() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    // Model the files left by an interrupted create. No connection is interrupted here.
    let fixture_writer = fixture_wal_writer(&case.db_path());
    fixture_writer.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL);").unwrap();
    assert!(
        refuses_and_preserves(
            &case,
            &venue,
            "db_schema_incomplete",
            &["reason=missing_table", "table=db_meta"],
        )
        .await,
        "partial-create residue refusal must preserve main file and WAL"
    );
}

#[tokio::test]
async fn corrupt_database_and_missing_same_version_shape_are_refused_and_preserved() {
    let mut failures = Vec::new();
    for fault in ["truncated database", "missing table", "missing column"] {
        let case = Case::new();
        let venue = Venue::new(case.root()).await;
        let path = case.db_path();
        drop(init_db(&path));
        let (code, markers): (&str, &[&str]) =
            match fault {
                "truncated database" => {
                    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
                    file.set_len(64).unwrap();
                    (
                        "db_integrity_check_failed",
                        &["reason=integrity_check_failed"],
                    )
                }
                "missing table" => {
                    Connection::open(&path)
                        .unwrap()
                        .execute_batch("DROP TABLE nuke_tasks;")
                        .unwrap();
                    (
                        "db_schema_incomplete",
                        &["reason=missing_table", "table=nuke_tasks"],
                    )
                }
                _ => {
                    Connection::open(&path).unwrap().execute_batch(
                    "ALTER TABLE account_risk_settings RENAME COLUMN paused TO wrong_paused;",
                ).unwrap();
                    (
                        "db_schema_incomplete",
                        &[
                            "reason=missing_column",
                            "column=account_risk_settings.paused",
                        ],
                    )
                }
            };
        eprintln!("invalid checkpointed database fault={fault}");
        if !refuses_and_preserves(&case, &venue, code, markers).await {
            failures.push(fault);
        }
    }
    assert!(
        failures.is_empty(),
        "exact preflight refusal and byte preservation must both hold for: {failures:?}"
    );
}

#[tokio::test]
async fn new_database_syncs_external_order_without_adoption() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    venue.seed_external_order(EXTERNAL_CLOID);
    let original = venue.orders().pop().expect("seeded external order");
    assert_eq!(original.cloid, EXTERNAL_CLOID);
    let path = case.db_path();
    let daemon = case.spawn(&venue, &[]).await;
    assert!(!path.exists());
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
    // Read the wire response so the existing build can finish the entire probe
    // even though the 142 recovery field is not yet in its Rust protocol type.
    let mut connection = daemon.begin("query recovery").await;
    let reply: serde_json::Value = tokio::time::timeout(
        process::WAIT,
        velo_command::ipc::read_frame(&mut connection),
    )
    .await
    .expect("recovery reply deadline")
    .expect("recovery reply frame")
    .expect("recovery reply");
    assert_eq!(reply["event"], "command_result");
    let exchange_data = &reply["result"]["exchange"];
    assert_eq!(exchange_data["kind"], "recovery_status");
    let data = &exchange_data["data"];
    let status: RecoveryStatus = serde_json::from_value(data.clone()).unwrap();
    let orphan_count = data["orphan_open_order_count"]
        .as_u64()
        .and_then(|count| u32::try_from(count).ok());
    assert_orphan_seen(&daemon, &venue).await;
    let pending_claimed = |pending: PendingOrders| {
        pending
            .orders
            .iter()
            .any(|row| row.cloid.as_deref() == Some(EXTERNAL_CLOID))
    };
    let pending_before = pending_claimed(pending_orders(&daemon).await);
    let read_risk = async || {
        let ExchangeResult::RiskStatus(status) = exchange(&daemon, "query risk").await else {
            panic!("risk status reply");
        };
        status
    };
    let read_persisted_pause = || {
        read_db(&path)
            .query_row(
                "SELECT paused FROM account_risk_settings WHERE account_id = ?1",
                ["HYPERLIQUID-001"],
                |row| row.get::<_, bool>(0),
            )
            .optional()
            .expect("read account pause from independent SQLite connection")
    };
    let risk_before = read_risk().await;
    let persisted_before = read_persisted_pause();
    let attempt = daemon.command(BUY).await;
    if matches!(attempt, Ok(Some(ExchangeResult::Order(_)))) {
        venue
            .wait_count("opening admitted next to an orphan order", |counts| {
                counts.order_attempts != 0
            })
            .await;
    }
    let persisted_after_open = read_persisted_pause();
    let after_open = read_risk().await;
    let halt = daemon.command("halt").await;
    let persisted_after_halt = read_persisted_pause();
    let after_halt = read_risk().await;
    let resume = daemon.command("resume").await;
    let persisted_after_resume = read_persisted_pause();
    let after_resume = read_risk().await;
    let pending_after = pending_claimed(pending_orders(&daemon).await);
    eprintln!(
        "external OID={} recovery={status:?}, wire orphan count={orphan_count:?}, opening={attempt:?}, halt={halt:?}, resume={resume:?}",
        original.oid
    );
    let adopted_before_reap = intents(&path).contains(EXTERNAL_CLOID);
    daemon.crash();
    let persisted_after_reap = read_persisted_pause();
    let ipc_pause = [
        risk_before.paused,
        after_open.paused,
        after_halt.paused,
        after_resume.paused,
    ];
    eprintln!(
        "orphan pause IPC before/open/halt/resume={ipc_pause:?}, SQLite before/open/halt/resume/reaped={:?}",
        [
            persisted_before,
            persisted_after_open,
            persisted_after_halt,
            persisted_after_resume,
            persisted_after_reap,
        ]
    );
    let adopted_after_reap = intents(&path).contains(EXTERNAL_CLOID);
    let order_open = venue.orders().iter().any(|order| {
        order.oid == original.oid && order.cloid == EXTERNAL_CLOID && order.status == "open"
    });
    let sends = venue.counts();
    eprintln!(
        "orphan after reap: external OID={} still open={order_open}, adopted={adopted_before_reap}/{adopted_after_reap}, sends={}/{}",
        original.oid, sends.order_attempts, sends.accepted_cloids
    );
    assert!(!pending_before && !pending_after && !adopted_before_reap && !adopted_after_reap);
    assert!(order_open, "original external order must remain open");
    assert!(risk_before.max_market_exposure.is_none());
    assert_eq!(status.state, RecoveryState::Ready);
    assert!(status.execution_connected && status.last_error.is_none());
    assert_eq!(orphan_count, Some(0));
    assert!(matches!(attempt, Ok(Some(ExchangeResult::Order(_)))));
    assert!(matches!(halt, Ok(Some(ExchangeResult::RiskStatus(risk))) if risk.paused));
    assert!(matches!(resume, Ok(Some(ExchangeResult::RiskStatus(risk))) if !risk.paused));
    assert_eq!(ipc_pause, [false, false, true, false]);
    assert!(!persisted_before.unwrap_or_default() && !persisted_after_open.unwrap_or_default());
    assert_eq!(
        [
            persisted_after_halt,
            persisted_after_resume,
            persisted_after_reap
        ],
        [Some(true), Some(false), Some(false)]
    );
    assert_eq!((sends.order_attempts, sends.accepted_cloids), (1, 1));
}

async fn assert_orphan_seen(daemon: &Daemon, venue: &Venue) {
    let oid = venue
        .orders()
        .iter()
        .find(|order| order.cloid == EXTERNAL_CLOID)
        .unwrap()
        .oid;
    let ExchangeResult::Orders(orders) = exchange(daemon, "query orders for BTC").await else {
        panic!("open orders reply")
    };
    assert!(
        orders
            .iter()
            .any(|order| order.venue_order_id.as_str() == oid.to_string())
    );
    eprintln!("daemon saw external fixture oid={oid}");
}

async fn connect_holding_position_snapshot(daemon: &Daemon, venue: &Venue) {
    venue.hold_position_snapshot(true);
    let pending = daemon.begin("connect").await;
    venue
        .wait_count("startup reached held post-TWAP snapshot", |counts| {
            counts.recovery_position_holds > 0
        })
        .await;
    Daemon::finish("connect", pending)
        .await
        .expect("connected while reconciliation is blocked on fixture");
    assert_eq!(
        daemon.status().await.state,
        RecoveryState::WaitingForReconciliation
    );
}

#[tokio::test]
async fn orphan_seen_while_reconciling_and_opening_denied_without_dispatch() {
    let case = Case::new();
    let venue = Venue::new(case.root()).await;
    venue.seed_external_order(EXTERNAL_CLOID);
    let daemon = case.spawn(&venue, &["--max-market-exposure", "4000"]).await;
    connect_holding_position_snapshot(&daemon, &venue).await;
    assert_orphan_seen(&daemon, &venue).await;
    let refusal = daemon
        .command(BUY)
        .await
        .expect_err("opening while unresolved must be denied");
    assert_eq!(refusal.code, "reconciliation_required");
    assert!(refusal.message.to_ascii_lowercase().contains("reconcil"));
    assert!(!intents(&case.db_path()).contains(EXTERNAL_CLOID));
    venue.hold_position_snapshot(false);
    daemon.crash();
    assert_sends(&venue, 0, 0);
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
    connect_holding_position_snapshot(&after, &venue).await;
    let refusal = after
        .command(BUY)
        .await
        .expect_err("restored database must inhibit opening before reconciliation");
    assert_eq!(refusal.code, "reconciliation_required");
    assert_sends(&venue, 1, 1);
    venue.hold_position_snapshot(false);
    let post_reconcile = until("post-restore orphan detection", || async {
        let status = after.status().await;
        (status.state == RecoveryState::WaitingForReconciliation
            && status.orphan_open_order_count == 1
            && status
                .last_error
                .as_deref()
                .is_some_and(|e| has_marker(e, "reason=orphan_open_orders")))
        .then_some(status)
    })
    .await;
    assert!(post_reconcile.execution_connected);
    assert!(post_reconcile.db.unwrap().owner_epoch > owner_epoch);
    let fill = venue.book_fill(order.oid, 501, quantity("0.00200"));
    venue.fills(vec![fill.clone(), fill]);
    assert_fills(&after, &venue, &[501], "0.00200").await;
    assert_positions(&after, &venue, "0", "0.00200").await;
    assert!(
        intents(&path).is_empty(),
        "stale backup must not claim the orphan intent"
    );
    assert_eq!(
        after
            .command(BUY)
            .await
            .expect_err("opening must remain blocked while orphan order is open")
            .code,
        "reconciliation_required"
    );
    assert_sends(&venue, 1, 1);
    after.crash();
}

async fn run_candle_gap() -> (StrategyStatus, u64, usize) {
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
    let mut narrow = false;
    until(
        "quote EMA warms independently of the candle queue",
        async || {
            narrow = !narrow;
            if narrow {
                venue.quote("49999", "50001");
            } else {
                venue.quote("49998", "50002");
            }
            let status = strategy_status(&daemon, &run.run_id).await;
            status
                .recent_logs
                .iter()
                .any(|log| log == "unrelated-quote-before:50000")
                .then_some(())
        },
    )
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
                .any(|entry| entry.starts_with(&format!("execution-fill:0.001:oid={oid}:bars=")))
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
    until("post-drop closed bars delivered", || async {
        let status = runs(&daemon, &status_command).await.remove(0);
        (status.bars_processed >= 4104).then_some(status)
    })
    .await;
    venue.quote("50009", "50011");
    let status = until(
        "new quote sample reaches independent indicator after the gap",
        || async {
            let status = strategy_status(&daemon, &run.run_id).await;
            status
                .recent_logs
                .iter()
                .any(|log| log.starts_with("unrelated-quote-after:"))
                .then_some(status)
        },
    )
    .await;
    eprintln!(
        "candle drops={}, indicator and execution markers={:?}",
        status.bars_dropped, status.recent_logs
    );
    assert_eq!(dropped.bars_dropped, status.bars_dropped);
    let booked = venue
        .trace()
        .iter()
        .filter(|row| {
            row["event"] == "fill" && row["data"]["oid"] == oid && row["data"]["tid"] == 601
        })
        .count();
    daemon.crash();
    assert_sends(&venue, 1, 1);
    (status, oid, booked)
}

#[tokio::test]
async fn pr30_exact_24_closed_bar_drops_keep_execution_callback_and_booking_once() {
    let (status, oid, booked) = run_candle_gap().await;
    assert_eq!(status.bars_dropped, 24);
    assert_eq!(status.market_events_dropped, 24);
    let prefix = format!("execution-fill:0.003:oid={oid}:bars=");
    let executions: Vec<u64> = status
        .recent_logs
        .iter()
        .filter_map(|log| log.strip_prefix(&prefix).map(|bars| bars.parse().unwrap()))
        .collect();
    assert_eq!(executions.len(), 1);
    assert!(
        (3..4099).contains(&executions[0]),
        "execution callback was observed after the backlog drained: {executions:?}"
    );
    assert_eq!(
        booked, 1,
        "durable venue journal must book the execution once"
    );
}

#[tokio::test]
async fn pr30_candle_drop_invalidates_indicator_and_leaves_quote_ema_warm() {
    // P0-3a / item 143. Only the BTC 1m bar stream has a gap. The same-run BTC
    // quote EMA is the control; this fixture does not exercise other bar timeframes.
    let (status, _, _) = run_candle_gap().await;
    for index in 1..=3 {
        assert!(
            status
                .recent_logs
                .contains(&format!("unrelated-quote-during:{index}:50000"))
        );
    }
    assert!(
        status
            .recent_logs
            .contains(&"unrelated-quote-after:50005".to_owned())
    );
    let rewarm: Vec<_> = status
        .recent_logs
        .iter()
        .filter(|entry| entry.starts_with("post-drop-ema:"))
        .map(String::as_str)
        .collect();
    assert_eq!(
        rewarm,
        [
            "post-drop-ema:1:warming",
            "post-drop-ema:2:warming",
            "post-drop-ema:3:ready"
        ],
        "bar indicator must invalidate and rewarm from contiguous bars (P0-3a item 143)"
    );
}
