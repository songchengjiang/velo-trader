use std::{
    fs,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use nautilus_common::cache::database::CacheDatabaseAdapter;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    events::{OrderEventAny, OrderSubmitted},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId},
    orders::{LimitOrder, Order, OrderAny},
    types::{Price, Quantity},
};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use rust_decimal::Decimal;
use tempfile::TempDir;
use ustr::Ustr;
use velo_command::protocol::Environment;
use velo_engine_core::risk_store::RiskLimitUpdate;
use velo_venues::IntentPersistenceFence;

#[cfg(windows)]
use super::lock::{same_resolved_db_path, validate_windows_path_components};
use super::{
    CURRENT_FORMAT_VERSION, CURRENT_SCHEMA_VERSION, NukeTaskState, PersistedNukeTask,
    PersistedSmartOrderParent, VeloIntentDatabase,
    lock::{
        DbPathError, db_lock_path, resolve_canonical_db_path, sqlite_sidecar_path,
        validate_windows_path_component,
    },
    parent_to_persisted, persisted_to_parent,
    schema::verify_integrity_check,
    writer::{DbCommand, commit_async_batch},
};

fn has_marker(message: &str, marker: &str) -> bool {
    message
        .split(|c: char| c.is_ascii_whitespace() || ",;[](){}|".contains(c))
        .any(|token| token == marker)
}

fn sample_limit_order(cid: &str) -> OrderAny {
    OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-TEST"),
        StrategyId::from("STRAT-TEST"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        ClientOrderId::from(cid),
        OrderSide::Buy,
        Quantity::from("0.1000"),
        Price::from("50000.0"),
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
        UnixNanos::from(1_700_000_000_000_000_000u64),
    ))
}

#[test]
fn cloid_matches_canonical_hyperliquid_derivation_and_lookup_by_cloid() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("cloid.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    let cid = ClientOrderId::from("VELO-LMT-CLOID-MATCH-1");
    let expected_cloid = velo_venues::Cloid::from_client_order_id(cid).to_hex();
    let order = sample_limit_order(cid.as_str());

    db.add_order(&order, None).unwrap();

    let intents = db.list_order_intents().unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].client_order_id, cid);
    assert_eq!(intents[0].cloid, expected_cloid);

    let by_cloid = db
        .find_order_intent_by_cloid(&expected_cloid.to_ascii_uppercase())
        .unwrap()
        .expect("intent should be indexed by cloid");
    assert_eq!(by_cloid.client_order_id, cid);
    assert_eq!(by_cloid.cloid, expected_cloid);
}

#[test]
fn rapid_add_and_delete_preserves_fifo_with_no_residual_rows() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("fifo.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    for i in 0..500 {
        let cid = ClientOrderId::from(format!("VELO-LMT-FIFO-{i:04}").as_str());
        let order = sample_limit_order(cid.as_str());
        db.add_order(&order, None).unwrap();
        db.delete_order(&cid).unwrap();
    }
    // Keep one final order alive to prove writes after rapid deletes still commit cleanly.
    let survivor = sample_limit_order("VELO-LMT-SURVIVOR");
    db.add_order(&survivor, None).unwrap();
    db.flush_writes().unwrap();

    let intents = db.list_order_intents().unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(
        intents[0].client_order_id,
        ClientOrderId::from("VELO-LMT-SURVIVOR")
    );
    assert_eq!(db.committed_write_count(), 1001);
    drop(db);

    let check = Connection::open(&db_path).unwrap();
    let integrity: String = check
        .pragma_query_value(None, "integrity_check", |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
}

#[test]
fn high_volume_async_writes_avoid_caller_spikes_and_pass_integrity_check() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("burst.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    let mut max_enqueue = Duration::ZERO;
    for i in 0..2_500 {
        let order = sample_limit_order(&format!("VELO-LMT-BURST-{i:05}"));
        let start = Instant::now();
        db.add_order(&order, None).unwrap();
        let elapsed = start.elapsed();
        if elapsed > max_enqueue {
            max_enqueue = elapsed;
        }
    }
    assert!(
        max_enqueue < Duration::from_millis(5),
        "LocalSet add_order enqueue spiked to {max_enqueue:?}"
    );

    db.checkpoint_passive().unwrap();
    assert_eq!(db.list_order_intents().unwrap().len(), 2_500);
    assert_eq!(db.committed_write_count(), 2_500);
    drop(db);

    let check = Connection::open(&db_path).unwrap();
    let integrity: String = check
        .pragma_query_value(None, "integrity_check", |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
}

#[test]
fn persistence_fence_commits_normally_and_propagates_sqlite_failure() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("fence.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    let fence = db.persistence_fence();

    let ok_order = sample_limit_order("VELO-LMT-FENCE-OK");
    db.add_order(&ok_order, None).unwrap();
    let ok_seq = fence.current_seq();
    rt.block_on(fence.wait_persisted(ok_seq))
        .expect("normal write must commit via persistence fence");
    assert!(fence.committed_seq() >= ok_seq);

    // Install a real SQLite trigger that aborts subsequent inserts (simulating disk full / IO error).
    {
        let raw = Connection::open(&db_path).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER fail_order_insert
                 BEFORE INSERT ON order_intents
                 BEGIN
                     SELECT RAISE(ABORT, 'simulated disk full');
                 END;",
        )
        .unwrap();
    }

    let bad_order = sample_limit_order("VELO-LMT-FENCE-FAIL");
    db.add_order(&bad_order, None).unwrap();
    let fail_seq = fence.current_seq();
    let err = rt
        .block_on(fence.wait_persisted(fail_seq))
        .expect_err("persistence fence must surface SQLite write failure");
    assert!(
        err.contains("simulated disk full"),
        "unexpected persistence error: {err}"
    );

    // SyncBarrier (`flush_writes`) must ALSO report the queued async write failure!
    let flush_err = db
        .flush_writes()
        .expect_err("flush_writes must fail when a queued async write failed");
    assert!(
        flush_err.to_string().contains("simulated disk full"),
        "unexpected flush_writes error: {flush_err}"
    );

    // Remove trigger (simulating transient DB failure recovery) and verify subsequent writes
    // commit cleanly and pass both the persistence fence and `flush_writes`.
    {
        let raw = Connection::open(&db_path).unwrap();
        raw.execute_batch("DROP TRIGGER fail_order_insert;")
            .unwrap();
    }
    let recovered_order = sample_limit_order("VELO-LMT-FENCE-RECOVERED");
    db.add_order(&recovered_order, None).unwrap();
    let recovered_seq = fence.current_seq();
    rt.block_on(fence.wait_persisted(recovered_seq))
        .expect("recovered write must pass persistence fence without sticky poisoning");
    db.flush_writes()
        .expect("flush_writes must succeed after recovery");
    // Earlier failed seq must still report failure if queried directly.
    assert!(rt.block_on(fence.wait_persisted(fail_seq)).is_err());
}

fn sample_limit_order_in_list(cid: &str, list_id: Option<&str>) -> OrderAny {
    OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-TEST"),
        StrategyId::from("STRAT-TEST"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        ClientOrderId::from(cid),
        OrderSide::Buy,
        Quantity::from("0.1000"),
        Price::from("50000.0"),
        TimeInForce::Gtc,
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        None,
        list_id.map(nautilus_model::identifiers::OrderListId::from),
        None,
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
    ))
}

#[test]
fn fallback_retry_all_succeeded_does_not_fail_flush_writes() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("retry_ok.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    drop(VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap());

    let mut conn = Connection::open(&db_path).unwrap();
    // `total_changes()` increments on the first row inside the multi-op batch (`== 1`) and
    // is NOT decremented on ROLLBACK. So the batch fails on row 2 (`total_changes() == 1`),
    // then isolated fallback retries row 1 (`total_changes()` becomes 2) and row 2 (`2 != 1`)
    // so BOTH succeed!
    conn.execute_batch(
        "CREATE TRIGGER transient_batch_fail
             BEFORE INSERT ON order_intents
             WHEN NEW.client_order_id = 'VELO-RETRY-OK-2' AND total_changes() = 1
             BEGIN
                 SELECT RAISE(ABORT, 'transient batch write error');
             END;",
    )
    .unwrap();

    let (fence, fence_writer) = IntentPersistenceFence::new();
    let committed = AtomicU64::new(0);
    let ops = vec![
        DbCommand::AddOrder {
            seq: 1,
            order: Box::new(sample_limit_order("VELO-RETRY-OK-1")),
            client_id: None,
        },
        DbCommand::AddOrder {
            seq: 2,
            order: Box::new(sample_limit_order("VELO-RETRY-OK-2")),
            client_id: None,
        },
    ];

    let err = commit_async_batch(
        &mut conn,
        account_id,
        &ops,
        &fence_writer,
        &committed,
        None,
        None,
    );
    assert!(
        err.is_none(),
        "fallback retry where all ops succeeded must not report an error to flush_writes, got: {err:?}"
    );
    assert_eq!(committed.load(Ordering::Acquire), 2);
    rt.block_on(fence.wait_persisted_range(1, 2))
        .expect("both retried orders must satisfy persistence fence");
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM order_intents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
}

#[test]
fn order_list_fallback_retry_is_atomic_on_child_failure() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("list_atomic.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    drop(VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap());

    let mut conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_sl_child
             BEFORE INSERT ON order_intents
             WHEN NEW.client_order_id = 'VELO-SL-FAIL'
             BEGIN
                 SELECT RAISE(ABORT, 'simulated SL child write failure');
             END;",
    )
    .unwrap();

    let (fence, fence_writer) = IntentPersistenceFence::new();
    let committed = AtomicU64::new(0);
    let ops = vec![
        DbCommand::AddOrder {
            seq: 1,
            order: Box::new(sample_limit_order_in_list(
                "VELO-PARENT-1",
                Some("OL-BRACKET-1"),
            )),
            client_id: None,
        },
        DbCommand::AddOrder {
            seq: 2,
            order: Box::new(sample_limit_order_in_list(
                "VELO-SL-FAIL",
                Some("OL-BRACKET-1"),
            )),
            client_id: None,
        },
        DbCommand::AddOrder {
            seq: 3,
            order: Box::new(sample_limit_order_in_list(
                "VELO-TP-1",
                Some("OL-BRACKET-1"),
            )),
            client_id: None,
        },
        DbCommand::AddOrder {
            seq: 4,
            order: Box::new(sample_limit_order("VELO-UNRELATED-OK")),
            client_id: None,
        },
    ];

    let err = commit_async_batch(
        &mut conn,
        account_id,
        &ops,
        &fence_writer,
        &committed,
        None,
        None,
    );
    assert!(
        err.as_deref()
            .is_some_and(|m| m.contains("simulated SL child write failure")),
        "failed bracket must surface child failure, got: {err:?}"
    );

    // Parent + SL + TP must roll back atomically (0 orphan parent row in SQLite),
    // while the unrelated order in the same co-batched slice still commits cleanly.
    let remaining: Vec<String> = {
        let mut stmt = conn
            .prepare("SELECT client_order_id FROM order_intents ORDER BY client_order_id")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    assert_eq!(remaining, vec!["VELO-UNRELATED-OK".to_owned()]);
    assert!(
        rt.block_on(fence.wait_persisted_range(1, 3)).is_err(),
        "whole bracket fence 1..=3 must fail when SL child fails"
    );
    assert!(
        rt.block_on(fence.wait_persisted(1)).is_err(),
        "parent seq 1 alone must also be marked failed when its OrderList rolled back"
    );
    rt.block_on(fence.wait_persisted(4))
        .expect("unrelated sibling order seq 4 must commit independently");
}

#[test]
fn order_list_crossing_64_op_slice_boundary_rolls_back_atomically_on_child_failure() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("cross_64_boundary.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    let fence = db.persistence_fence();

    // Install trigger failing ONLY the SL child of our cross-boundary OrderList.
    {
        let raw = Connection::open(&db_path).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER fail_cross_boundary_sl
                 BEFORE INSERT ON order_intents
                 WHEN NEW.client_order_id = 'VELO-CROSS-SL'
                 BEGIN
                     SELECT RAISE(ABORT, 'simulated cross-64 SL failure');
                 END;",
        )
        .unwrap();
    }

    // Hold an IMMEDIATE write lock on a separate connection so all 63 single orders + the
    // 3-leg OrderList (op indices 64, 65, 66) sit queued in the channel across the 64-op
    // slice boundary before the writer thread drains!
    let (lock_tx, lock_rx) = mpsc::sync_channel::<()>(1);
    let (release_tx, release_rx) = mpsc::sync_channel::<()>(1);
    let db_path_lock = db_path.clone();
    let lock_thread = std::thread::spawn(move || {
        let mut conn = Connection::open(&db_path_lock).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let _ = lock_tx.send(());
        let _ = release_rx.recv();
        tx.commit().unwrap();
    });
    lock_rx.recv().unwrap();

    // Enqueue 1 warmup order so the writer thread blocks inside BEGIN IMMEDIATE on our lock,
    // then enqueue 63 single orders + 3-leg OrderList (crossing the 64-op boundary) + 1 trailing
    // single order! Test BOTH staged `stage_order_list` AND raw `AddOrder` boundary continuation.
    db.add_order(&sample_limit_order("VELO-WARMUP"), None)
        .unwrap();
    std::thread::sleep(Duration::from_millis(20));

    for i in 0..63 {
        db.add_order(&sample_limit_order(&format!("VELO-PRE-{i:02}")), None)
            .unwrap();
    }

    // Cross-boundary 3-leg OrderList (index 63, 64, 65 in the channel -> straddles 64!).
    let list_id = nautilus_model::identifiers::OrderListId::from("OL-CROSS-64");
    let parent = sample_limit_order_in_list("VELO-CROSS-PARENT", Some(list_id.as_str()));
    let sl = sample_limit_order_in_list("VELO-CROSS-SL", Some(list_id.as_str()));
    let tp = sample_limit_order_in_list("VELO-CROSS-TP", Some(list_id.as_str()));
    {
        let _stage = db.stage_order_list(list_id, 3);
        db.add_order(&parent, None).unwrap();
        db.add_order(&sl, None).unwrap();
        db.add_order(&tp, None).unwrap();
    }
    let cross_barrier = fence.resolve_barrier(&[
        parent.client_order_id(),
        sl.client_order_id(),
        tp.client_order_id(),
    ]);

    // Also enqueue a second un-staged 3-leg OrderList straddling the next 64-op boundary!
    for i in 0..62 {
        db.add_order(&sample_limit_order(&format!("VELO-MID-{i:02}")), None)
            .unwrap();
    }
    let raw_list_id = nautilus_model::identifiers::OrderListId::from("OL-CROSS-RAW-64");
    let raw_parent = sample_limit_order_in_list("VELO-RAW-PARENT", Some(raw_list_id.as_str()));
    let raw_sl = sample_limit_order_in_list("VELO-CROSS-SL", Some(raw_list_id.as_str()));
    let raw_tp = sample_limit_order_in_list("VELO-RAW-TP", Some(raw_list_id.as_str()));
    db.add_order(&raw_parent, None).unwrap();
    db.add_order(&raw_sl, None).unwrap();
    db.add_order(&raw_tp, None).unwrap();
    let raw_barrier = fence.resolve_barrier(&[
        raw_parent.client_order_id(),
        raw_sl.client_order_id(),
        raw_tp.client_order_id(),
    ]);

    let tail = sample_limit_order("VELO-POST-TAIL");
    db.add_order(&tail, None).unwrap();
    let tail_seq = fence.current_seq();

    // Release lock so writer thread drains & commits all queued ops!
    let _ = release_tx.send(());
    lock_thread.join().unwrap();

    // Both cross-boundary OrderLists MUST fail atomically across their entire seq ranges!
    assert!(
        rt.block_on(cross_barrier.wait()).is_err(),
        "staged cross-64 OrderList must fail fence"
    );
    assert!(
        rt.block_on(raw_barrier.wait()).is_err(),
        "raw cross-64 OrderList must fail fence"
    );
    // Trailing healthy order MUST still commit cleanly!
    rt.block_on(fence.wait_persisted(tail_seq))
        .expect("trailing healthy order after cross-64 OrderList failure must commit");

    let intents: Vec<String> = db
        .list_order_intents()
        .unwrap()
        .into_iter()
        .map(|r| r.client_order_id.to_string())
        .collect();
    // Zero partial parent or TP rows from EITHER cross-64 OrderList may remain!
    for forbidden in [
        "VELO-CROSS-PARENT",
        "VELO-CROSS-SL",
        "VELO-CROSS-TP",
        "VELO-RAW-PARENT",
        "VELO-RAW-TP",
    ] {
        assert!(
            !intents.iter().any(|id| id == forbidden),
            "partial OrderList row {forbidden} leaked into SQLite across 64-op boundary!"
        );
    }
    assert!(intents.iter().any(|id| id == "VELO-POST-TAIL"));
    assert_eq!(intents.len(), 1 + 63 + 62 + 1);
}

#[test]
fn persistence_barrier_fails_closed_on_missing_or_evicted_failed_cids() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (fence, writer) = IntentPersistenceFence::new();

    // 1. Record a failed order CID, then record 16,500 subsequent committed orders to trigger
    //    `order_seqs` eviction of processed entries, and commit the latest unrelated order.
    let failed_cid = ClientOrderId::from("VELO-EVICTED-FAILED-CID");
    let failed_seq = fence.allocate_seq();
    fence.record_order_seq(failed_cid, failed_seq);
    writer.mark_failed(failed_seq, "simulated disk full on old order");

    for i in 0..16_500u64 {
        let cid = ClientOrderId::from(format!("VELO-OK-{i}").as_str());
        let seq = fence.allocate_seq();
        fence.record_order_seq(cid, seq);
        writer.mark_committed(seq);
    }

    // Even though `failed_cid` was evicted from `order_seqs` and newer orders committed
    // cleanly, resolving `failed_cid` MUST fail closed (never substituting latest committed seq)!
    let evicted_barrier = fence.resolve_barrier(&[failed_cid]);
    let evicted_err = rt
        .block_on(evicted_barrier.wait())
        .expect_err("evicted failed CID must NEVER pass via another order's committed seq");
    assert!(
        evicted_err.contains("missing SQLite intent persistence tracking"),
        "unexpected evicted CID error: {evicted_err}"
    );

    // 2. Single order with missing CID mapping -> fail closed!
    let unknown_single = ClientOrderId::from("VELO-NEVER-RECORDED-SINGLE");
    let single_barrier = fence.resolve_barrier(&[unknown_single]);
    assert!(
        rt.block_on(single_barrier.wait()).is_err(),
        "single order missing from persistence tracker must fail closed"
    );

    // 3. Multi-leg order list where leg 0 is committed but leg 1 is missing -> ENTIRE list
    //    MUST fail closed (every leg must have its own verified persistence tracking)!
    let known_leg = ClientOrderId::from("VELO-KNOWN-LEG-0");
    let known_seq = fence.allocate_seq();
    fence.record_order_seq(known_leg, known_seq);
    writer.mark_committed(known_seq);

    let missing_leg = ClientOrderId::from("VELO-MISSING-LEG-1");
    let list_barrier = fence.resolve_barrier(&[known_leg, missing_leg]);
    let list_err = rt
        .block_on(list_barrier.wait())
        .expect_err("order list with ANY missing leg CID must fail closed");
    assert!(
        list_err.contains("VELO-MISSING-LEG-1"),
        "error should identify missing leg CID, got: {list_err}"
    );

    // 4. Known committed single/multi-leg still passes cleanly.
    let ok_a = ClientOrderId::from("VELO-LIST-OK-A");
    let ok_b = ClientOrderId::from("VELO-LIST-OK-B");
    let seq_a = fence.allocate_seq();
    let seq_b = fence.allocate_seq();
    fence.record_order_seq(ok_a, seq_a);
    fence.record_order_seq(ok_b, seq_b);
    writer.mark_committed(seq_b);
    let ok_barrier = fence.resolve_barrier(&[ok_a, ok_b]);
    rt.block_on(ok_barrier.wait())
        .expect("order list with all legs committed must pass barrier");
    assert!(ok_barrier.is_verified());
}

#[test]
fn bundled_sqlite_includes_wal_reset_bug_fix() {
    let conn = Connection::open_in_memory().unwrap();
    let version: String = conn
        .query_row("SELECT sqlite_version()", [], |r| r.get(0))
        .unwrap();
    let parts: Vec<u32> = version
        .split('.')
        .take(3)
        .map(|p| p.parse::<u32>().expect("numeric SQLite version component"))
        .collect();
    assert_eq!(parts.len(), 3, "unexpected sqlite_version(): {version}");
    let ver = (parts[0], parts[1], parts[2]);
    eprintln!("Linked bundled SQLite version: {version}");
    assert!(
        ver >= (3, 51, 3),
        "Bundled SQLite {version} is vulnerable to WAL-reset concurrent checkpoint bug (requires >= 3.51.3)"
    );
}

#[test]
fn health_snapshot_is_zero_io_and_reflects_writer_faults_and_recovery() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("health.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    let snap = db.health_snapshot();
    assert_eq!(snap.schema_version, CURRENT_SCHEMA_VERSION);
    assert_eq!(snap.expected_schema_version, CURRENT_SCHEMA_VERSION);
    assert!(snap.integrity_ok);
    assert!(snap.writable);
    assert_eq!(snap.owner_epoch, 1);
    assert!(!snap.restored_requires_reconcile);
    assert_eq!(snap.last_backup_ms, None);
    assert_eq!(db.write_count(), 0);

    // Trigger a real writer fault via SQLite trigger and verify writable flips to false.
    {
        let raw = Connection::open(&db_path).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER fail_health_insert
                 BEFORE INSERT ON order_intents
                 BEGIN
                     SELECT RAISE(ABORT, 'disk fault');
                 END;",
        )
        .unwrap();
    }
    let fence = db.persistence_fence();
    db.add_order(&sample_limit_order("VELO-HEALTH-FAIL"), None)
        .unwrap();
    let fail_seq = fence.current_seq();
    assert!(rt.block_on(fence.wait_persisted(fail_seq)).is_err());
    assert!(!db.health_snapshot().writable);

    // Drop trigger and confirm a clean write restores writable = true.
    {
        let raw = Connection::open(&db_path).unwrap();
        raw.execute_batch("DROP TRIGGER fail_health_insert;")
            .unwrap();
    }
    db.add_order(&sample_limit_order("VELO-HEALTH-OK"), None)
        .unwrap();
    let ok_seq = fence.current_seq();
    rt.block_on(fence.wait_persisted(ok_seq)).unwrap();
    assert!(db.health_snapshot().writable);
}

#[test]
fn windows_db_filename_validation_rejects_aliases_and_preserves_valid_names() {
    for bad in [
        "",
        ".",
        "..",
        "state.sqlite3.",
        "state.sqlite3..",
        "state.sqlite3 ",
        "state.sqlite3 . ",
        "state.sqlite3:ads",
        "state.sqlite3::$DATA",
        "state\0.sqlite3",
        "state\x07.sqlite3",
        "state<1>.sqlite3",
        "NUL",
        "nul.sqlite3",
        "CON.sqlite3",
        "CON .sqlite3",
        "nul   .db",
        "COM1.db",
        "COM1 .txt",
        "COM\u{00B9}.sqlite3",
        "lpt\u{00B2}.sqlite3",
        "LPT\u{00B3}",
        "lpt9.sqlite3",
    ] {
        assert!(
            validate_windows_path_component(bad).is_err(),
            "expected invalid Windows filename {bad:?} to be rejected"
        );
    }

    for good in [
        "state.sqlite3",
        "STATE.SQLITE3",
        ".velo-testnet.sqlite3",
        "velo-testnet.0123456789abcdef.pre-v2-1700000000001.sqlite3",
        "my state.sqlite3",
    ] {
        assert!(
            validate_windows_path_component(good).is_ok(),
            "expected valid filename {good:?} to be accepted"
        );
    }
}

#[test]
fn resolve_canonical_db_path_unifies_missing_existing_and_platform_aliases() {
    let dir = TempDir::new().unwrap();

    // Non-filename paths are rejected on all platforms.
    assert!(matches!(
        resolve_canonical_db_path(Path::new(""), false),
        Err(DbPathError::InvalidPath(_))
    ));
    assert!(matches!(
        resolve_canonical_db_path(Path::new("."), false),
        Err(DbPathError::InvalidPath(_))
    ));
    assert!(matches!(
        resolve_canonical_db_path(Path::new(".."), false),
        Err(DbPathError::InvalidPath(_))
    ));
    assert!(matches!(
        resolve_canonical_db_path(&dir.path().join("."), false),
        Err(DbPathError::InvalidPath(_))
    ));
    assert!(matches!(
        resolve_canonical_db_path(&dir.path().join(".."), false),
        Err(DbPathError::InvalidPath(_))
    ));
    assert!(matches!(
        resolve_canonical_db_path(dir.path(), false),
        Err(DbPathError::NotRegularFile(_))
    ));
    assert!(matches!(
        resolve_canonical_db_path(Path::new(&format!("{}/", dir.path().display())), false),
        Err(DbPathError::InvalidPath(_))
    ));

    // Fresh path (before creation) and existing path (after creation) must produce the exact
    // same canonical path and lock key.
    let db_path = dir.path().join("state.sqlite3");
    let before_create = resolve_canonical_db_path(&db_path, false).unwrap();
    fs::write(&db_path, b"").unwrap();
    let after_create = resolve_canonical_db_path(&db_path, false).unwrap();
    assert_eq!(before_create, after_create);
    assert_eq!(
        db_lock_path(&before_create.canonical_path),
        db_lock_path(&after_create.canonical_path)
    );

    #[cfg(windows)]
    {
        // Ambiguous parent components (including verbatim `\\?\` paths and reserved device
        // directories) must be rejected before touching disk or stripping `\\?\`.
        for bad_parent_path in [
            r"\\?\C:\tmp\state.\db.sqlite3",
            r"\\?\C:\tmp\state \db.sqlite3",
            r"C:\tmp\state.\db.sqlite3",
            r"C:\tmp\CON .dir\db.sqlite3",
            r"C:\tmp\dir:ads\db.sqlite3",
            r"\\?\C:\tmp\COM¹\db.sqlite3",
        ] {
            assert!(
                validate_windows_path_components(Path::new(bad_parent_path)).is_err(),
                "expected ambiguous Windows path {bad_parent_path:?} to be rejected"
            );
        }
        for ok_path in [r"C:\tmp\state\db.sqlite3", r"\\?\C:\tmp\state\db.sqlite3"] {
            assert!(
                validate_windows_path_components(Path::new(ok_path)).is_ok(),
                "expected valid Windows path {ok_path:?} to be accepted"
            );
        }

        // Ambiguous Windows aliases are rejected before touching locks or SQLite.
        for alias in [
            "state.sqlite3.",
            "state.sqlite3 ",
            "state.sqlite3::$DATA",
            "state.sqlite3:stream",
            "NUL.sqlite3",
        ] {
            let alias_path = dir.path().join(alias);
            assert!(
                matches!(
                    resolve_canonical_db_path(&alias_path, false),
                    Err(DbPathError::InvalidPath(_))
                ),
                "expected Windows alias {} to be rejected",
                alias_path.display()
            );
        }
        assert!(matches!(
            resolve_canonical_db_path(Path::new(&format!("{}\\", db_path.display())), false),
            Err(DbPathError::InvalidPath(_))
        ));

        // Case variant of existing file resolves to the exact on-disk canonical path & lock key.
        let upper_path = dir.path().join("STATE.SQLITE3");
        let upper_resolved = resolve_canonical_db_path(&upper_path, false).unwrap();
        assert_eq!(upper_resolved, after_create);
        assert_eq!(
            db_lock_path(&upper_resolved.canonical_path),
            db_lock_path(&after_create.canonical_path)
        );

        // Extended-length `\\?\` prefix resolves identically to normal path.
        let verbatim_path =
            std::path::PathBuf::from(format!(r"\\?\{}", after_create.canonical_path.display()));
        let verbatim_resolved = resolve_canonical_db_path(&verbatim_path, false).unwrap();
        assert_eq!(verbatim_resolved, after_create);

        // Case-variant paths racing BEFORE file creation share the exact same in-process lock key.
        let fresh_lower =
            resolve_canonical_db_path(&dir.path().join("race.sqlite3"), false).unwrap();
        let fresh_upper =
            resolve_canonical_db_path(&dir.path().join("RACE.SQLITE3"), false).unwrap();
        assert!(same_resolved_db_path(&fresh_lower, &fresh_upper));

        // Near/over-200-char path consistently retains `\\?\` before and after creation and
        // opens cleanly with SQLite WAL + DbFileLock.
        let mut deep = dir.path().to_path_buf();
        for i in 0..8 {
            deep.push(format!("segment_{i:02}_0123456789abcdef"));
        }
        fs::create_dir_all(&deep).unwrap();
        let long_db = deep.join("long_state.sqlite3");
        let long_before = resolve_canonical_db_path(&long_db, false).unwrap();
        let long_handle = VeloIntentDatabase::open(
            &long_db,
            Environment::Testnet,
            AccountId::from("HYPERLIQUID-001"),
        )
        .unwrap();
        let long_after = resolve_canonical_db_path(&long_db, false).unwrap();
        assert_eq!(long_before, long_after);
        assert!(
            long_after
                .canonical_path
                .to_string_lossy()
                .starts_with(r"\\?\"),
            "expected long Windows canonical path to retain \\\\?\\ prefix: {}",
            long_after.canonical_path.display()
        );
        let long_upper = deep.join("LONG_STATE.SQLITE3");
        let long_err = VeloIntentDatabase::open(
            &long_upper,
            Environment::Testnet,
            AccountId::from("HYPERLIQUID-001"),
        )
        .expect_err("case variant of long live path must fail with db_locked");
        assert_eq!(long_err.code(), "db_locked");
        drop(long_handle);
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let link_path = dir.path().join("symlink.sqlite3");
        symlink(&db_path, &link_path).unwrap();
        assert!(matches!(
            resolve_canonical_db_path(&link_path, false),
            Err(DbPathError::Symlink(_))
        ));
    }
}

#[test]
fn hard_linked_db_and_lock_files_are_rejected_and_recover_after_unlink() {
    let dir = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db_path = dir.path().join("hardlink-src.sqlite3");
    drop(VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap());

    let hardlink_path = dir.path().join("hardlink-alias.sqlite3");
    if fs::hard_link(&db_path, &hardlink_path).is_err() {
        // Skip only on exotic filesystems without hard-link support.
        return;
    }

    // Both names of the multiply-linked DB fail closed before touching locks or SQLite.
    assert!(matches!(
        resolve_canonical_db_path(&db_path, false),
        Err(DbPathError::HardLink(_))
    ));
    assert!(matches!(
        resolve_canonical_db_path(&hardlink_path, false),
        Err(DbPathError::HardLink(_))
    ));
    let err_alias = VeloIntentDatabase::open(&hardlink_path, Environment::Testnet, account_id)
        .expect_err("hard-linked DB alias open must fail closed");
    assert_eq!(err_alias.code(), "db_integrity_check_failed");
    assert!(has_marker(
        &err_alias.to_string(),
        "reason=invalid_file_type"
    ));
    assert!(
        !db_lock_path(&hardlink_path).exists(),
        "hard-linked DB refusal must not create a second .velo.lock"
    );
    assert!(
        !sqlite_sidecar_path(&hardlink_path, "-wal").exists(),
        "hard-linked DB refusal must not open SQLite or create -wal"
    );

    // Removing the extra hard link restores nlink == 1 so open succeeds cleanly.
    fs::remove_file(&hardlink_path).unwrap();
    let live = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    // Creating a hard link while live is caught before backup_to opens source SQLite.
    fs::hard_link(&db_path, &hardlink_path).unwrap();
    let backup_dest = dir.path().join("should-not-create.sqlite3");
    let backup_err = live
        .backup_to(&backup_dest)
        .expect_err("backup_to from hard-linked live DB must fail closed");
    assert_eq!(backup_err.code(), "db_invalid_path");
    assert!(!backup_dest.exists());
    fs::remove_file(&hardlink_path).unwrap();
    drop(live);

    // Hard-linked `.velo.lock` file must also fail closed with `db_integrity_check_failed`.
    let lock_path = db_lock_path(&db_path);
    let lock_alias = dir.path().join("hardlink-lock-alias.velo.lock");
    fs::hard_link(&lock_path, &lock_alias).unwrap();
    let lock_err = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id)
        .expect_err("hard-linked .velo.lock must fail closed");
    assert_eq!(lock_err.code(), "db_integrity_check_failed");
    assert!(has_marker(
        &lock_err.to_string(),
        "reason=invalid_file_type"
    ));
    fs::remove_file(&lock_alias).unwrap();

    drop(VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap());
}

#[test]
fn nuke_tasks_upsert_load_active_and_load_latest_persist_across_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("nuke-tasks.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");

    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    assert_eq!(db.load_active_nuke_task().unwrap(), None);
    assert_eq!(db.load_latest_nuke_task().unwrap(), None);

    // External / reconciled orders must NOT pollute `order_intents`, while genuine
    // pre-submission strategy intents (`Initialized`, non-EXTERNAL) MUST be persisted.
    let external = OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-TEST"),
        StrategyId::from("EXTERNAL"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        ClientOrderId::from("777001"),
        OrderSide::Buy,
        Quantity::from("0.1000"),
        Price::from("50000.0"),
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
        Some(vec![ustr::Ustr::from("RECONCILIATION")]),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
    ));
    db.add_order(&external, None).unwrap();
    assert!(db.list_order_intents().unwrap().is_empty());

    let strat_intent = sample_limit_order("O-STRAT-INTENT-1");
    db.add_order(&strat_intent, None).unwrap();
    assert_eq!(db.list_order_intents().unwrap().len(), 1);
    db.remove_order_intent(&strat_intent.client_order_id())
        .unwrap();
    assert!(db.list_order_intents().unwrap().is_empty());

    let task1 = PersistedNukeTask {
        task_id: "nuke-1".into(),
        account_id: account_id.to_string(),
        state: NukeTaskState::Canceling,
        force_close_all: false,
        created_at_ms: 1_700_000_000_000,
        updated_at_ms: 1_700_000_000_100,
        report_json: Some(r#"{"task_id":"nuke-1"}"#.into()),
    };
    db.upsert_nuke_task(&task1).unwrap();
    assert_eq!(db.load_active_nuke_task().unwrap(), Some(task1.clone()));
    assert_eq!(db.load_latest_nuke_task().unwrap(), Some(task1.clone()));

    // Transition task1 to HaltedForManualReview -> not in-progress, still latest.
    let halted = PersistedNukeTask {
        state: NukeTaskState::HaltedForManualReview,
        updated_at_ms: 1_700_000_000_200,
        ..task1.clone()
    };
    db.upsert_nuke_task(&halted).unwrap();
    assert_eq!(db.load_active_nuke_task().unwrap(), None);
    assert_eq!(db.load_latest_nuke_task().unwrap(), Some(halted.clone()));

    // Reopen across simulated restart -> HaltedForManualReview persists cleanly.
    drop(db);
    let reopened = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    assert_eq!(reopened.load_active_nuke_task().unwrap(), None);
    assert_eq!(reopened.load_latest_nuke_task().unwrap(), Some(halted));

    // Supersede with force-close-all task2 -> active while Reducing, then CompletedLatched.
    let task2 = PersistedNukeTask {
        task_id: "nuke-2".into(),
        account_id: account_id.to_string(),
        state: NukeTaskState::Reducing,
        force_close_all: true,
        created_at_ms: 1_700_000_000_300,
        updated_at_ms: 1_700_000_000_350,
        report_json: Some(r#"{"task_id":"nuke-2"}"#.into()),
    };
    reopened.upsert_nuke_task(&task2).unwrap();
    assert_eq!(
        reopened.load_active_nuke_task().unwrap(),
        Some(task2.clone())
    );

    let done = PersistedNukeTask {
        state: NukeTaskState::CompletedLatched,
        updated_at_ms: 1_700_000_000_400,
        ..task2
    };
    reopened.upsert_nuke_task(&done).unwrap();
    assert_eq!(reopened.load_active_nuke_task().unwrap(), None);
    assert_eq!(reopened.load_latest_nuke_task().unwrap(), Some(done));
}

#[test]
fn persisted_nuke_task_requires_startup_latch_respects_explicit_resume_and_fails_closed() {
    let base = |state: NukeTaskState, report_json: Option<String>| PersistedNukeTask {
        task_id: "nuke-latch".into(),
        account_id: "HYPERLIQUID-001".into(),
        state,
        force_close_all: false,
        created_at_ms: 1_700_000_000_000,
        updated_at_ms: 1_700_000_000_000,
        report_json,
    };

    // Any in-progress state ALWAYS requires startup latch, even if report_json says latched=false.
    let unlatched_json = Some(
        serde_json::to_string(&velo_command::protocol::NukeReport {
            task_id: "nuke-latch".into(),
            account_id: "HYPERLIQUID-001".into(),
            state: NukeTaskState::HaltedForManualReview,
            force_close_all: false,
            latched: false,
            owner_epoch: 1,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
            verified_at_ms: None,
            scope: velo_command::protocol::NukeScope::All,
            instrument_scope: None,
            attributed_instruments: Vec::new(),
            attributed_positions: std::collections::BTreeMap::new(),
            frozen_participants: Vec::new(),
            canceled_orders: Vec::new(),
            reconciled_fills: Vec::new(),
            close_attempts: Vec::new(),
            external_orders_untouched: Vec::new(),
            residual_positions: Vec::new(),
            pending_intents: Vec::new(),
            failure_reasons: Vec::new(),
        })
        .unwrap(),
    );
    let latched_json = Some(
        serde_json::to_string(&velo_command::protocol::NukeReport {
            task_id: "nuke-latch".into(),
            account_id: "HYPERLIQUID-001".into(),
            state: NukeTaskState::HaltedForManualReview,
            force_close_all: false,
            latched: true,
            owner_epoch: 1,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
            verified_at_ms: None,
            scope: velo_command::protocol::NukeScope::All,
            instrument_scope: None,
            attributed_instruments: Vec::new(),
            attributed_positions: std::collections::BTreeMap::new(),
            frozen_participants: Vec::new(),
            canceled_orders: Vec::new(),
            reconciled_fills: Vec::new(),
            close_attempts: Vec::new(),
            external_orders_untouched: Vec::new(),
            residual_positions: Vec::new(),
            pending_intents: Vec::new(),
            failure_reasons: Vec::new(),
        })
        .unwrap(),
    );

    for state in [
        NukeTaskState::Latched,
        NukeTaskState::FreezingParticipants,
        NukeTaskState::Canceling,
        NukeTaskState::ReconcilingFills,
        NukeTaskState::Reducing,
        NukeTaskState::Verifying,
    ] {
        assert!(
            base(state, unlatched_json.clone()).requires_startup_latch(),
            "in-progress state {state:?} must always require startup latch"
        );
    }

    // HaltedForManualReview: latched when unacknowledged, missing JSON, or corrupt JSON;
    // unlatched ONLY after explicit resume persisted `latched: false`.
    assert!(
        base(NukeTaskState::HaltedForManualReview, latched_json.clone()).requires_startup_latch()
    );
    assert!(base(NukeTaskState::HaltedForManualReview, None).requires_startup_latch());
    assert!(
        base(
            NukeTaskState::HaltedForManualReview,
            Some("{corrupt".into())
        )
        .requires_startup_latch()
    );
    assert!(
        !base(NukeTaskState::HaltedForManualReview, unlatched_json.clone())
            .requires_startup_latch()
    );

    // CompletedLatched relies on `account_risk_settings.paused` rather than forcing re-latch.
    assert!(!base(NukeTaskState::CompletedLatched, latched_json).requires_startup_latch());
    assert!(!base(NukeTaskState::CompletedLatched, unlatched_json).requires_startup_latch());
}

#[test]
fn clean_single_ddl_initializes_format_version_risk_columns_and_smart_order_owner_columns() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("state").join("velo-clean.sqlite3");
    fs::create_dir_all(db_path.parent().unwrap()).unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    let health = db.health_snapshot();
    assert_eq!(health.schema_version, CURRENT_FORMAT_VERSION);
    assert_eq!(health.expected_schema_version, CURRENT_FORMAT_VERSION);
    assert!(health.integrity_ok);
    assert!(health.writable);
    assert_eq!(health.owner_epoch, 1);

    // Verify clean single-DDL tables & zero legacy `schema_migrations` table.
    {
        let raw = Connection::open(&db_path).unwrap();
        let has_legacy_migrations: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='schema_migrations'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(has_legacy_migrations, 0);

        let (fmt, env, acc): (u32, String, String) = raw
            .query_row(
                "SELECT format_version, environment, account_id FROM db_meta WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(fmt, CURRENT_FORMAT_VERSION);
        assert_eq!(env, "testnet");
        assert_eq!(acc, account_id.as_str());
    }

    // Verify risk settings persistence including max_account_exposure and price protection bps.
    db.configure_risk_limits(RiskLimitUpdate {
        max_order_notional: Some(Decimal::from(1_500)),
        max_market_exposure: Some(Decimal::from(5_000)),
        max_account_exposure: Some(Decimal::from(12_500)),
        max_adverse_price_bps: Some(350),
        max_spread_bps: Some(125),
    })
    .unwrap();
    let risk = db.load_risk_settings().unwrap();
    assert_eq!(risk.max_order_notional, Some(Decimal::from(1_500)));
    assert_eq!(risk.max_market_exposure, Some(Decimal::from(5_000)));
    assert_eq!(risk.max_account_exposure, Some(Decimal::from(12_500)));
    assert_eq!(risk.max_adverse_price_bps, Some(350));
    assert_eq!(risk.max_spread_bps, Some(125));
    assert_eq!(risk.effective_max_adverse_price_bps(), 350);
    assert_eq!(risk.effective_max_spread_bps(), 125);

    // Exercise smart_order_parents CRUD including first-class owner columns and algorithm-only state_json.
    let strat_parent = smart_orders::SmartOrderParent::new_local_twap(
        smart_orders::SmartOrderParams {
            parent_id: "ALGO-STRAT-1".into(),
            account_id: account_id.to_string(),
            instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
            side: OrderSide::Buy,
            reduce_only: false,
            total_qty: Decimal::new(10, 3),
            size_increment: Decimal::new(1, 3),
            price_increment: Decimal::new(1, 1),
            deadline_ms: Some(1_700_000_060_000),
            price_bound: Some(Decimal::from(50_000)),
            owner_epoch: health.owner_epoch,
            run_epoch: 7,
            seed: u64::MAX - 42,
            now_ms: 1_700_000_000_000,
        },
        2,
        60_000,
    )
    .unwrap()
    .with_owner_strategy_id(Some("STRAT-ALPHA".into()));

    let persisted = parent_to_persisted(&strat_parent).unwrap();
    assert_eq!(persisted.owner_strategy_id.as_deref(), Some("STRAT-ALPHA"));
    assert_eq!(persisted.owner_epoch, health.owner_epoch);
    assert_eq!(persisted.run_epoch, 7);
    let payload_val: serde_json::Value = serde_json::from_str(&persisted.state_json).unwrap();
    assert!(
        payload_val.get("owner_strategy_id").is_none()
            && payload_val.get("owner_epoch").is_none()
            && payload_val.get("run_epoch").is_none(),
        "state_json must hold ONLY internal algorithm state, got: {}",
        persisted.state_json
    );

    db.upsert_smart_order_parent(&persisted).unwrap();
    let loaded = db.load_active_smart_order_parents().unwrap();
    assert_eq!(loaded, vec![persisted.clone()]);
    let round_tripped = persisted_to_parent(&loaded[0]).unwrap();
    assert_eq!(round_tripped, strat_parent);

    // Halted rows with a non-null `active_child_id` MUST be returned by
    // `load_active_smart_order_parents` for startup cancel/reconcile, while halted rows
    // with `"active_child_id":null` are skipped.
    let active_row = PersistedSmartOrderParent {
        parent_id: "ALGO-TEST-1".into(),
        account_id: account_id.to_string(),
        instrument_id: "BTC-USD-PERP.HYPERLIQUID".into(),
        kind: "local_twap".into(),
        side: "BUY".into(),
        reduce_only: false,
        status: "active".into(),
        total_qty: "0.010".into(),
        filled_qty: "0.004".into(),
        remaining_qty: "0.006".into(),
        price_bound: Some("50000".into()),
        deadline_ms: Some(1_700_000_060_000),
        owner_strategy_id: None,
        owner_epoch: health.owner_epoch,
        run_epoch: 1,
        seed: u64::MAX - 42,
        state_json: r#"{"active_child_id":null}"#.into(),
        created_at_ms: 1_700_000_000_000,
        updated_at_ms: 1_700_000_010_000,
    };
    let halted_with_child = PersistedSmartOrderParent {
        parent_id: "ALGO-TEST-HALTED-OPEN".into(),
        status: "halted".into(),
        state_json: r#"{"active_child_id":"VELO-ALGO-1"}"#.into(),
        created_at_ms: 1_700_000_005_000,
        updated_at_ms: 1_700_000_030_000,
        ..active_row.clone()
    };
    let halted_clean = PersistedSmartOrderParent {
        parent_id: "ALGO-TEST-HALTED-CLEAN".into(),
        status: "halted".into(),
        state_json: r#"{"active_child_id":null}"#.into(),
        created_at_ms: 1_700_000_006_000,
        updated_at_ms: 1_700_000_031_000,
        ..active_row.clone()
    };
    db.upsert_smart_order_parent(&active_row).unwrap();
    db.upsert_smart_order_parent(&halted_with_child).unwrap();
    db.upsert_smart_order_parent(&halted_clean).unwrap();

    let recoverable = db.load_active_smart_order_parents().unwrap();
    let ids: Vec<&str> = recoverable.iter().map(|r| r.parent_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["ALGO-STRAT-1", "ALGO-TEST-1", "ALGO-TEST-HALTED-OPEN"]
    );
}

#[test]
fn incomplete_db_meta_is_read_only_in_checkpointed_and_wal_only_databases() {
    let account = AccountId::from("HYPERLIQUID-001");
    for (sql, reason, tag) in [
        ("DROP TABLE db_meta", "missing_table", "table=db_meta"),
        (
            "ALTER TABLE db_meta RENAME COLUMN id TO renamed_id",
            "missing_column",
            "column=db_meta.id",
        ),
        (
            "ALTER TABLE db_meta RENAME COLUMN owner_epoch TO renamed_epoch",
            "missing_column",
            "column=db_meta.owner_epoch",
        ),
    ] {
        for wal_only in [false, true] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("state.sqlite3");
            drop(VeloIntentDatabase::open(&path, Environment::Testnet, account).unwrap());
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("PRAGMA wal_autocheckpoint = 0; PRAGMA wal_checkpoint(TRUNCATE);")
                .unwrap();
            let base = fs::read(&path).unwrap();
            conn.execute_batch(sql).unwrap();
            verify_integrity_check(&conn, &path).unwrap();
            if wal_only {
                assert_eq!(fs::read(&path).unwrap(), base);
                for suffix in ["-wal", "-shm"] {
                    assert!(
                        fs::metadata(sqlite_sidecar_path(&path, suffix))
                            .unwrap()
                            .len()
                            > 0
                    );
                }
            } else {
                drop(conn);
                assert_ne!(fs::read(&path).unwrap(), base);
                assert!(!sqlite_sidecar_path(&path, "-wal").exists());
            }
            let snapshot = || {
                ["", "-wal", "-shm", "-journal"].map(|suffix| {
                    let file = sqlite_sidecar_path(&path, suffix);
                    if file.try_exists().unwrap() {
                        Some(fs::read(file).unwrap())
                    } else {
                        None
                    }
                })
            };
            let before = snapshot();
            assert!(before[0].is_some());
            let err = VeloIntentDatabase::open(&path, Environment::Testnet, account).unwrap_err();
            assert_eq!(err.code(), "db_schema_incomplete", "{err}");
            assert!(
                has_marker(&err.to_string(), &format!("reason={reason}")),
                "{err}"
            );
            assert!(has_marker(&err.to_string(), tag), "{err}");
            assert_eq!(snapshot(), before);
        }
    }
}

#[test]
fn private_file_failures_propagate_only_after_precheck_for_new_existing_and_sidecars() {
    use std::io;
    use velo_command::data_dir::{ensure_private_file, ensure_private_file_if_exists};

    fn deny(_: &Path) -> io::Result<()> {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    }
    fn unexpected(_: &Path) -> io::Result<()> {
        panic!("precheck rejection must not invoke permission hardening")
    }
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.sqlite3");
    let account = AccountId::from("HYPERLIQUID-001");
    let open = |main, sidecar| {
        VeloIntentDatabase::open_with_permissions(
            &path,
            Environment::Testnet,
            account,
            main,
            sidecar,
        )
    };
    let assert_denied = |err, file: &Path| {
        let super::IntentDbError::Io { context, source } = err else {
            panic!("expected file hardening failure: {err}");
        };
        assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
        assert!(
            context.contains(file.file_name().unwrap().to_str().unwrap()),
            "{context}"
        );
    };

    let wal = sqlite_sidecar_path(&path, "-wal");
    fs::write(&wal, b"orphan").unwrap();
    assert!(open(unexpected, unexpected).is_err());
    assert!(!path.exists());
    assert_eq!(fs::read(&wal).unwrap(), b"orphan");
    fs::remove_file(&wal).unwrap();

    assert_denied(open(deny, unexpected).unwrap_err(), &path);
    assert!(!path.exists());
    drop(VeloIntentDatabase::open(&path, Environment::Testnet, account).unwrap());
    let before = fs::read(&path).unwrap();
    assert_denied(open(deny, unexpected).unwrap_err(), &path);
    assert_eq!(fs::read(&path).unwrap(), before);

    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = sqlite_sidecar_path(&path, suffix);
        fs::write(&sidecar, []).unwrap();
        let err = open(ensure_private_file, |file| {
            if file.exists() {
                deny(file)
            } else {
                ensure_private_file_if_exists(file)
            }
        })
        .unwrap_err();
        assert_denied(err, &sidecar);
        fs::remove_file(sidecar).unwrap();
    }
    fs::write(&path, b"invalid").unwrap();
    assert!(open(unexpected, unexpected).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"invalid");
}

#[cfg(unix)]
#[test]
fn new_and_reopened_databases_and_live_sidecars_are_private() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.sqlite3");
    let account = AccountId::from("HYPERLIQUID-001");
    let open = || VeloIntentDatabase::open(&path, Environment::Testnet, account).unwrap();
    let assert_private = |file: &Path| {
        assert_eq!(
            fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o600
        )
    };
    let db = open();
    assert_private(&path);
    drop(db);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("UPDATE db_meta SET owner_epoch = 2;")
        .unwrap();
    let files = [
        path.clone(),
        sqlite_sidecar_path(&path, "-wal"),
        sqlite_sidecar_path(&path, "-shm"),
    ];
    for file in &files {
        fs::set_permissions(file, fs::Permissions::from_mode(0o644)).unwrap();
    }
    let _db = open();
    for file in &files {
        assert_private(file);
    }
}

#[test]
fn locked_readonly_precheck_enforces_exact_codes_tags_and_zero_byte_mutation_including_wal() {
    use sha2::{Digest, Sha256};

    let dir = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");
    let expected_tag = format!("expected={CURRENT_FORMAT_VERSION}");

    let sha256_of = |p: &Path| -> Option<(u64, String)> {
        let bytes = fs::read(p).ok()?;
        let mut h = Sha256::new();
        h.update(&bytes);
        Some((bytes.len() as u64, format!("{:x}", h.finalize())))
    };

    // 1. Existing 0-byte file -> db_integrity_check_failed + reason=unexpected_empty_file, unchanged.
    let empty_path = dir.path().join("empty.sqlite3");
    fs::write(&empty_path, b"").unwrap();
    let before = sha256_of(&empty_path);
    let err = VeloIntentDatabase::open(&empty_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_integrity_check_failed");
    assert!(
        has_marker(&err.to_string(), "reason=unexpected_empty_file"),
        "{err}"
    );
    assert_eq!(sha256_of(&empty_path), before);
    assert!(!sqlite_sidecar_path(&empty_path, "-wal").exists());

    // 2. Truncated/corrupt file -> db_integrity_check_failed + reason=integrity_check_failed, unchanged.
    let corrupt_path = dir.path().join("corrupt.sqlite3");
    fs::write(&corrupt_path, b"not-a-valid-sqlite-database-header-at-all").unwrap();
    let before = sha256_of(&corrupt_path);
    let err =
        VeloIntentDatabase::open(&corrupt_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_integrity_check_failed");
    assert!(
        has_marker(&err.to_string(), "reason=integrity_check_failed"),
        "{err}"
    );
    assert_eq!(sha256_of(&corrupt_path), before);

    // 3. Directory path (non-regular file) -> db_integrity_check_failed + reason=invalid_file_type.
    let dir_path = dir.path().join("not-a-file.sqlite3");
    fs::create_dir(&dir_path).unwrap();
    let err = VeloIntentDatabase::open(&dir_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_integrity_check_failed");
    assert!(
        has_marker(&err.to_string(), "reason=invalid_file_type"),
        "{err}"
    );

    // 4. Empty `schema_migrations` table only (missing `db_meta`) -> db_schema_incomplete + reason=missing_table table=db_meta.
    let empty_mig = dir.path().join("empty-mig.sqlite3");
    {
        let conn = Connection::open(&empty_mig).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL);",
        )
        .unwrap();
    }
    let before = sha256_of(&empty_mig);
    let err = VeloIntentDatabase::open(&empty_mig, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_schema_incomplete");
    assert!(
        has_marker(&err.to_string(), "reason=missing_table"),
        "{err}"
    );
    assert!(has_marker(&err.to_string(), "table=db_meta"), "{err}");
    assert_eq!(sha256_of(&empty_mig), before);

    // 5. Real legacy v2 DB with WAL-only data -> db_schema_version_unsupported + reason=legacy_schema actual=2 expected=<N>, DB+WAL untouched!
    let v2_live = dir.path().join("v2-live.sqlite3");
    let v2_path = dir.path().join("v2-wal.sqlite3");
    let v2_wal = sqlite_sidecar_path(&v2_path, "-wal");
    {
        let conn = Connection::open(&v2_live).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute_batch(
            "CREATE TABLE db_meta (id INTEGER PRIMARY KEY CHECK (id = 1), owner_epoch INTEGER NOT NULL, restored_requires_reconcile INTEGER NOT NULL DEFAULT 0);
             CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL);
             INSERT INTO db_meta (id, owner_epoch, restored_requires_reconcile) VALUES (1, 1, 0);
             INSERT INTO schema_migrations (version, checksum, applied_at_ms) VALUES (1, 'v1', 1000), (2, 'v2', 2000);",
        )
        .unwrap();
        fs::copy(&v2_live, &v2_path).unwrap();
        fs::copy(sqlite_sidecar_path(&v2_live, "-wal"), &v2_wal).unwrap();
    }
    let before_db = sha256_of(&v2_path);
    let before_wal = sha256_of(&v2_wal);
    assert!(before_wal.as_ref().unwrap().0 > 0);
    let err = VeloIntentDatabase::open(&v2_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_schema_version_unsupported");
    assert!(
        has_marker(&err.to_string(), "reason=legacy_schema"),
        "{err}"
    );
    assert!(has_marker(&err.to_string(), "actual=2"), "{err}");
    assert!(has_marker(&err.to_string(), &expected_tag), "{err}");
    assert_eq!(sha256_of(&v2_path), before_db);
    assert_eq!(sha256_of(&v2_wal), before_wal);

    // 6. Older format_version (3) & missing format_version & future format_version (99).
    let older_path = dir.path().join("older-fmt.sqlite3");
    drop(VeloIntentDatabase::open(&older_path, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&older_path).unwrap();
        conn.execute("UPDATE db_meta SET format_version = '3' WHERE id = 1", [])
            .unwrap();
    }
    let before = sha256_of(&older_path);
    let err = VeloIntentDatabase::open(&older_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_schema_version_unsupported");
    assert!(
        has_marker(&err.to_string(), "reason=format_version_mismatch"),
        "{err}"
    );
    assert!(has_marker(&err.to_string(), "actual=3"), "{err}");
    assert!(has_marker(&err.to_string(), &expected_tag), "{err}");
    assert_eq!(sha256_of(&older_path), before);

    {
        let conn = Connection::open(&older_path).unwrap();
        conn.execute("UPDATE db_meta SET format_version = '' WHERE id = 1", [])
            .unwrap();
    }
    let err = VeloIntentDatabase::open(&older_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_schema_version_unsupported");
    assert!(
        has_marker(&err.to_string(), "reason=format_version_mismatch"),
        "{err}"
    );
    assert!(has_marker(&err.to_string(), "actual=missing"), "{err}");

    {
        let conn = Connection::open(&older_path).unwrap();
        conn.execute("UPDATE db_meta SET format_version = '99' WHERE id = 1", [])
            .unwrap();
    }
    let err = VeloIntentDatabase::open(&older_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_schema_version_too_new");
    assert!(has_marker(&err.to_string(), "actual=99"), "{err}");
    assert!(has_marker(&err.to_string(), &expected_tag), "{err}");

    // 7. WAL-only missing table (`nuke_tasks`) -> db_schema_incomplete + reason=missing_table table=nuke_tasks, DB+WAL untouched!
    let drop_tbl_live = dir.path().join("drop-tbl-live.sqlite3");
    let drop_tbl_path = dir.path().join("drop-tbl-wal.sqlite3");
    let drop_tbl_wal = sqlite_sidecar_path(&drop_tbl_path, "-wal");
    drop(VeloIntentDatabase::open(&drop_tbl_live, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&drop_tbl_live).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute_batch("DROP TABLE nuke_tasks;").unwrap();
        fs::copy(&drop_tbl_live, &drop_tbl_path).unwrap();
        fs::copy(sqlite_sidecar_path(&drop_tbl_live, "-wal"), &drop_tbl_wal).unwrap();
    }
    let before_db = sha256_of(&drop_tbl_path);
    let before_wal = sha256_of(&drop_tbl_wal);
    let err =
        VeloIntentDatabase::open(&drop_tbl_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_schema_incomplete");
    assert!(
        has_marker(&err.to_string(), "reason=missing_table"),
        "{err}"
    );
    assert!(has_marker(&err.to_string(), "table=nuke_tasks"), "{err}");
    assert_eq!(sha256_of(&drop_tbl_path), before_db);
    assert_eq!(sha256_of(&drop_tbl_wal), before_wal);

    // 8. WAL-only missing column (`account_risk_settings.paused`) -> db_schema_incomplete + reason=missing_column column=account_risk_settings.paused, DB+WAL untouched!
    let drop_col_live = dir.path().join("drop-col-live.sqlite3");
    let drop_col_path = dir.path().join("drop-col-wal.sqlite3");
    let drop_col_wal = sqlite_sidecar_path(&drop_col_path, "-wal");
    drop(VeloIntentDatabase::open(&drop_col_live, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&drop_col_live).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute_batch("ALTER TABLE account_risk_settings RENAME COLUMN paused TO paused_old;")
            .unwrap();
        fs::copy(&drop_col_live, &drop_col_path).unwrap();
        fs::copy(sqlite_sidecar_path(&drop_col_live, "-wal"), &drop_col_wal).unwrap();
    }
    let before_db = sha256_of(&drop_col_path);
    let before_wal = sha256_of(&drop_col_wal);
    let err =
        VeloIntentDatabase::open(&drop_col_path, Environment::Testnet, account_id).unwrap_err();
    assert_eq!(err.code(), "db_schema_incomplete");
    assert!(
        has_marker(&err.to_string(), "reason=missing_column"),
        "{err}"
    );
    assert!(
        has_marker(&err.to_string(), "column=account_risk_settings.paused"),
        "{err}"
    );
    assert_eq!(sha256_of(&drop_col_path), before_db);
    assert_eq!(sha256_of(&drop_col_wal), before_wal);

    // 9. Environment & account identity mismatch -> db_identity_mismatch + exact reason tags.
    let id_path = dir.path().join("identity.sqlite3");
    drop(VeloIntentDatabase::open(&id_path, Environment::Testnet, account_id).unwrap());
    let before = sha256_of(&id_path);
    let env_err = VeloIntentDatabase::open(&id_path, Environment::Mainnet, account_id).unwrap_err();
    assert_eq!(env_err.code(), "db_identity_mismatch");
    assert!(
        has_marker(&env_err.to_string(), "reason=environment_mismatch"),
        "{env_err}"
    );
    assert_eq!(sha256_of(&id_path), before);

    let acc_err = VeloIntentDatabase::open(
        &id_path,
        Environment::Testnet,
        AccountId::from("HYPERLIQUID-999"),
    )
    .unwrap_err();
    assert_eq!(acc_err.code(), "db_identity_mismatch");
    assert!(
        has_marker(&acc_err.to_string(), "reason=account_mismatch"),
        "{acc_err}"
    );
    assert_eq!(sha256_of(&id_path), before);
}

#[test]
fn persisted_risk_settings_fail_closed_on_empty_or_invalid_values() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("bad-risk.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    drop(VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap());

    for (col, bad_val) in [
        ("max_order_notional", ""),
        ("max_order_notional", "0"),
        ("max_market_exposure", "-5"),
        ("max_account_exposure", ""),
        ("max_account_exposure", "not-a-number"),
        ("max_adverse_price_bps", ""),
        ("max_adverse_price_bps", "0"),
        ("max_adverse_price_bps", "10000"),
        ("max_spread_bps", ""),
        ("max_spread_bps", "0"),
        ("max_spread_bps", "10001"),
    ] {
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO account_risk_settings (account_id, paused) VALUES (?1, 0)",
                params![account_id.as_str()],
            )
            .unwrap();
            conn.execute(
                &format!("UPDATE account_risk_settings SET {col} = ?1 WHERE account_id = ?2"),
                params![bad_val, account_id.as_str()],
            )
            .unwrap();
        }
        let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
        let err = db.load_risk_settings().expect_err(&format!(
            "persisted {col}={bad_val:?} must fail closed and never degrade to unlimited"
        ));
        assert!(
            err.to_string().contains(col),
            "expected column name {col} in error: {err}"
        );
    }

    // Online backup and restore sanity check with WAL writes.
    let ok_path = dir.path().join("backup-src.sqlite3");
    let backup_path = dir.path().join("backup-copy.sqlite3");
    let restored_path = dir.path().join("restored.sqlite3");
    {
        let db = VeloIntentDatabase::open(&ok_path, Environment::Testnet, account_id).unwrap();
        db.configure_risk_limits(RiskLimitUpdate {
            max_account_exposure: Some(Decimal::from(8_000)),
            ..RiskLimitUpdate::default()
        })
        .unwrap();
        let receipt = db.backup_to(&backup_path).unwrap();
        assert_eq!(receipt.schema_version, CURRENT_FORMAT_VERSION);
        let raw = Connection::open_with_flags(
            &backup_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        verify_integrity_check(&raw, &backup_path).unwrap();
    }
    let restore = VeloIntentDatabase::restore_from_backup(&backup_path, &restored_path).unwrap();
    assert!(restore.restored_requires_reconcile);
    let restored =
        VeloIntentDatabase::open(&restored_path, Environment::Testnet, account_id).unwrap();
    assert_eq!(
        restored.load_risk_settings().unwrap().max_account_exposure,
        Some(Decimal::from(8_000))
    );
}

#[test]
fn add_order_skips_closed_and_reconciliation_orders_leaving_zero_unconfirmed_intents() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reconcile-filter.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    let ts = UnixNanos::from(1_700_000_000_000_000_000u64);
    let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

    // 1. Historical already-closed (`Filled`) order -> MUST NOT be persisted in `order_intents`.
    let mut filled_order = sample_limit_order("VELO-HIST-FILLED-1");
    let submitted = OrderSubmitted::new(
        filled_order.trader_id(),
        filled_order.strategy_id(),
        inst_id,
        filled_order.client_order_id(),
        account_id,
        UUID4::new(),
        ts,
        ts,
    );
    filled_order
        .apply(OrderEventAny::Submitted(submitted))
        .unwrap();
    let accepted = nautilus_model::events::OrderAccepted::new(
        filled_order.trader_id(),
        filled_order.strategy_id(),
        inst_id,
        filled_order.client_order_id(),
        VenueOrderId::from("99001"),
        account_id,
        UUID4::new(),
        ts,
        ts,
        true,
    );
    filled_order
        .apply(OrderEventAny::Accepted(accepted))
        .unwrap();
    let filled = nautilus_model::events::OrderFilled::new(
        filled_order.trader_id(),
        filled_order.strategy_id(),
        inst_id,
        filled_order.client_order_id(),
        VenueOrderId::from("99001"),
        account_id,
        nautilus_model::identifiers::TradeId::from("T-99001"),
        OrderSide::Buy,
        nautilus_model::enums::OrderType::Limit,
        Quantity::from("0.1000"),
        Price::from("50000.0"),
        nautilus_model::types::Currency::USDC(),
        nautilus_model::enums::LiquiditySide::Taker,
        UUID4::new(),
        ts,
        ts,
        true,
        None,
        None,
        None,
    );
    filled_order.apply(OrderEventAny::Filled(filled)).unwrap();
    assert!(filled_order.is_closed());
    db.add_order(&filled_order, None).unwrap();

    // 2. Synthetic Nautilus startup reconciliation order (`reconciliation = true`, still in
    //    `OrderStatus::Initialized` at the moment `materialize_external_order` calls `add_order`,
    //    even when the historical order carries a `VELO-` prefix and `VELO-MANUAL-001` claim).
    let recon_init = nautilus_model::events::OrderInitialized::new(
        TraderId::from("TRADER-TEST"),
        StrategyId::from("VELO-MANUAL-001"),
        inst_id,
        ClientOrderId::from("VELO-HIST-RECON-99002"),
        OrderSide::Buy,
        nautilus_model::enums::OrderType::Limit,
        Quantity::from("0.0500"),
        TimeInForce::Gtc,
        false,
        false,
        false,
        true, // reconciliation = true
        UUID4::new(),
        ts,
        ts,
        Some(Price::from("49000.0")),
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
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    );
    let recon_order = OrderAny::from_events(vec![OrderEventAny::Initialized(recon_init)])
        .expect("synthetic reconciliation order");
    assert!(!recon_order.is_closed());
    assert!(recon_order.init_event().reconciliation);
    db.add_order(&recon_order, None).unwrap();

    // 3. Explicitly `RECONCILIATION`-tagged order -> MUST NOT be persisted in `order_intents`.
    let tagged_order = OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-TEST"),
        StrategyId::from("VELO-MANUAL-001"),
        inst_id,
        ClientOrderId::from("VELO-TAGGED-99003"),
        OrderSide::Buy,
        Quantity::from("0.0500"),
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
        Some(vec![Ustr::from("RECONCILIATION")]),
        UUID4::new(),
        ts,
    ));
    db.add_order(&tagged_order, None).unwrap();

    assert_eq!(
        db.list_order_intents().unwrap().len(),
        0,
        "historical/closed/reconciliation orders must leave 0 unconfirmed intents"
    );
    assert_eq!(
        db.write_count(),
        0,
        "skipped historical/reconciliation orders must perform 0 SQLite writes"
    );

    // 4. Genuine open pre-submission Velo intent MUST still be persisted normally.
    let velo_intent = sample_limit_order("VELO-LMT-LIVE-1");
    db.add_order(&velo_intent, None).unwrap();
    let intents = db.list_order_intents().unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(
        intents[0].client_order_id,
        ClientOrderId::from("VELO-LMT-LIVE-1")
    );
}

#[test]
fn with_database_staged_limits_rejects_corrupt_nuke_state_and_enforces_startup_latch() {
    use std::sync::Arc;

    use nautilus_common::cache::Cache;
    use velo_command::protocol::{NukeReport, NukeScope, NukeTaskState};
    use velo_engine_core::risk_gate::{ProposedRiskOrder, RiskAdmissionGate};

    let dir = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");
    let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let cache = Cache::default();

    // 1. Structurally valid SQLite DB with paused=false and an invalid `nuke_tasks.state`
    //    MUST fail closed in BOTH `with_store` and `with_store_staged_limits`.
    let corrupt_path = dir.path().join("corrupt-nuke-state.sqlite3");
    {
        let db = VeloIntentDatabase::open(&corrupt_path, Environment::Testnet, account_id).unwrap();
        db.set_risk_paused(false).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&corrupt_path).unwrap();
        conn.execute(
            "INSERT INTO nuke_tasks (task_id, account_id, state, force_close_all, created_at_ms, updated_at_ms, report_json) \
             VALUES ('nuke-corrupt-1', 'HYPERLIQUID-001', 'corrupt_state', 0, 1000, 2000, NULL)",
            [],
        )
        .unwrap();
    }
    {
        let db = VeloIntentDatabase::open(&corrupt_path, Environment::Testnet, account_id).unwrap();
        assert!(
            RiskAdmissionGate::with_store_staged_limits(
                Arc::new(db.clone()),
                false,
                RiskLimitUpdate::default(),
            )
            .is_err(),
            "with_store_staged_limits must fail closed on unreadable nuke_tasks.state"
        );
        assert!(
            RiskAdmissionGate::with_store(Arc::new(db)).is_err(),
            "with_store must fail closed on unreadable nuke_tasks.state"
        );
    }

    // 2. Valid `HaltedForManualReview` latch with `paused = false` and `clear_risk_limits = true`:
    //    must initialize `paused = true`, block opening orders, allow reduce-only, NOT clear
    //    SQLite risk limits before `commit_staged_risk_limits()`, and keep `paused = true`
    //    even after `commit_staged_risk_limits()` clears the operator caps.
    let halted_path = dir.path().join("halted-latch.sqlite3");
    {
        let db = VeloIntentDatabase::open(&halted_path, Environment::Testnet, account_id).unwrap();
        db.configure_risk_limits(RiskLimitUpdate {
            max_order_notional: Some(Decimal::from(5_000)),
            max_market_exposure: Some(Decimal::from(20_000)),
            ..RiskLimitUpdate::default()
        })
        .unwrap();
        db.set_risk_paused(false).unwrap();
        let report = NukeReport {
            task_id: "nuke-halted-1".into(),
            account_id: account_id.to_string(),
            state: NukeTaskState::HaltedForManualReview,
            force_close_all: false,
            latched: true,
            owner_epoch: db.owner_epoch(),
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_100,
            verified_at_ms: None,
            scope: NukeScope::All,
            instrument_scope: None,
            attributed_instruments: vec![],
            attributed_positions: std::collections::BTreeMap::new(),
            frozen_participants: vec![],
            canceled_orders: vec![],
            reconciled_fills: vec![],
            close_attempts: vec![],
            external_orders_untouched: vec![],
            residual_positions: vec![],
            pending_intents: vec![],
            failure_reasons: vec!["Manual review required".into()],
        };
        db.upsert_nuke_task(&PersistedNukeTask {
            task_id: report.task_id.clone(),
            account_id: account_id.to_string(),
            state: NukeTaskState::HaltedForManualReview,
            force_close_all: false,
            created_at_ms: report.created_at_ms,
            updated_at_ms: report.updated_at_ms,
            report_json: Some(serde_json::to_string(&report).unwrap()),
        })
        .unwrap();
    }
    {
        let db = VeloIntentDatabase::open(&halted_path, Environment::Testnet, account_id).unwrap();
        let gate = RiskAdmissionGate::with_store_staged_limits(
            Arc::new(db.clone()),
            true,
            RiskLimitUpdate::default(),
        )
        .unwrap();
        assert!(gate.status().paused, "startup latch must pause account");
        assert!(!gate.is_nuke_in_progress());
        // Staged clear-risk-limits must NOT have mutated SQLite caps yet!
        let persisted_before = db.load_risk_settings().unwrap();
        assert!(persisted_before.paused);
        assert_eq!(
            persisted_before.max_order_notional,
            Some(Decimal::from(5_000))
        );
        assert_eq!(
            persisted_before.max_market_exposure,
            Some(Decimal::from(20_000))
        );

        // Opening order rejected; reduce-only allowed.
        let open_err = gate
            .admit_with_leg_count(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OPEN-BLOCKED"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::from(100)),
                }],
                1,
            )
            .unwrap_err();
        assert_eq!(open_err.code, "risk_paused");
        gate.admit_with_leg_count(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: ClientOrderId::from("REDUCE-OK"),
                instrument_id: inst_id,
                reduce_only: true,
                notional: Some(Decimal::from(100)),
            }],
            1,
        )
        .expect("reduce-only order must remain allowed while latched");

        // Committing staged `clear_risk_limits` clears caps while preserving `paused = true`.
        gate.commit_staged_risk_limits().unwrap();
        let persisted_after = db.load_risk_settings().unwrap();
        assert!(
            persisted_after.paused,
            "clear_risk_limits commit must preserve emergency pause latch"
        );
        assert_eq!(persisted_after.max_order_notional, None);
        assert_eq!(persisted_after.max_market_exposure, None);
    }

    // 3. In-progress `Canceling` nuke task with `paused = false`:
    //    must initialize BOTH `paused = true` AND `is_nuke_in_progress() == true`.
    let canceling_path = dir.path().join("canceling-latch.sqlite3");
    {
        let db =
            VeloIntentDatabase::open(&canceling_path, Environment::Testnet, account_id).unwrap();
        db.set_risk_paused(false).unwrap();
        db.upsert_nuke_task(&PersistedNukeTask {
            task_id: "nuke-canceling-1".into(),
            account_id: account_id.to_string(),
            state: NukeTaskState::Canceling,
            force_close_all: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_200,
            report_json: None,
        })
        .unwrap();
    }
    {
        let db =
            VeloIntentDatabase::open(&canceling_path, Environment::Testnet, account_id).unwrap();
        let gate = RiskAdmissionGate::with_store_staged_limits(
            Arc::new(db.clone()),
            true,
            RiskLimitUpdate::default(),
        )
        .unwrap();
        assert!(gate.status().paused);
        assert!(
            gate.is_nuke_in_progress(),
            "in-progress Canceling task must set nuke_in_progress from birth"
        );
        assert!(db.load_risk_settings().unwrap().paused);
    }
}

#[test]
fn remove_order_intent_committed_direct_ack_cannot_be_stolen_by_concurrent_flush_writes() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("delete_committed_race.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    // 1. Strict FIFO ordering + idempotency on happy path: add_order followed immediately by
    //    remove_order_intent_committed deletes the row (Ok(true)) and second call returns Ok(false).
    let happy_cid = ClientOrderId::from("VELO-FIFO-DEL-HAPPY-1");
    let happy_order = sample_limit_order(happy_cid.as_str());
    db.add_order(&happy_order, None).unwrap();
    assert!(db.remove_order_intent_committed(&happy_cid).unwrap());
    assert!(!db.remove_order_intent_committed(&happy_cid).unwrap());
    assert!(db.list_order_intents().unwrap().is_empty());

    // 2. Seed target row and install a BEFORE DELETE trigger that aborts DELETE deterministically.
    let target_cid = ClientOrderId::from("VELO-FIFO-DEL-RACE-1");
    let target_order = sample_limit_order(target_cid.as_str());
    db.add_order(&target_order, None).unwrap();
    db.flush_writes().unwrap();
    assert_eq!(db.list_order_intents().unwrap().len(), 1);

    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_committed_delete_race
             BEFORE DELETE ON order_intents
             BEGIN
                 SELECT RAISE(ABORT, 'simulated_direct_delete_abort');
             END;",
        )
        .unwrap();
    }

    // 3. Hold a brief BEGIN IMMEDIATE lock on a dedicated control thread so we can deterministically
    //    enqueue DeleteOrderCommitted AND multiple racing SyncBarrier (flush_writes) calls right
    //    behind it before releasing the lock.
    let (locked_tx, locked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let lock_path = db_path.clone();
    let lock_thread = std::thread::spawn(move || {
        let conn = Connection::open(&lock_path).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        conn.execute_batch("ROLLBACK;").unwrap();
    });
    locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let writes_before = db.write_count();
    let db_del = db.clone();
    let delete_thread =
        std::thread::spawn(move || db_del.remove_order_intent_committed(&target_cid));

    // Wait until DeleteOrderCommitted is enqueued and blocked on BEGIN IMMEDIATE in the writer.
    let enqueue_deadline = Instant::now() + Duration::from_secs(5);
    while db.write_count() <= writes_before {
        assert!(Instant::now() < enqueue_deadline);
        std::thread::sleep(Duration::from_millis(2));
    }

    // Spawn concurrent racing flush_writes() callers right behind DeleteOrderCommitted.
    let mut flush_threads = Vec::new();
    for _ in 0..3 {
        let db_flush = db.clone();
        flush_threads.push(std::thread::spawn(move || db_flush.flush_writes()));
    }
    // Give racing SyncBarriers a moment to enter the writer channel while BEGIN IMMEDIATE is held,
    // and verify non-blocking read-only snapshot still works immediately while writer is blocked.
    std::thread::sleep(Duration::from_millis(50));
    let ro_rows = db.list_order_intents_readonly().unwrap();
    assert_eq!(ro_rows.len(), 1);
    assert_eq!(ro_rows[0].client_order_id, target_cid);

    // Release the SQLite write lock so DeleteOrderCommitted executes and fails via trigger,
    // immediately followed by the racing SyncBarriers.
    release_tx.send(()).unwrap();
    lock_thread.join().unwrap();

    let delete_res = delete_thread.join().unwrap();
    let err = delete_res.expect_err(
        "DeleteOrderCommitted caller MUST receive its own SQLite error even when flush_writes races behind it",
    );
    assert_eq!(err.code(), "db_sqlite_error");
    assert!(
        err.to_string().contains("simulated_direct_delete_abort"),
        "unexpected error: {err}"
    );

    for handle in flush_threads {
        handle.join().unwrap().expect(
            "concurrent flush_writes SyncBarrier must not steal DeleteOrderCommitted error",
        );
    }

    // Row MUST remain intact in SQLite.
    let remaining = db.list_order_intents().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].client_order_id, target_cid);
    let ro_conn = Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let raw_count: i64 = ro_conn
        .query_row(
            "SELECT COUNT(*) FROM order_intents WHERE account_id = ?1 AND client_order_id = ?2",
            params![account_id.as_str(), target_cid.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(raw_count, 1);
}

#[test]
fn p1_clear_risk_limits_with_price_guard_is_single_atomic_tx() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("atomic_clear_with_bps.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");

    {
        let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
        db.configure_risk_limits(RiskLimitUpdate {
            max_order_notional: Some(Decimal::from(500)),
            max_market_exposure: Some(Decimal::from(1_000)),
            max_account_exposure: Some(Decimal::from(5_000)),
            max_adverse_price_bps: Some(300),
            max_spread_bps: None,
        })
        .unwrap();
        db.set_risk_paused(true).unwrap();

        // Inject a SQLite failure triggered by the bps override portion of the combined update.
        // Because clear + bps MUST run inside ONE atomic SQLite transaction, the failure must
        // roll back cleanly leaving ALL prior limits intact!
        let fault_conn = Connection::open(&db_path).unwrap();
        fault_conn
            .execute_batch(
                "CREATE TRIGGER fail_combined_bps_update
                 BEFORE UPDATE ON account_risk_settings
                 WHEN NEW.max_spread_bps = '150'
                 BEGIN
                     SELECT RAISE(ABORT, 'injected combined bps failure');
                 END;",
            )
            .unwrap();

        let err = db
            .clear_risk_limits_with_price_guard(Some(400), Some(150))
            .expect_err("injected trigger failure must abort combined clear + bps transaction");
        assert!(
            err.to_string().contains("injected combined bps failure"),
            "{err}"
        );

        let after_abort = db.load_risk_settings().unwrap();
        assert_eq!(after_abort.max_order_notional, Some(Decimal::from(500)));
        assert_eq!(after_abort.max_market_exposure, Some(Decimal::from(1_000)));
        assert_eq!(after_abort.max_account_exposure, Some(Decimal::from(5_000)));
        assert_eq!(after_abort.max_adverse_price_bps, Some(300));
        assert_eq!(after_abort.max_spread_bps, None);
        assert!(after_abort.paused, "paused must remain intact on rollback");

        drop(fault_conn);
    }

    // Reopen across restart to prove prior persisted limits survived durably in SQLite.
    {
        let reopened =
            VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
        let persisted = reopened.load_risk_settings().unwrap();
        assert_eq!(persisted.max_order_notional, Some(Decimal::from(500)));
        assert_eq!(persisted.max_market_exposure, Some(Decimal::from(1_000)));
        assert_eq!(persisted.max_account_exposure, Some(Decimal::from(5_000)));
        assert_eq!(persisted.max_adverse_price_bps, Some(300));
        assert_eq!(persisted.max_spread_bps, None);
        assert!(persisted.paused);

        let cleanup_conn = Connection::open(&db_path).unwrap();
        cleanup_conn
            .execute_batch("DROP TRIGGER fail_combined_bps_update;")
            .unwrap();
        drop(cleanup_conn);

        // Once healthy, combined clear + bps commits atomically while preserving `paused = true`.
        let committed = reopened
            .clear_risk_limits_with_price_guard(Some(400), Some(150))
            .unwrap();
        assert_eq!(committed.max_order_notional, None);
        assert_eq!(committed.max_market_exposure, None);
        assert_eq!(committed.max_account_exposure, None);
        assert_eq!(committed.max_adverse_price_bps, Some(400));
        assert_eq!(committed.max_spread_bps, Some(150));
        assert!(
            committed.paused,
            "paused must stay true on atomic clear+bps"
        );
    }

    let final_reopen =
        VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    let final_loaded = final_reopen.load_risk_settings().unwrap();
    assert_eq!(final_loaded.max_account_exposure, None);
    assert_eq!(final_loaded.max_adverse_price_bps, Some(400));
    assert_eq!(final_loaded.max_spread_bps, Some(150));
    assert!(final_loaded.paused);
}

#[test]
fn p2_precheck_rejects_missing_primary_key_and_preserves_db_and_wal_bytes() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("missing_pk_wal_preserved.sqlite3");
    let account = AccountId::from("HYPERLIQUID-001");

    // Build a v4 DB missing `account_risk_settings.account_id PRIMARY KEY`, with active WAL frames
    // held open via a keeper connection so the WAL file exists and is non-empty.
    let ddl = super::CLEAN_CREATE_SCHEMA_SQL.replace(
        "CREATE TABLE account_risk_settings (\n    account_id TEXT PRIMARY KEY,",
        "CREATE TABLE account_risk_settings (\n    account_id TEXT NOT NULL,",
    );
    assert_ne!(ddl, super::CLEAN_CREATE_SCHEMA_SQL);
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(&ddl).unwrap();
        conn.execute(
            "INSERT INTO db_meta(id, format_version, environment, account_id) VALUES (1, ?1, 'testnet', ?2)",
            params![CURRENT_FORMAT_VERSION, account.as_str()],
        )
        .unwrap();
    }
    let wal_keeper = Connection::open(&db_path).unwrap();
    wal_keeper
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    wal_keeper
        .execute(
            "INSERT INTO account_risk_settings (account_id, max_account_exposure, paused) VALUES (?1, '9999', 1)",
            params![account.as_str()],
        )
        .unwrap();

    let wal_path = super::lock::sqlite_sidecar_path(&db_path, "-wal");
    let before_main = std::fs::read(&db_path).unwrap();
    let before_wal = std::fs::read(&wal_path).unwrap();
    assert!(before_wal.len() > 32, "expected non-empty WAL sidecar");

    let err = VeloIntentDatabase::open(&db_path, Environment::Testnet, account)
        .expect_err("v4 precheck must reject missing PRIMARY KEY constraint");
    assert_eq!(err.code(), "db_schema_incomplete");
    let msg = err.to_string();
    assert!(
        msg.contains("reason=missing_primary_key")
            && msg.contains("account_risk_settings(account_id)"),
        "unexpected error: {msg}"
    );

    let after_main = std::fs::read(&db_path).unwrap();
    let after_wal = std::fs::read(&wal_path).unwrap();
    assert_eq!(
        before_main, after_main,
        "main DB bytes must remain invariant"
    );
    assert_eq!(before_wal, after_wal, "WAL bytes must remain invariant");
    drop(wal_keeper);
}

#[test]
fn risk_settings_field_updates_are_atomic_and_never_clobber_concurrent_paused() {
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };

    use rusqlite::{Connection, OpenFlags};

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("atomic_risk_settings_race.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");

    {
        let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

        // 1. Sequential field-level preservation checks.
        let initial = db
            .configure_risk_limits(RiskLimitUpdate {
                max_order_notional: Some(Decimal::from(1000)),
                max_market_exposure: Some(Decimal::from(5000)),
                ..RiskLimitUpdate::default()
            })
            .unwrap();
        assert!(!initial.paused);
        assert_eq!(initial.max_order_notional, Some(Decimal::from(1000)));
        assert_eq!(initial.max_market_exposure, Some(Decimal::from(5000)));

        let paused = db.set_risk_paused(true).unwrap();
        assert!(paused.paused);
        assert_eq!(paused.max_order_notional, Some(Decimal::from(1000)));
        assert_eq!(paused.max_market_exposure, Some(Decimal::from(5000)));

        // Partial limit update must preserve both `paused = true` and the untouched limit column.
        let partial = db
            .configure_risk_limits(RiskLimitUpdate {
                max_order_notional: Some(Decimal::from(2000)),
                ..RiskLimitUpdate::default()
            })
            .unwrap();
        assert!(partial.paused);
        assert_eq!(partial.max_order_notional, Some(Decimal::from(2000)));
        assert_eq!(partial.max_market_exposure, Some(Decimal::from(5000)));

        // Clearing limits must preserve `paused = true`.
        let cleared = db.clear_risk_limits().unwrap();
        assert!(cleared.paused);
        assert_eq!(cleared.max_order_notional, None);
        assert_eq!(cleared.max_market_exposure, None);

        // Reset `paused = false` before racing concurrent preset commit vs `halt`.
        let unpaused = db.set_risk_paused(false).unwrap();
        assert!(!unpaused.paused);

        // 2. Race concurrent `configure_risk_limits` vs `set_risk_paused(true)` behind a held
        //    SQLite write lock so both operations enter the FIFO queue while blocked.
        let (locked_tx, locked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let lock_path = db_path.clone();
        let lock_thread = std::thread::spawn(move || {
            let conn = Connection::open(&lock_path).unwrap();
            conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            conn.execute_batch("ROLLBACK;").unwrap();
        });
        locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let writes_before = db.write_count();
        let db_preset = db.clone();
        let db_halt = db.clone();
        let halt_thread = std::thread::spawn(move || db_halt.set_risk_paused(true));
        let preset_thread = std::thread::spawn(move || {
            db_preset.configure_risk_limits(RiskLimitUpdate {
                max_order_notional: Some(Decimal::from(1234)),
                max_market_exposure: Some(Decimal::from(5678)),
                ..RiskLimitUpdate::default()
            })
        });

        let enqueue_deadline = Instant::now() + Duration::from_secs(5);
        while db.write_count() < writes_before + 2 {
            assert!(Instant::now() < enqueue_deadline);
            std::thread::sleep(Duration::from_millis(2));
        }

        release_tx.send(()).unwrap();
        lock_thread.join().unwrap();

        halt_thread.join().unwrap().unwrap();
        preset_thread.join().unwrap().unwrap();

        let loaded = db.load_risk_settings().unwrap();
        assert!(
            loaded.paused,
            "concurrent configure_risk_limits MUST NEVER clobber paused=true"
        );
        assert_eq!(loaded.max_order_notional, Some(Decimal::from(1234)));
        assert_eq!(loaded.max_market_exposure, Some(Decimal::from(5678)));

        // Direct read-only SQLite inspection confirms durability immediately.
        let ro_conn =
            Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let (notional, exposure, paused_col): (Option<String>, Option<String>, i64) = ro_conn
            .query_row(
                "SELECT max_order_notional, max_market_exposure, paused
                 FROM account_risk_settings
                 WHERE account_id = ?1",
                params![account_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(notional.as_deref(), Some("1234"));
        assert_eq!(exposure.as_deref(), Some("5678"));
        assert_eq!(paused_col, 1);

        // 3. Also race `clear_risk_limits` vs `set_risk_paused(true)` from `paused = false`.
        db.set_risk_paused(false).unwrap();
        let (locked2_tx, locked2_rx) = mpsc::channel();
        let (release2_tx, release2_rx) = mpsc::channel();
        let lock_path2 = db_path.clone();
        let lock_thread2 = std::thread::spawn(move || {
            let conn = Connection::open(&lock_path2).unwrap();
            conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
            locked2_tx.send(()).unwrap();
            release2_rx.recv().unwrap();
            conn.execute_batch("ROLLBACK;").unwrap();
        });
        locked2_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let writes_before2 = db.write_count();
        let db_clear = db.clone();
        let db_halt2 = db.clone();
        let clear_thread = std::thread::spawn(move || db_clear.clear_risk_limits());
        let halt_thread2 = std::thread::spawn(move || db_halt2.set_risk_paused(true));

        let enqueue_deadline2 = Instant::now() + Duration::from_secs(5);
        while db.write_count() < writes_before2 + 2 {
            assert!(Instant::now() < enqueue_deadline2);
            std::thread::sleep(Duration::from_millis(2));
        }

        release2_tx.send(()).unwrap();
        lock_thread2.join().unwrap();

        clear_thread.join().unwrap().unwrap();
        halt_thread2.join().unwrap().unwrap();

        let loaded2 = db.load_risk_settings().unwrap();
        assert!(
            loaded2.paused,
            "concurrent clear_risk_limits MUST NEVER clobber paused=true"
        );
        assert_eq!(loaded2.max_order_notional, None);
        assert_eq!(loaded2.max_market_exposure, None);

        // Re-apply limits while paused so reopen check verifies both fields persist across restart.
        db.configure_risk_limits(RiskLimitUpdate {
            max_order_notional: Some(Decimal::from(777)),
            max_market_exposure: Some(Decimal::from(8888)),
            ..RiskLimitUpdate::default()
        })
        .unwrap();
    }

    // 4. Full reopen verifies both `paused == true` and risk limits survive restart.
    let reopened = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    let after_restart = reopened.load_risk_settings().unwrap();
    assert!(after_restart.paused);
    assert_eq!(after_restart.max_order_notional, Some(Decimal::from(777)));
    assert_eq!(after_restart.max_market_exposure, Some(Decimal::from(8888)));
}
