//! Stage 03 integration test suite (`step_03`):
//! 1. Legacy `v1` -> `v2` transparent auto-migration + automatic pre-migration online backup.
//! 2. Schema downgrade refusal (fail-closed, zero writes).
//! 3. Migration checksum tamper refusal (fail-closed, zero writes).
//! 4. Corrupt DB refusal & simulated failing migration atomic rollback + fail-closed backup abort.
//! 5. Online `backup_to` under active concurrent writes + failed backup preserves existing valid file.
//! 6. `restore_from_backup` epoch increment, stale WAL/SHM cleanup, corrupt backup rejection,
//!    `restored_requires_reconcile` latch, and startup reconcile opening-order gating.
//! 7. End-to-end health visibility (`DaemonInfo` / `velo status` / `query status`) and CLI hygiene
//!    (no `velo db` subcommand, zero new `velod` flags).

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use nautilus_common::cache::database::CacheDatabaseAdapter;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId},
    orders::{LimitOrder, Order, OrderAny},
    types::{Price, Quantity},
};
use rusqlite::{Connection, OpenFlags, params};
use rust_decimal::Decimal;
use tempfile::TempDir;
use tokio::time::timeout;
use velo_command::{
    data_dir::intent_db_path_in,
    ipc::{Endpoint, LocalListener, read_frame, write_frame},
    protocol::{
        ControlRequest, DaemonInfo, Environment, ExchangeResult, IpcRequest, RecoveryState,
        RecoveryStatus, Reply,
    },
};
use velo_engine_core::risk_gate::{ProposedRiskOrder, RiskAdmissionGate};
use velo_storage::{
    CURRENT_FORMAT_VERSION, CURRENT_SCHEMA_VERSION, VeloIntentDatabase,
    intent_db::deterministic_cloid_hex,
};
use velo_venues::{OrderDenial, OrderGate};

static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

fn next_namespace(prefix: &str) -> String {
    format!(
        "step03-{prefix}-{}-{}",
        std::process::id(),
        NEXT_NS.fetch_add(1, Ordering::Relaxed)
    )
}

fn velod_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velod"))
}

fn velo_bin() -> PathBuf {
    let name = format!("velo{}", std::env::consts::EXE_SUFFIX);
    let executable = std::env::var_os("VELO_TEST_CLI")
        .map(PathBuf::from)
        .unwrap_or_else(|| velod_bin().with_file_name(name));
    assert!(
        executable.is_file(),
        "build velo-cli before running step_03 tests: expected {}",
        executable.display()
    );
    executable
}

fn sample_limit_order(cid: &str) -> OrderAny {
    OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-STEP03"),
        StrategyId::from("STRAT-STEP03"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        ClientOrderId::from(cid),
        OrderSide::Buy,
        Quantity::from("0.2500"),
        Price::from("65000.0"),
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

const LEGACY_V1_DDL: &str = "
CREATE TABLE order_intents (
    account_id TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    cloid TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    side TEXT NOT NULL,
    qty TEXT NOT NULL,
    price TEXT,
    order_type TEXT NOT NULL,
    reduce_only INTEGER NOT NULL,
    client_id TEXT,
    order_json TEXT NOT NULL,
    PRIMARY KEY (account_id, client_order_id)
);
CREATE INDEX idx_order_intents_account_cloid
    ON order_intents (account_id, cloid);
CREATE TABLE account_risk_settings (
    account_id TEXT PRIMARY KEY,
    max_order_notional TEXT,
    max_market_exposure TEXT,
    paused INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE native_order_attempts (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    intent TEXT NOT NULL,
    venue_order_id TEXT,
    rejection TEXT,
    created_at_ms INTEGER NOT NULL
);
";

fn create_legacy_v1_db(path: &Path, account_id: AccountId) -> OrderAny {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(LEGACY_V1_DDL).unwrap();

    let order = sample_limit_order("VELO-V1-LEGACY-ORDER-1");
    let cid = order.client_order_id();
    let cloid = deterministic_cloid_hex(cid);
    let order_json = serde_json::to_string(&order).unwrap();
    conn.execute(
        "INSERT INTO order_intents (
            account_id, client_order_id, cloid, instrument_id, side, qty, price,
            order_type, reduce_only, client_id, order_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            account_id.as_str(),
            cid.as_str(),
            cloid,
            "BTC-USD-PERP.HYPERLIQUID",
            "BUY",
            "0.2500",
            Some("65000.0"),
            "LIMIT",
            0i64,
            Some("HYPERLIQUID"),
            order_json,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO account_risk_settings (account_id, max_order_notional, max_market_exposure, paused)
         VALUES (?1, ?2, ?3, ?4)",
        params![account_id.as_str(), "2500", "10000", 1i64],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO native_order_attempts (account_id, instrument_id, intent, venue_order_id, rejection, created_at_ms)
         VALUES (?1, ?2, ?3, NULL, NULL, ?4)",
        params![
            account_id.as_str(),
            "BTC-USD-PERP.HYPERLIQUID",
            "twap buy 0.5 10m",
            1_700_000_000_111i64,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO native_order_attempts (account_id, instrument_id, intent, venue_order_id, rejection, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, NULL, ?5)",
        params![
            account_id.as_str(),
            "BTC-USD-PERP.HYPERLIQUID",
            "twap sell 0.1 5m",
            "twap-9001",
            1_700_000_000_222i64,
        ],
    )
    .unwrap();
    order
}

fn assert_clean_non_wal_sqlite_file(path: &Path) {
    let header = fs::read(path).unwrap();
    assert!(
        header.len() >= 20 && &header[..16] == b"SQLite format 3\0",
        "expected valid SQLite header in {}",
        path.display()
    );
    assert_ne!(
        (header[18], header[19]),
        (2, 2),
        "backup {} must not have WAL header bytes (0x02, 0x02)",
        path.display()
    );
    let ro = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    let mode: String = ro
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    assert!(
        mode.eq_ignore_ascii_case("delete"),
        "expected DELETE journal mode on backup {}, got {mode}",
        path.display()
    );
    let integrity: String = ro
        .query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))
        .unwrap();
    assert!(
        integrity.eq_ignore_ascii_case("ok"),
        "expected integrity_check ok on backup {}, got {integrity}",
        path.display()
    );
    assert!(!PathBuf::from(format!("{}-wal", path.display())).exists());
    assert!(!PathBuf::from(format!("{}-shm", path.display())).exists());
}

#[test]
fn scenario_1_clean_single_ddl_init_and_zero_byte_or_legacy_v1_fail_closed() {
    let data_dir = TempDir::new().unwrap();
    let ns = next_namespace("clean-init");
    let account_id = AccountId::from("HYPERLIQUID-001");

    // 1a. Brand-new absent DB initializes cleanly in one atomic transaction with
    //     db_meta.format_version == CURRENT_FORMAT_VERSION and zero legacy schema_migrations table.
    let fresh_path = intent_db_path_in(data_dir.path(), Environment::Mainnet, Some(&ns)).unwrap();
    fs::create_dir_all(fresh_path.parent().unwrap()).unwrap();
    assert!(!fresh_path.exists());
    let fresh_db = VeloIntentDatabase::open(&fresh_path, Environment::Mainnet, account_id).unwrap();
    let fresh_health = fresh_db.health_snapshot();
    assert_eq!(fresh_health.schema_version, CURRENT_FORMAT_VERSION);
    assert_eq!(fresh_health.expected_schema_version, CURRENT_FORMAT_VERSION);
    assert!(fresh_health.integrity_ok);
    assert!(fresh_health.writable);
    assert_eq!(fresh_health.owner_epoch, 1);
    assert!(!fresh_health.restored_requires_reconcile);
    assert_eq!(fresh_health.last_backup_ms, None);
    drop(fresh_db);

    {
        let raw = Connection::open(&fresh_path).unwrap();
        let has_legacy: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='schema_migrations'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(has_legacy, 0, "clean DDL must not create schema_migrations");
        let (fmt, env, acc, epoch, restored): (u32, String, String, i64, i64) = raw
            .query_row(
                "SELECT format_version, environment, account_id, owner_epoch, restored_requires_reconcile
                 FROM db_meta WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(fmt, CURRENT_FORMAT_VERSION);
        assert_eq!(env, "mainnet");
        assert_eq!(acc, account_id.as_str());
        assert_eq!(epoch, 1);
        assert_eq!(restored, 0);
    }

    // 1b. Pre-existing 0-byte file MUST fail closed with `db_integrity_check_failed` +
    //     `reason=unexpected_empty_file` without mutating it or creating `-wal`.
    let empty_path = data_dir.path().join("state").join("empty-zero.sqlite3");
    fs::write(&empty_path, b"").unwrap();
    let empty_err = VeloIntentDatabase::open(&empty_path, Environment::Testnet, account_id)
        .expect_err("existing 0-byte DB file must fail closed");
    assert_eq!(empty_err.code(), "db_integrity_check_failed");
    assert!(
        empty_err
            .to_string()
            .contains("reason=unexpected_empty_file"),
        "{empty_err}"
    );
    assert_eq!(fs::metadata(&empty_path).unwrap().len(), 0);
    assert!(!PathBuf::from(format!("{}-wal", empty_path.display())).exists());

    // 1c. Legacy v1 DB (3 original tables, no db_meta) MUST fail closed with
    //     `db_schema_version_unsupported` (`reason=legacy_schema`, `actual=1`) and ZERO writes!
    let legacy_path = intent_db_path_in(data_dir.path(), Environment::Testnet, Some(&ns)).unwrap();
    let _legacy_order = create_legacy_v1_db(&legacy_path, account_id);
    let legacy_bytes_before = fs::read(&legacy_path).unwrap();
    let legacy_err = VeloIntentDatabase::open(&legacy_path, Environment::Testnet, account_id)
        .expect_err("legacy v1 database must fail closed without auto-migration");
    assert_eq!(legacy_err.code(), "db_schema_version_unsupported");
    let msg = legacy_err.to_string();
    assert!(msg.contains("reason=legacy_schema"), "{msg}");
    assert!(msg.contains("actual=1"), "{msg}");
    assert!(
        msg.contains(&format!("expected={CURRENT_FORMAT_VERSION}")),
        "{msg}"
    );
    assert_eq!(
        fs::read(&legacy_path).unwrap(),
        legacy_bytes_before,
        "rejected legacy v1 DB must remain 100% byte-identical"
    );
}

#[test]
fn scenario_2_downgrade_refusal_fails_closed_with_zero_writes() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("future-v99.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");

    drop(VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap());

    // Stamp future format_version 99 into db_meta and switch to DELETE mode so no sidecars exist.
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
        conn.execute("UPDATE db_meta SET format_version = 99 WHERE id = 1", [])
            .unwrap();
    }

    let bytes_before = fs::read(&db_path).unwrap();
    let err = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id)
        .expect_err("opening a future format_version DB must fail closed");
    assert_eq!(err.code(), "db_schema_version_too_new");
    let msg = err.to_string();
    assert!(msg.contains("db_schema_version_too_new"), "{msg}");
    assert!(msg.contains("actual=99"), "{msg}");
    assert!(
        msg.contains(&format!("expected={CURRENT_FORMAT_VERSION}")),
        "{msg}"
    );

    let bytes_after = fs::read(&db_path).unwrap();
    assert_eq!(
        bytes_before, bytes_after,
        "downgrade refusal must perform ZERO writes to the database file"
    );
}

#[test]
fn scenario_3_incomplete_schema_and_identity_mismatch_fail_closed_with_zero_writes() {
    let dir = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // 3a. Missing required table (`nuke_tasks`) fails closed with exact tags and zero writes.
    let missing_tbl = dir.path().join("missing-table.sqlite3");
    drop(VeloIntentDatabase::open(&missing_tbl, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&missing_tbl).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
        conn.execute_batch("DROP TABLE nuke_tasks;").unwrap();
    }
    let bytes_before = fs::read(&missing_tbl).unwrap();
    let err = VeloIntentDatabase::open(&missing_tbl, Environment::Testnet, account_id)
        .expect_err("DB missing nuke_tasks must fail closed");
    assert_eq!(err.code(), "db_schema_incomplete");
    let msg = err.to_string();
    assert!(msg.contains("reason=missing_table"), "{msg}");
    assert!(msg.contains("table=nuke_tasks"), "{msg}");
    assert_eq!(fs::read(&missing_tbl).unwrap(), bytes_before);

    // 3b. Missing required column (`account_risk_settings.paused`) fails closed with zero writes.
    let missing_col = dir.path().join("missing-column.sqlite3");
    drop(VeloIntentDatabase::open(&missing_col, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&missing_col).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
        conn.execute_batch("ALTER TABLE account_risk_settings RENAME COLUMN paused TO paused_old;")
            .unwrap();
    }
    let bytes_before = fs::read(&missing_col).unwrap();
    let err = VeloIntentDatabase::open(&missing_col, Environment::Testnet, account_id)
        .expect_err("DB missing account_risk_settings.paused must fail closed");
    assert_eq!(err.code(), "db_schema_incomplete");
    let msg = err.to_string();
    assert!(msg.contains("reason=missing_column"), "{msg}");
    assert!(msg.contains("column=account_risk_settings.paused"), "{msg}");
    assert_eq!(fs::read(&missing_col).unwrap(), bytes_before);

    // 3c. Identity mismatch (environment / account) fails closed ONLY after schema checks.
    let id_path = dir.path().join("identity.sqlite3");
    drop(VeloIntentDatabase::open(&id_path, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&id_path).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
    }
    let bytes_before = fs::read(&id_path).unwrap();
    let env_err = VeloIntentDatabase::open(&id_path, Environment::Mainnet, account_id)
        .expect_err("environment mismatch must fail closed");
    assert_eq!(env_err.code(), "db_identity_mismatch");
    assert!(env_err.to_string().contains("reason=environment_mismatch"));
    assert_eq!(fs::read(&id_path).unwrap(), bytes_before);

    let acc_err = VeloIntentDatabase::open(
        &id_path,
        Environment::Testnet,
        AccountId::from("HYPERLIQUID-999"),
    )
    .expect_err("account mismatch must fail closed");
    assert_eq!(acc_err.code(), "db_identity_mismatch");
    assert!(acc_err.to_string().contains("reason=account_mismatch"));
    assert_eq!(fs::read(&id_path).unwrap(), bytes_before);
}

#[test]
fn legacy_v3_with_smart_order_parents_remains_unsupported() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("legacy-v3.sqlite3");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(include_str!("fixtures/p0_2_legacy_v2.sql"))
        .unwrap();
    // Historical v3 migration and its ledger entry, before db_meta.format_version.
    conn.execute_batch("CREATE TABLE IF NOT EXISTS smart_order_parents (
    parent_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    side TEXT NOT NULL,
    reduce_only INTEGER NOT NULL,
    status TEXT NOT NULL,
    total_qty TEXT NOT NULL,
    filled_qty TEXT NOT NULL,
    remaining_qty TEXT NOT NULL,
    price_bound TEXT,
    deadline_ms INTEGER,
    owner_epoch INTEGER NOT NULL,
    run_epoch INTEGER NOT NULL,
    seed INTEGER NOT NULL,
    state_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_smart_order_parents_account_status_updated
    ON smart_order_parents (account_id, status, updated_at_ms);
INSERT INTO schema_migrations VALUES (3, '46cb07c2c6d8939259e9306c7bcd7184cbc3b0474f83e49769ca123a04e0c28e', 1700000000000);").unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    let err = VeloIntentDatabase::open(
        &path,
        Environment::Testnet,
        AccountId::from("HYPERLIQUID-001"),
    )
    .unwrap_err();
    assert_eq!(err.code(), "db_schema_version_unsupported");
    assert!(err.to_string().contains("reason=legacy_schema"));
    assert!(err.to_string().contains("actual=3"));
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn scenario_4_corrupt_db_and_legacy_v2_refusal_with_zero_writes() {
    let dir = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // 4a. Truncated / corrupt SQLite file fails closed on integrity check with zero writes.
    let corrupt_path = dir.path().join("corrupt.sqlite3");
    let garbage = b"SQLite format 3\0CORRUPTED-TRUNCATED-HEADER-BYTES-1234567890";
    fs::write(&corrupt_path, garbage).unwrap();
    let err = VeloIntentDatabase::open(&corrupt_path, Environment::Testnet, account_id)
        .expect_err("corrupt SQLite file must fail integrity check");
    assert_eq!(err.code(), "db_integrity_check_failed");
    assert!(err.to_string().contains("reason=integrity_check_failed"));
    assert_eq!(fs::read(&corrupt_path).unwrap(), garbage);

    // 4b. Legacy v2 DB fails closed with `db_schema_version_unsupported` and ZERO byte mutation.
    let v2_path = dir.path().join("legacy-v2.sqlite3");
    {
        let conn = Connection::open(&v2_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE db_meta (id INTEGER PRIMARY KEY CHECK (id = 1), owner_epoch INTEGER NOT NULL DEFAULT 1, restored_requires_reconcile INTEGER NOT NULL DEFAULT 0);
             INSERT INTO db_meta (id, owner_epoch, restored_requires_reconcile) VALUES (1, 1, 0);
             CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL);
             INSERT INTO schema_migrations (version, checksum, applied_at_ms) VALUES (1, 'v1', 1000), (2, 'v2', 2000);",
        )
        .unwrap();
    }
    let v2_bytes_before = fs::read(&v2_path).unwrap();
    let v2_err = VeloIntentDatabase::open(&v2_path, Environment::Testnet, account_id)
        .expect_err("legacy v2 DB must fail closed");
    assert_eq!(v2_err.code(), "db_schema_version_unsupported");
    let msg = v2_err.to_string();
    assert!(msg.contains("reason=legacy_schema"), "{msg}");
    assert!(msg.contains("actual=2"), "{msg}");
    assert!(
        msg.contains(&format!("expected={CURRENT_FORMAT_VERSION}")),
        "{msg}"
    );
    assert_eq!(fs::read(&v2_path).unwrap(), v2_bytes_before);
}

#[test]
fn scenario_5_online_backup_under_active_writes_and_failed_backup_preserves_existing() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("active.sqlite3");
    let backup_path = dir.path().join("backups").join("snapshot.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");

    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();

    // Commit sentinel orders before starting concurrent writes + online backup.
    for i in 0..25 {
        db.add_order(
            &sample_limit_order(&format!("VELO-PRE-BACKUP-{i:03}")),
            None,
        )
        .unwrap();
    }

    let writer_db = db.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let writer_stop = Arc::clone(&stop);
    let writer = thread::spawn(move || {
        for i in 0..200 {
            if writer_stop.load(Ordering::Acquire) {
                break;
            }
            writer_db
                .add_order(
                    &sample_limit_order(&format!("VELO-CONCURRENT-{i:04}")),
                    None,
                )
                .unwrap();
            if i % 10 == 0 {
                thread::sleep(Duration::from_millis(1));
            }
        }
    });

    // Run online backup concurrently while active writes are flowing.
    let receipt = db.backup_to(&backup_path).unwrap();
    stop.store(true, Ordering::Release);
    writer.join().unwrap();

    assert_eq!(receipt.backup_path, backup_path);
    assert_eq!(receipt.schema_version, CURRENT_SCHEMA_VERSION);
    assert!(receipt.bytes > 0);
    assert_clean_non_wal_sqlite_file(&backup_path);
    assert_eq!(
        db.health_snapshot().last_backup_ms,
        Some(receipt.created_at_ms)
    );

    // Verify all 25 pre-backup sentinel rows are present in the backup snapshot.
    let snap_db = VeloIntentDatabase::open(&backup_path, Environment::Testnet, account_id).unwrap();
    let snap_intents = snap_db.list_order_intents().unwrap();
    assert!(
        snap_intents.len() >= 25,
        "expected at least 25 committed intents in snapshot, got {}",
        snap_intents.len()
    );
    for i in 0..25 {
        let expected_cid = ClientOrderId::from(format!("VELO-PRE-BACKUP-{i:03}").as_str());
        assert!(
            snap_intents
                .iter()
                .any(|r| r.client_order_id == expected_cid),
            "missing sentinel intent {expected_cid} in online backup"
        );
    }
    drop(snap_db);

    // Trigger a failing backup targeting the SAME valid `backup_path` and assert the prior valid
    // backup remains byte-for-byte untouched with zero leftover temp files.
    let valid_bytes_before = fs::read(&backup_path).unwrap();
    let fail_err = db
        .backup_to_with_hook_for_test(&backup_path, |_tmp| {
            Err("simulated post-copy verification failure".into())
        })
        .expect_err("injected backup failure must return error");
    assert_eq!(fail_err.code(), "db_backup_failed");
    assert_eq!(
        fs::read(&backup_path).unwrap(),
        valid_bytes_before,
        "failed backup must leave existing valid backup file untouched"
    );
    let leftover_tmps: Vec<String> = fs::read_dir(backup_path.parent().unwrap())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "failed backup must clean up temp files, found: {leftover_tmps:?}"
    );
}

#[test]
fn scenario_6_restore_increments_epoch_cleans_wal_and_gates_opening_orders() {
    let dir = TempDir::new().unwrap();
    let target_path = dir.path().join("live-target.sqlite3");
    let backup_path = dir.path().join("good-backup.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");

    // 1. Seed live DB at owner_epoch=1, take online backup, then write post-backup order.
    let db = VeloIntentDatabase::open(&target_path, Environment::Testnet, account_id).unwrap();
    assert_eq!(db.owner_epoch(), 1);
    db.add_order(&sample_limit_order("VELO-BEFORE-BACKUP"), None)
        .unwrap();
    db.backup_to(&backup_path).unwrap();
    db.add_order(&sample_limit_order("VELO-AFTER-BACKUP"), None)
        .unwrap();
    db.flush_writes().unwrap();
    drop(db);

    // Simulate active/stale -wal, -shm, and -journal sidecars sitting alongside target_path.
    let wal_path = PathBuf::from(format!("{}-wal", target_path.display()));
    let shm_path = PathBuf::from(format!("{}-shm", target_path.display()));
    let journal_path = PathBuf::from(format!("{}-journal", target_path.display()));
    fs::write(&wal_path, b"stale-wal-bytes-sentinel").unwrap();
    fs::write(&shm_path, b"stale-shm-bytes-sentinel").unwrap();
    fs::write(&journal_path, b"stale-rollback-journal-bytes-sentinel").unwrap();

    // 2. Corrupt backup restore must fail closed without damaging target_path or its sidecars.
    let corrupt_backup = dir.path().join("corrupt-backup.sqlite3");
    fs::write(&corrupt_backup, b"not-a-valid-sqlite-backup-file").unwrap();
    let target_bytes_before = fs::read(&target_path).unwrap();
    let err = VeloIntentDatabase::restore_from_backup(&corrupt_backup, &target_path)
        .expect_err("corrupt backup restore must fail closed");
    assert_eq!(err.code(), "db_restore_failed");
    assert_eq!(fs::read(&target_path).unwrap(), target_bytes_before);
    assert!(wal_path.exists());
    assert!(shm_path.exists());
    assert!(journal_path.exists());

    // 3. Valid restore increments owner_epoch strictly, sets restored_requires_reconcile=1,
    //    and removes stale -wal / -shm / -journal sidecars.
    let receipt = VeloIntentDatabase::restore_from_backup(&backup_path, &target_path).unwrap();
    assert_eq!(receipt.previous_owner_epoch, 1);
    assert_eq!(receipt.new_owner_epoch, 2);
    assert!(receipt.restored_requires_reconcile);
    assert!(!wal_path.exists(), "stale -wal must be removed on restore");
    assert!(!shm_path.exists(), "stale -shm must be removed on restore");
    assert!(
        !journal_path.exists(),
        "stale -journal must be removed on restore"
    );

    // 4. Reopen restored DB and verify Startup Reconcile Gating on RiskAdmissionGate.
    let restored_db =
        VeloIntentDatabase::open(&target_path, Environment::Testnet, account_id).unwrap();
    assert_eq!(restored_db.owner_epoch(), 2);
    assert!(restored_db.restored_requires_reconcile());
    let intents = restored_db.list_order_intents().unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(
        intents[0].client_order_id,
        ClientOrderId::from("VELO-BEFORE-BACKUP")
    );

    let risk_gate =
        RiskAdmissionGate::with_store(std::sync::Arc::new(restored_db.clone())).unwrap();
    assert_eq!(risk_gate.owner_epoch(), 2);
    assert!(risk_gate.restored_reconcile_required());

    let opening_gate = OrderGate::new(OrderDenial::RiskPaused);
    risk_gate.register_opening_gate(velod::engine_adapters::VenueOpeningGate::into_arc(
        opening_gate.clone(),
    ));
    assert!(
        !opening_gate.state().ready,
        "opening gate must remain closed while restored_requires_reconcile is true"
    );

    let cache = nautilus_common::cache::Cache::default();
    let opening_proposal = ProposedRiskOrder {
        client_order_id: ClientOrderId::from("VELO-OPEN-BLOCKED"),
        instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        reduce_only: false,
        notional: Some(Decimal::from(100)),
    };
    let blocked_err = risk_gate
        .admit(&cache, std::slice::from_ref(&opening_proposal))
        .expect_err("opening orders must be blocked while restored_requires_reconcile is true");
    assert_eq!(blocked_err.code, "reconciliation_required");

    // `reduce_only` orders remain allowed so operators/strategies can reduce risk.
    let reduce_proposal = ProposedRiskOrder {
        client_order_id: ClientOrderId::from("VELO-REDUCE-OK"),
        instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        reduce_only: true,
        notional: Some(Decimal::from(100)),
    };
    risk_gate
        .admit(&cache, &[reduce_proposal])
        .expect("reduce_only orders must stay permitted during post-restore reconciliation");

    // Calling `resume` (`set_paused(false)`) must fail closed and NOT bypass post-restore reconcile block.
    let resume_err = risk_gate
        .set_paused(false, None)
        .expect_err("resume must fail closed while restored_requires_reconcile is true");
    assert_eq!(resume_err.code, "reconciliation_required");
    assert!(!opening_gate.state().ready);
    assert!(
        risk_gate
            .admit(&cache, std::slice::from_ref(&opening_proposal))
            .is_err()
    );

    // 5. Completing startup reconciliation clears the flag both in-memory and durably on disk.
    risk_gate.complete_restored_reconcile().unwrap();
    assert!(!risk_gate.restored_reconcile_required());
    assert!(!restored_db.restored_requires_reconcile());
    assert!(!restored_db.health_snapshot().restored_requires_reconcile);
    assert!(opening_gate.state().ready);
    risk_gate
        .admit(&cache, &[opening_proposal])
        .expect("opening orders must be admitted after reconciliation clears latch");
    drop(risk_gate);
    drop(restored_db);

    // Reopen confirms cleared latch persisted durably, and a second restore bumps epoch 2 -> 3.
    let reopened =
        VeloIntentDatabase::open(&target_path, Environment::Testnet, account_id).unwrap();
    assert_eq!(reopened.owner_epoch(), 2);
    assert!(!reopened.restored_requires_reconcile());
    drop(reopened);

    let receipt2 = VeloIntentDatabase::restore_from_backup(&backup_path, &target_path).unwrap();
    assert_eq!(receipt2.previous_owner_epoch, 2);
    assert_eq!(receipt2.new_owner_epoch, 3);
    assert!(receipt2.restored_requires_reconcile);
}

#[tokio::test(flavor = "current_thread")]
async fn scenario_7_health_visibility_and_cli_hygiene() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state").join("velo-testnet.sqlite3");
    let backup_path = dir.path().join("backups").join("manual.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    fs::create_dir_all(db_path.parent().unwrap()).unwrap();

    // Seed DB, take backup, restore to get owner_epoch=2 & restored_requires_reconcile=true,
    // then take a post-restore backup so `last_backup_ms` is populated too.
    let db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    let _ = db.backup_to(&backup_path).unwrap();
    drop(db);
    let _ = VeloIntentDatabase::restore_from_backup(&backup_path, &db_path).unwrap();
    let live_db = VeloIntentDatabase::open(&db_path, Environment::Testnet, account_id).unwrap();
    let backup_receipt = live_db.backup_to(&backup_path).unwrap();
    let live_health = live_db.health_snapshot();
    assert_eq!(live_health.schema_version, CURRENT_SCHEMA_VERSION);
    assert_eq!(live_health.owner_epoch, 2);
    assert!(live_health.restored_requires_reconcile);
    assert_eq!(
        live_health.last_backup_ms,
        Some(backup_receipt.created_at_ms)
    );

    // 7a. `velo status --environment testnet` surfaces DB health via DaemonInfo IPC.
    let ns = next_namespace("status-health");
    let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
    let mut listener = LocalListener::bind(&endpoint).unwrap();
    let served_health = live_health.clone();
    let server = tokio::spawn(async move {
        let mut served_daemon_info = false;
        let mut served_query_status = false;
        while !served_daemon_info || !served_query_status {
            let mut stream = timeout(Duration::from_secs(10), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let req: IpcRequest = timeout(Duration::from_secs(5), read_frame(&mut stream))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match req {
                IpcRequest::Control(ControlRequest::DaemonInfo) => {
                    let reply = Reply::DaemonInfo {
                        info: DaemonInfo {
                            pid: std::process::id(),
                            environment: Environment::Testnet,
                            execute_enabled: true,
                            offline: false,
                            book_feed: "l2Book".into(),
                            log_path: None,
                            max_order_notional: None,
                            max_market_exposure: None,
                            max_account_exposure: None,
                            max_adverse_price_bps: None,
                            max_spread_bps: None,
                            max_order_submit_rate: Some("100/00:00:01".into()),
                            max_order_modify_rate: Some("100/00:00:01".into()),
                            ws_action_inflight: Some(24),
                            db_health: Some(served_health.clone()),
                        },
                    };
                    write_frame(&mut stream, &reply).await.unwrap();
                    served_daemon_info = true;
                }
                IpcRequest::Command(cmd_req)
                | IpcRequest::GuardedCommand(velo_command::protocol::GuardedCommandRequest {
                    guarded_command: cmd_req,
                    ..
                }) => {
                    assert_eq!(cmd_req.expression, "query status");
                    let compiled = velo_command::dsl::compile("query status").unwrap();
                    let status_exchange = ExchangeResult::RecoveryStatus(RecoveryStatus {
                        state: RecoveryState::WaitingForReconciliation,
                        pending_count: 0,
                        native_unconfirmed_count: 0,
                        orphan_open_order_count: 0,
                        account_configured: true,
                        execution_connected: true,
                        last_error: None,
                        db: Some(served_health.clone()),
                        nuke_task: None,
                    });
                    let wire_json = serde_json::to_value(&status_exchange).unwrap();
                    assert_eq!(wire_json["kind"], "recovery_status");
                    assert_eq!(
                        wire_json["data"]["db"]["schema_version"],
                        CURRENT_SCHEMA_VERSION
                    );
                    assert_eq!(wire_json["data"]["db"]["owner_epoch"], 2);
                    let reply = Reply::CommandResult {
                        simulated: false,
                        result: velo_command::protocol::CommandResult {
                            command: compiled,
                            limit: None,
                            quote: None,
                            market_estimate: None,
                            exchange: Some(status_exchange),
                        },
                    };
                    write_frame(&mut stream, &reply).await.unwrap();
                    served_query_status = true;
                }
                other => panic!("unexpected IPC request: {other:?}"),
            }
        }
    });

    let data_dir_path = dir.path().to_path_buf();
    let ns_status = ns.clone();
    let status_out = tokio::task::spawn_blocking(move || {
        Command::new(velo_bin())
            .env("VELO_IPC_NAMESPACE", &ns_status)
            .env("VELO_DATA_DIR", &data_dir_path)
            .args(["status", "--environment", "testnet"])
            .stdin(Stdio::null())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        status_out.status.success(),
        "velo status failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&status_out.stdout),
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_text = String::from_utf8_lossy(&status_out.stdout);
    let expected_schema_tag = format!("v{CURRENT_SCHEMA_VERSION}/v{CURRENT_SCHEMA_VERSION}");
    assert!(status_text.contains(&expected_schema_tag), "{status_text}");
    assert!(status_text.contains("DB Owner Epoch"), "{status_text}");
    assert!(status_text.contains("DB Integrity"), "{status_text}");
    assert!(status_text.contains("DB Writable"), "{status_text}");
    assert!(
        status_text.contains("DB Restored Reconcile"),
        "{status_text}"
    );
    assert!(
        status_text.contains(&backup_receipt.created_at_ms.to_string()),
        "{status_text}"
    );

    // 7b. `velo --environment testnet query status` renders RecoveryStatus fields + DB health.
    let data_dir_path = dir.path().to_path_buf();
    let ns_query = ns.clone();
    let query_out = tokio::task::spawn_blocking(move || {
        Command::new(velo_bin())
            .env("VELO_IPC_NAMESPACE", &ns_query)
            .env("VELO_DATA_DIR", &data_dir_path)
            .args(["--environment", "testnet", "query", "status"])
            .stdin(Stdio::null())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        query_out.status.success(),
        "velo query status failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&query_out.stdout),
        String::from_utf8_lossy(&query_out.stderr)
    );
    let query_text = String::from_utf8_lossy(&query_out.stdout);
    assert!(
        query_text.contains("Waiting for reconciliation"),
        "{query_text}"
    );
    assert!(query_text.contains("Account Configured"), "{query_text}");
    assert!(query_text.contains("Execution Connected"), "{query_text}");
    assert!(query_text.contains(&expected_schema_tag), "{query_text}");
    assert!(query_text.contains("DB Owner Epoch"), "{query_text}");

    server.await.unwrap();
    drop(live_db);

    // 7b-2. In-memory paper LiveNodeHost reports `db_health() == None` and
    // `recovery_status().db == None` (omitting `"db"` on the wire).
    {
        let registry = velo_venues::VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let paper_host = velod::live_host::LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-STEP03-PAPER"),
            venue,
            nautilus_model::types::Money::from("100000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(paper_host.ctx.db_health(), None);
        let paper_status = paper_host.ctx.recovery_status();
        assert_eq!(paper_status.db, None);
        let wire = serde_json::to_value(ExchangeResult::RecoveryStatus(paper_status)).unwrap();
        assert_eq!(wire["kind"], "recovery_status");
        assert!(wire["data"].get("db").is_none());
        assert_eq!(paper_host.ctx.owner_epoch(), 1);
    }

    // 7c. CLI hygiene: `velo --help` has NO `db` subcommand; `velod --help` has ZERO new flags.
    let velo_help = Command::new(velo_bin())
        .arg("--help")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(velo_help.status.success());
    let velo_help_text = String::from_utf8_lossy(&velo_help.stdout);
    assert!(
        !velo_help_text.contains("velo db"),
        "velo --help must NOT expose a `velo db` subcommand:\n{velo_help_text}"
    );
    assert!(velo_help_text.contains("velo start"), "{velo_help_text}");
    assert!(velo_help_text.contains("velo stop"), "{velo_help_text}");
    assert!(velo_help_text.contains("velo status"), "{velo_help_text}");

    let velod_help = Command::new(velod_bin())
        .arg("--help")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(velod_help.status.success());
    let velod_help_text = String::from_utf8_lossy(&velod_help.stdout);
    assert_velod_help_flags(&velod_help_text);
}

fn velod_long_option(line: &str) -> Option<&str> {
    // Clap reserves four columns for "-x, " after the two-space indent.
    // Keep the remaining indentation so wrapped help cannot become a declaration.
    let declaration = line.strip_prefix("      ").or_else(|| {
        let (short, long) = line.strip_prefix("  -")?.split_once(", ")?;
        (short.chars().count() == 1).then_some(long)
    })?;
    let flag = declaration.split([' ', '=']).next()?;
    flag.starts_with("--").then_some(flag)
}

fn assert_velod_help_flags(velod_help_text: &str) {
    let allowed_flags = [
        "--environment",
        "--offline",
        "--ws-action-inflight",
        "--max-order-submit-rate",
        "--max-order-modify-rate",
        "--book-feed",
        "--max-order-notional",
        "--max-market-exposure",
        "--max-account-exposure",
        "--max-adverse-price-bps",
        "--max-spread-bps",
        "--clear-risk-limits",
        "--shutdown-on-stdin-eof",
        "--help",
        "--version",
    ];
    assert!(
        !velod_help_text.contains("--execute"),
        "velod --help must NOT expose removed --execute flag:\n{velod_help_text}"
    );
    let flags: Vec<_> = velod_help_text
        .lines()
        .filter_map(velod_long_option)
        .collect();
    for flag in &flags {
        assert!(
            allowed_flags.contains(flag),
            "unexpected new CLI flag {flag:?} in velod --help:\n{velod_help_text}"
        );
    }
    assert!(
        flags.contains(&"--offline") && flags.contains(&"--help"),
        "expected long and short-aliased options in velod --help:\n{velod_help_text}"
    );
}

#[test]
fn velod_help_ignores_inline_and_wrapped_examples() {
    assert_velod_help_flags(
        "Options:
      --offline  See velo start --connect
          --another-option is mentioned here.
  -h, --help
          -x, --example is also part of the description.",
    );
}

#[test]
#[should_panic(expected = "unexpected new CLI flag \"--connect\"")]
fn velod_help_rejects_declared_connect() {
    assert_velod_help_flags("Options:\n      --offline\n      --connect\n  -h, --help");
}

#[test]
#[should_panic(expected = "unexpected new CLI flag \"--unexpected\"")]
fn velod_help_rejects_unexpected_long_option_with_short_alias() {
    assert_velod_help_flags("Options:\n      --offline\n  -x, --unexpected <VALUE>\n  -h, --help");
}

#[test]
fn scenario_8_crashed_wal_v1_without_shm_recovers_migrates_and_backs_up_cleanly() {
    let data_dir = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let ns = next_namespace("crashed-wal");
    let account_id = AccountId::from("HYPERLIQUID-001");

    // 1. Create a live WAL-mode v1 database with `wal_autocheckpoint = 0` so newly committed rows
    //    reside strictly in `-wal` (not checkpointed to the main DB file yet).
    let live_src = scratch.path().join("live-v1.sqlite3");
    let live_wal = PathBuf::from(format!("{}-wal", live_src.display()));
    let wal_order = sample_limit_order("VELO-CRASHED-WAL-ORDER-1");
    let crashed_path = intent_db_path_in(data_dir.path(), Environment::Testnet, Some(&ns)).unwrap();
    let crashed_wal = PathBuf::from(format!("{}-wal", crashed_path.display()));
    let crashed_shm = PathBuf::from(format!("{}-shm", crashed_path.display()));
    fs::create_dir_all(crashed_path.parent().unwrap()).unwrap();

    {
        let conn = Connection::open(&live_src).unwrap();
        let mode: String = conn
            .pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))
            .unwrap();
        assert!(mode.eq_ignore_ascii_case("wal"));
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute_batch(LEGACY_V1_DDL).unwrap();
        // Checkpoint only the empty v1 schema so subsequent inserts exist exclusively in `-wal`.
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));

        let cid = wal_order.client_order_id();
        let cloid = deterministic_cloid_hex(cid);
        let order_json = serde_json::to_string(&wal_order).unwrap();
        conn.execute(
            "INSERT INTO order_intents (
                account_id, client_order_id, cloid, instrument_id, side, qty, price,
                order_type, reduce_only, client_id, order_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                account_id.as_str(),
                cid.as_str(),
                cloid,
                "BTC-USD-PERP.HYPERLIQUID",
                "BUY",
                "0.2500",
                Some("65000.0"),
                "LIMIT",
                0i64,
                Some("HYPERLIQUID"),
                order_json,
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO account_risk_settings (account_id, max_order_notional, max_market_exposure, paused)
             VALUES (?1, ?2, ?3, ?4)",
            params![account_id.as_str(), "3333", "9999", 1i64],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO native_order_attempts (account_id, instrument_id, intent, created_at_ms)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                account_id.as_str(),
                "BTC-USD-PERP.HYPERLIQUID",
                "twap buy 0.75 15m",
                1_700_000_000_555i64,
            ],
        )
        .unwrap();

        let wal_len = fs::metadata(&live_wal)
            .expect("live WAL must exist after uncommitted-checkpoint writes")
            .len();
        assert!(
            wal_len > 0,
            "expected non-empty -wal file before crash copy"
        );

        // Snapshot (db + non-empty -wal) WITHOUT `-shm` while connection is still open,
        // faithfully reproducing a power-loss / SIGKILL crash in WAL mode.
        fs::copy(&live_src, &crashed_path).unwrap();
        fs::copy(&live_wal, &crashed_wal).unwrap();
    }
    assert!(fs::metadata(&crashed_wal).unwrap().len() > 0);
    assert!(!crashed_shm.exists());

    // 2. Also verify a crashed WAL v99 DB (v99 committed only in `-wal`, no `-shm`) fails closed
    //    with `db_schema_version_too_new` while leaving BOTH live `db` and `-wal` untouched!
    let v99_src = scratch.path().join("live-v99.sqlite3");
    let v99_wal = PathBuf::from(format!("{}-wal", v99_src.display()));
    let crashed_v99 = scratch.path().join("crashed-v99.sqlite3");
    let crashed_v99_wal = PathBuf::from(format!("{}-wal", crashed_v99.display()));
    {
        drop(VeloIntentDatabase::open(&v99_src, Environment::Testnet, account_id).unwrap());
        let conn = Connection::open(&v99_src).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute("UPDATE db_meta SET format_version = 99 WHERE id = 1", [])
            .unwrap();
        assert!(fs::metadata(&v99_wal).unwrap().len() > 0);
        fs::copy(&v99_src, &crashed_v99).unwrap();
        fs::copy(&v99_wal, &crashed_v99_wal).unwrap();
    }
    let v99_db_bytes = fs::read(&crashed_v99).unwrap();
    let v99_wal_bytes = fs::read(&crashed_v99_wal).unwrap();
    let v99_err = VeloIntentDatabase::open(&crashed_v99, Environment::Testnet, account_id)
        .expect_err("crashed WAL v99 DB must fail closed");
    assert_eq!(v99_err.code(), "db_schema_version_too_new");
    assert_eq!(fs::read(&crashed_v99).unwrap(), v99_db_bytes);
    assert_eq!(fs::read(&crashed_v99_wal).unwrap(), v99_wal_bytes);

    // 3. Crashed legacy v1 WAL DB (no `-shm`, non-empty `-wal`) MUST fail closed with
    //    `db_schema_version_unsupported` (`reason=legacy_schema`, `actual=1`) while leaving
    //    BOTH `crashed_path` and `crashed_wal` 100% byte-identical!
    let v1_db_bytes = fs::read(&crashed_path).unwrap();
    let v1_wal_bytes = fs::read(&crashed_wal).unwrap();
    let v1_err = VeloIntentDatabase::open(&crashed_path, Environment::Testnet, account_id)
        .expect_err("crashed WAL legacy v1 DB must fail closed");
    assert_eq!(v1_err.code(), "db_schema_version_unsupported");
    assert!(v1_err.to_string().contains("reason=legacy_schema"));
    assert!(v1_err.to_string().contains("actual=1"));
    assert_eq!(fs::read(&crashed_path).unwrap(), v1_db_bytes);
    assert_eq!(fs::read(&crashed_wal).unwrap(), v1_wal_bytes);
    assert!(!crashed_shm.exists());
}

/// Captures a genuine DELETE-mode SQLite database at committed `(owner_epoch = 10,
/// restored_requires_reconcile = 0)` paired with a real hot rollback `-journal` from an
/// uncommitted write transaction (whose dirty pages have spilled into the main file).
fn capture_real_hot_journal_db(scratch: &Path, account_id: AccountId, dest_db: &Path) -> PathBuf {
    let live_src = scratch.join(format!("hot-journal-src-{}.sqlite3", next_namespace("hj")));
    let live_journal = PathBuf::from(format!("{}-journal", live_src.display()));
    let dest_journal = PathBuf::from(format!("{}-journal", dest_db.display()));

    // Initialize clean v2 schema and set committed (owner_epoch = 10, restored_requires_reconcile = 0).
    drop(VeloIntentDatabase::open(&live_src, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&live_src).unwrap();
        let mode: String = conn
            .pragma_update_and_check(None, "journal_mode", "DELETE", |r| r.get(0))
            .unwrap();
        assert!(mode.eq_ignore_ascii_case("delete"));
        conn.pragma_update(None, "synchronous", "FULL").unwrap();
        conn.execute(
            "UPDATE db_meta SET owner_epoch = 10, restored_requires_reconcile = 0, last_backup_ms = NULL WHERE id = 1",
            [],
        )
        .unwrap();
    }

    // Open an uncommitted write transaction with tiny cache so SQLite spills pre-image pages
    // into `-journal` and dirty pages into the main DB file, then snapshot (db + -journal).
    {
        let conn = Connection::open(&live_src).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
        conn.pragma_update(None, "synchronous", "FULL").unwrap();
        conn.pragma_update(None, "cache_size", 1).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        conn.execute(
            "UPDATE db_meta SET owner_epoch = 10, restored_requires_reconcile = 0, last_backup_ms = 999999 WHERE id = 1",
            [],
        )
        .unwrap();
        let pad = "X".repeat(2048);
        for i in 0..32 {
            conn.execute(
                "INSERT INTO nuke_tasks (task_id, account_id, state, force_close_all, created_at_ms, updated_at_ms, report_json)
                 VALUES (?1, ?2, 'pending', 0, 1700000000000, 1700000000000, ?3)",
                params![format!("hot-task-{i}"), account_id.as_str(), pad],
            )
            .unwrap();
        }
        let journal_bytes = fs::read(&live_journal)
            .expect("genuine hot rollback journal must exist during spilled uncommitted tx");
        assert!(
            journal_bytes.len() >= 512,
            "expected non-empty hot rollback journal, got {} bytes",
            journal_bytes.len()
        );
        // SQLite rollback journal magic header bytes.
        assert_eq!(
            &journal_bytes[..8],
            &[0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7],
            "captured -journal must be a genuine SQLite rollback journal"
        );

        fs::copy(&live_src, dest_db).unwrap();
        fs::copy(&live_journal, &dest_journal).unwrap();
    }

    dest_journal
}

#[test]
fn scenario_9_real_hot_rollback_journal_restore_preserves_epoch_floor_and_crash_boundary() {
    let scratch = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // Create a clean backup at owner_epoch = 1.
    let backup_src = scratch.path().join("backup-src.sqlite3");
    let backup_path = scratch.path().join("epoch1-backup.sqlite3");
    {
        let db = VeloIntentDatabase::open(&backup_src, Environment::Testnet, account_id).unwrap();
        assert_eq!(db.owner_epoch(), 1);
        db.backup_to(&backup_path).unwrap();
    }

    // Verify our captured hot journal genuinely requires rollback (read-only open fails,
    // read-write open rolls back cleanly to committed epoch 10).
    let probe_db = scratch.path().join("probe.sqlite3");
    let _probe_journal = capture_real_hot_journal_db(scratch.path(), account_id, &probe_db);
    {
        let ro_probe = Connection::open_with_flags(
            &probe_db,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        let ro_query: Result<i64, _> =
            ro_probe.query_row("SELECT owner_epoch FROM db_meta WHERE id = 1", [], |r| {
                r.get(0)
            });
        assert!(
            ro_query.is_err(),
            "read-only query on a genuine hot rollback journal should fail with SQLITE_READONLY_ROLLBACK"
        );
    }
    {
        let rw_probe = Connection::open(&probe_db).unwrap();
        let (epoch, restored, last_backup): (i64, i64, Option<i64>) = rw_probe
            .query_row(
                "SELECT owner_epoch, restored_requires_reconcile, last_backup_ms FROM db_meta WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!((epoch, restored, last_backup), (10, 0, None));
    }

    // Sub-case A: Restore epoch-1 backup over genuine hot-journal target at committed epoch 10.
    // Must compute owner_epoch = 11 (NOT 2) and must NOT let the hot journal replay (10, 0).
    let target_a = scratch.path().join("target-a.sqlite3");
    let target_a_journal = capture_real_hot_journal_db(scratch.path(), account_id, &target_a);
    assert!(target_a_journal.exists());

    let receipt = VeloIntentDatabase::restore_from_backup(&backup_path, &target_a).unwrap();
    assert_eq!(receipt.previous_owner_epoch, 10);
    assert_eq!(receipt.new_owner_epoch, 11);
    assert!(receipt.restored_requires_reconcile);
    assert!(
        !target_a_journal.exists(),
        "hot -journal must be gone after restore"
    );
    assert!(!PathBuf::from(format!("{}-wal", target_a.display())).exists());
    assert!(!PathBuf::from(format!("{}-shm", target_a.display())).exists());

    let reopened = VeloIntentDatabase::open(&target_a, Environment::Testnet, account_id).unwrap();
    assert_eq!(reopened.owner_epoch(), 11);
    assert!(reopened.restored_requires_reconcile());
    assert!(reopened.health_snapshot().integrity_ok);
    drop(reopened);

    // Sub-case B: Interruption boundary right AFTER target rename and BEFORE post-publish
    // cleanup. Even if the process crashes at this exact instant, ZERO live sidecars exist next
    // to target_path and reopening immediately yields (owner_epoch=11, restored_requires_reconcile=1).
    let target_b = scratch.path().join("target-b.sqlite3");
    let target_b_journal = capture_real_hot_journal_db(scratch.path(), account_id, &target_b);
    let target_b_wal = PathBuf::from(format!("{}-wal", target_b.display()));
    let target_b_shm = PathBuf::from(format!("{}-shm", target_b.display()));
    let mut hook_ran = false;

    let receipt_b = VeloIntentDatabase::restore_from_backup_with_after_publish_hook_for_test(
        &backup_path,
        &target_b,
        |published| {
            hook_ran = true;
            assert!(
                !target_b_journal.exists(),
                "live -journal MUST already be evacuated before target publication"
            );
            assert!(
                !target_b_wal.exists(),
                "live -wal MUST already be evacuated before target publication"
            );
            assert!(
                !target_b_shm.exists(),
                "live -shm MUST already be evacuated before target publication"
            );
            let conn = Connection::open(published).unwrap();
            let integrity: String = conn
                .query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))
                .unwrap();
            assert_eq!(integrity, "ok");
            let (epoch, restored): (i64, i64) = conn
                .query_row(
                    "SELECT owner_epoch, restored_requires_reconcile FROM db_meta WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(epoch, 11);
            assert_eq!(restored, 1);
        },
    )
    .unwrap();
    assert!(hook_ran);
    assert_eq!(receipt_b.previous_owner_epoch, 10);
    assert_eq!(receipt_b.new_owner_epoch, 11);
}

#[test]
fn scenario_10_blocked_sidecar_leaves_target_and_backup_destinations_byte_for_byte_untouched() {
    let scratch = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // Prepare a valid epoch-1 backup and a valid epoch-10 target with a live -journal sidecar.
    let src_db_path = scratch.path().join("src.sqlite3");
    let backup_path = scratch.path().join("backup-epoch1.sqlite3");
    {
        let db = VeloIntentDatabase::open(&src_db_path, Environment::Testnet, account_id).unwrap();
        db.backup_to(&backup_path).unwrap();
    }

    let target_path = scratch.path().join("locked-target.sqlite3");
    let target_journal = capture_real_hot_journal_db(scratch.path(), account_id, &target_path);
    let original_target_bytes = fs::read(&target_path).unwrap();
    let original_journal_bytes = fs::read(&target_journal).unwrap();

    // Restore repairs the parent directory permissions. A directory at the
    // lock-file path still blocks lock acquisition before SQLite opens the target.
    let mut lock_path = target_path.as_os_str().to_os_string();
    lock_path.push(".velo.lock");
    fs::create_dir(&lock_path).unwrap();
    let err = VeloIntentDatabase::restore_from_backup(&backup_path, &target_path)
        .expect_err("restore with a blocked lock file must fail closed");
    assert_eq!(err.code(), "db_restore_failed");
    assert!(err.to_string().contains("lock file"), "{err}");
    assert_eq!(fs::read(&target_path).unwrap(), original_target_bytes);
    assert_eq!(fs::read(&target_journal).unwrap(), original_journal_bytes);
    fs::remove_dir(&lock_path).unwrap();

    // Sub-case A: Lock `<target>-journal` without `FILE_SHARE_DELETE` (allowing read-only staging
    // so `read_target_owner_epoch_strict` succeeds, then blocking `EvacuatedSidecars::evacuate`
    // rename/delete!), and also verify full `share_mode(0)` fails closed untouched.
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_SHARE_READ: u32 = 0x1;

        // A1: Allow reads (`FILE_SHARE_READ`) but deny delete/rename -> reaches pre-publish
        // sidecar evacuation and MUST fail closed with `db_restore_failed`, leaving target untouched.
        let no_delete_handle = fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .open(&target_journal)
            .unwrap();
        let err = VeloIntentDatabase::restore_from_backup(&backup_path, &target_path)
            .expect_err("restore with undeletable -journal MUST fail closed at sidecar evacuation");
        assert_eq!(err.code(), "db_restore_failed");
        drop(no_delete_handle);

        assert_eq!(
            fs::read(&target_path).unwrap(),
            original_target_bytes,
            "failed restore MUST leave original target bytes 100% untouched"
        );
        assert_eq!(
            fs::read(&target_journal).unwrap(),
            original_journal_bytes,
            "failed restore MUST roll back / preserve original -journal bytes"
        );

        // A2: Exclusive `share_mode(0)` (even read blocked) -> fails closed at strict target epoch
        // inspection with `db_restore_target_unreadable`, also leaving target 100% untouched.
        let exclusive_handle = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&target_journal)
            .unwrap();
        let err_excl = VeloIntentDatabase::restore_from_backup(&backup_path, &target_path)
            .expect_err("restore with unreadable -journal MUST fail closed");
        assert_eq!(err_excl.code(), "db_restore_target_unreadable");
        drop(exclusive_handle);

        assert_eq!(fs::read(&target_path).unwrap(), original_target_bytes);
        assert_eq!(fs::read(&target_journal).unwrap(), original_journal_bytes);
    }

    // Sub-case B: `backup_to` targeting an existing backup whose `-journal` is locked.
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        let live_db =
            VeloIntentDatabase::open(&src_db_path, Environment::Testnet, account_id).unwrap();
        let dest_backup = scratch.path().join("existing-backup.sqlite3");
        let dest_journal = PathBuf::from(format!("{}-journal", dest_backup.display()));
        live_db.backup_to(&dest_backup).unwrap();
        fs::write(&dest_journal, b"locked-stale-backup-journal").unwrap();
        let original_backup_bytes = fs::read(&dest_backup).unwrap();
        let original_dest_journal_bytes = fs::read(&dest_journal).unwrap();
        let locked_handle = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&dest_journal)
            .unwrap();
        let err = live_db
            .backup_to(&dest_backup)
            .expect_err("backup_to with locked destination -journal MUST fail closed");
        assert_eq!(err.code(), "db_backup_failed");
        drop(locked_handle);

        assert_eq!(
            fs::read(&dest_backup).unwrap(),
            original_backup_bytes,
            "failed backup_to MUST leave existing valid backup bytes 100% untouched"
        );
        assert_eq!(
            fs::read(&dest_journal).unwrap(),
            original_dest_journal_bytes,
            "failed backup_to MUST preserve destination -journal on rollback"
        );
    }
}

#[test]
fn scenario_11_restore_target_epoch_floor_and_i64_max_exhaustion_guards() {
    let scratch = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // Prepare a valid backup at owner_epoch = 3.
    let src_path = scratch.path().join("epoch3-src.sqlite3");
    let backup_epoch3 = scratch.path().join("backup-epoch3.sqlite3");
    drop(VeloIntentDatabase::open(&src_path, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&src_path).unwrap();
        conn.execute("UPDATE db_meta SET owner_epoch = 3 WHERE id = 1", [])
            .unwrap();
    }
    {
        let db = VeloIntentDatabase::open(&src_path, Environment::Testnet, account_id).unwrap();
        assert_eq!(db.owner_epoch(), 3);
        db.backup_to(&backup_epoch3).unwrap();
    }

    // Sub-case A: Missing target -> succeeds cleanly with owner_epoch == backup_epoch + 1 (4).
    let missing_target = scratch.path().join("does-not-exist.sqlite3");
    assert!(!missing_target.exists());
    let missing_receipt =
        VeloIntentDatabase::restore_from_backup(&backup_epoch3, &missing_target).unwrap();
    assert_eq!(missing_receipt.previous_owner_epoch, 3);
    assert_eq!(missing_receipt.new_owner_epoch, 4);
    assert!(missing_receipt.restored_requires_reconcile);
    let opened_missing =
        VeloIntentDatabase::open(&missing_target, Environment::Testnet, account_id).unwrap();
    assert_eq!(opened_missing.owner_epoch(), 4);
    assert!(opened_missing.restored_requires_reconcile());
    drop(opened_missing);

    // Sub-case B: Corrupt/unreadable existing target -> FAILS CLOSED (never guesses epoch 0)
    // and leaves existing target bytes untouched!
    let corrupt_target = scratch.path().join("corrupt-target.sqlite3");
    let garbage = b"NOT A VALID SQLITE DATABASE BYTES";
    fs::write(&corrupt_target, garbage).unwrap();
    let corrupt_err = VeloIntentDatabase::restore_from_backup(&backup_epoch3, &corrupt_target)
        .expect_err("corrupt existing target must fail closed instead of defaulting epoch to 0");
    assert_eq!(corrupt_err.code(), "db_restore_target_unreadable");
    assert_eq!(fs::read(&corrupt_target).unwrap(), garbage);

    // Sub-case C: Target at owner_epoch == i64::MAX -> FAILS CLOSED with db_owner_epoch_exhausted
    // BEFORE replacing target, leaving target bytes 100% untouched!
    let maxed_target = scratch.path().join("maxed-target.sqlite3");
    drop(VeloIntentDatabase::open(&maxed_target, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&maxed_target).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
        conn.execute(
            "UPDATE db_meta SET owner_epoch = ?1 WHERE id = 1",
            params![i64::MAX],
        )
        .unwrap();
    }
    let maxed_target_bytes = fs::read(&maxed_target).unwrap();
    let max_target_err = VeloIntentDatabase::restore_from_backup(&backup_epoch3, &maxed_target)
        .expect_err("target at i64::MAX must reject numeric exhaustion");
    assert_eq!(max_target_err.code(), "db_owner_epoch_exhausted");
    assert_eq!(fs::read(&maxed_target).unwrap(), maxed_target_bytes);

    // Sub-case D: Backup at owner_epoch == i64::MAX against normal epoch-2 target -> FAILS CLOSED
    // with db_owner_epoch_exhausted BEFORE replacing target, leaving target bytes untouched!
    let maxed_backup = scratch.path().join("maxed-backup.sqlite3");
    fs::copy(&maxed_target, &maxed_backup).unwrap();
    let normal_target = scratch.path().join("normal-target.sqlite3");
    drop(VeloIntentDatabase::open(&normal_target, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&normal_target).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
        conn.execute("UPDATE db_meta SET owner_epoch = 2 WHERE id = 1", [])
            .unwrap();
    }
    let normal_target_bytes = fs::read(&normal_target).unwrap();
    let max_backup_err = VeloIntentDatabase::restore_from_backup(&maxed_backup, &normal_target)
        .expect_err("backup at i64::MAX must reject numeric exhaustion");
    assert_eq!(max_backup_err.code(), "db_owner_epoch_exhausted");
    assert_eq!(fs::read(&normal_target).unwrap(), normal_target_bytes);
}

/// Captures a WAL-mode v2 SQLite database where the base `.sqlite3` file holds
/// `(owner_epoch = 10, restored_requires_reconcile = 0)` with zero order/risk rows, while
/// uncheckpointed committed WAL frames in `-wal` (without `-shm`, reproducing a crash snapshot)
/// raise `owner_epoch = 11`, `restored_requires_reconcile = 1`, and add a committed order intent
/// and risk setting.
fn capture_uncheckpointed_wal_v2_db(
    scratch: &Path,
    account_id: AccountId,
    dest_db: &Path,
    wal_order_cid: &str,
    wal_notional: &str,
) -> PathBuf {
    let live_src = scratch.join(format!(
        "uncheckpointed-wal-src-{}.sqlite3",
        next_namespace("wal")
    ));
    let live_wal = PathBuf::from(format!("{}-wal", live_src.display()));
    let dest_wal = PathBuf::from(format!("{}-wal", dest_db.display()));

    // 1. Seed base file at (owner_epoch = 10, restored_requires_reconcile = 0) and checkpoint.
    drop(VeloIntentDatabase::open(&live_src, Environment::Testnet, account_id).unwrap());
    {
        let conn = Connection::open(&live_src).unwrap();
        let mode: String = conn
            .pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))
            .unwrap();
        assert!(mode.eq_ignore_ascii_case("wal"));
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute(
            "UPDATE db_meta SET owner_epoch = 10, restored_requires_reconcile = 0 WHERE id = 1",
            [],
        )
        .unwrap();
        let (busy, log, ckpt): (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(busy, 0);
        assert_eq!(ckpt, log);

        // 2. Commit new state that lives STRICTLY in `-wal` (never checkpointed to main file).
        let wal_order = sample_limit_order(wal_order_cid);
        let cid = wal_order.client_order_id();
        let cloid = deterministic_cloid_hex(cid);
        let order_json = serde_json::to_string(&wal_order).unwrap();
        conn.execute(
            "UPDATE db_meta SET owner_epoch = 11, restored_requires_reconcile = 1 WHERE id = 1",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO order_intents (
                account_id, client_order_id, cloid, instrument_id, side, qty, price,
                order_type, reduce_only, client_id, order_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                account_id.as_str(),
                cid.as_str(),
                cloid,
                "BTC-USD-PERP.HYPERLIQUID",
                "BUY",
                "0.2500",
                Some("65000.0"),
                "LIMIT",
                0i64,
                Some("HYPERLIQUID"),
                order_json,
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO account_risk_settings (account_id, max_order_notional, max_market_exposure, paused)
             VALUES (?1, ?2, ?3, ?4)",
            params![account_id.as_str(), wal_notional, "25000", 1i64],
        )
        .unwrap();

        assert!(
            fs::metadata(&live_wal).unwrap().len() > 0,
            "committed writes must reside in non-empty -wal"
        );
        fs::copy(&live_src, dest_db).unwrap();
        fs::copy(&live_wal, &dest_wal).unwrap();
    }

    // Sanity-check: base file WITHOUT `-wal` really only has (owner_epoch=10, latch=0, 0 intents),
    // proving that discarding `-wal` before publication WOULD silently lose committed WAL state!
    let bare_probe = scratch.join(format!("bare-probe-{}.sqlite3", next_namespace("bare")));
    fs::copy(dest_db, &bare_probe).unwrap();
    {
        let bare_conn = Connection::open(&bare_probe).unwrap();
        let (bare_epoch, bare_latch): (i64, i64) = bare_conn
            .query_row(
                "SELECT owner_epoch, restored_requires_reconcile FROM db_meta WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let bare_orders: i64 = bare_conn
            .query_row("SELECT COUNT(*) FROM order_intents", [], |r| r.get(0))
            .unwrap();
        assert_eq!((bare_epoch, bare_latch, bare_orders), (10, 0, 0));
    }

    dest_wal
}

#[test]
fn scenario_12_pre_publish_interruption_preserves_committed_wal_writes_on_restore_and_backup() {
    let scratch = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // Seed a valid epoch-1 backup source with an older order.
    let src_path = scratch.path().join("src-epoch1.sqlite3");
    let backup_path = scratch.path().join("backup-epoch1.sqlite3");
    {
        let db = VeloIntentDatabase::open(&src_path, Environment::Testnet, account_id).unwrap();
        db.add_order(&sample_limit_order("VELO-BACKUP-OLD-ORDER"), None)
            .unwrap();
        db.backup_to(&backup_path).unwrap();
    }

    // Sub-case A: Pre-publication interruption during `restore_from_backup` (simulating SIGKILL
    // right before the final `staged -> target_path` rename, bypassing `Drop`).
    let restore_target = scratch.path().join("restore-wal-target.sqlite3");
    let restore_target_wal = capture_uncheckpointed_wal_v2_db(
        scratch.path(),
        account_id,
        &restore_target,
        "VELO-WAL-ONLY-ORDER-RESTORE",
        "7777",
    );
    let restore_target_shm = PathBuf::from(format!("{}-shm", restore_target.display()));
    let restore_target_journal = PathBuf::from(format!("{}-journal", restore_target.display()));
    assert!(restore_target_wal.is_file());
    assert!(!restore_target_shm.exists());

    let mut restore_hook_ran = false;
    let restore_err = VeloIntentDatabase::restore_from_backup_with_before_publish_hook_for_test(
        &backup_path,
        &restore_target,
        |target| {
            restore_hook_ran = true;
            // At the exact instant right BEFORE `fs::rename(&staged, target)` (before ANY Drop
            // runs, faithfully modeling SIGKILL), zero sidecars may exist and `target` MUST
            // ALREADY hold 100% of committed WAL writes durably in self-contained DELETE mode!
            assert!(!restore_target_wal.exists());
            assert!(!restore_target_shm.exists());
            assert!(!restore_target_journal.exists());
            assert_clean_non_wal_sqlite_file(target);

            let ro = Connection::open_with_flags(
                target,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .unwrap();
            let (epoch, latch): (i64, i64) = ro
                .query_row(
                    "SELECT owner_epoch, restored_requires_reconcile FROM db_meta WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(epoch, 11, "committed WAL owner_epoch=11 MUST be durable");
            assert_eq!(latch, 1, "committed WAL reconcile latch MUST be durable");
            let cid: String = ro
                .query_row("SELECT client_order_id FROM order_intents", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(cid, "VELO-WAL-ONLY-ORDER-RESTORE");
            let notional: String = ro
                .query_row(
                    "SELECT max_order_notional FROM account_risk_settings WHERE account_id = ?1",
                    params![account_id.as_str()],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(notional, "7777");
            Err("simulated SIGKILL before final restore publish rename".into())
        },
    )
    .expect_err("simulated pre-publish interruption must abort restore before rename");
    assert!(restore_hook_ran);
    assert_eq!(restore_err.code(), "db_restore_failed");

    // Reopening `restore_target` after pre-publish crash recovers 100% of committed WAL state.
    {
        let reopened =
            VeloIntentDatabase::open(&restore_target, Environment::Testnet, account_id).unwrap();
        assert_eq!(reopened.owner_epoch(), 11);
        assert!(reopened.restored_requires_reconcile());
        let intents = reopened.list_order_intents().unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0].client_order_id,
            ClientOrderId::from("VELO-WAL-ONLY-ORDER-RESTORE")
        );
        let risk = reopened.load_risk_settings().unwrap();
        assert!(risk.paused);
        assert_eq!(risk.max_order_notional, Some(Decimal::from(7777)));
        assert_eq!(risk.max_market_exposure, Some(Decimal::from(25_000)));
    }

    // Subsequent clean restore succeeds and strictly advances epoch 11 -> 12.
    let clean_receipt =
        VeloIntentDatabase::restore_from_backup(&backup_path, &restore_target).unwrap();
    assert_eq!(clean_receipt.previous_owner_epoch, 11);
    assert_eq!(clean_receipt.new_owner_epoch, 12);
    assert!(clean_receipt.restored_requires_reconcile);

    // Sub-case B: Pre-publication interruption during `backup_to` overwriting an existing WAL-mode
    // destination with committed uncheckpointed WAL frames (bypassing `Drop`).
    let backup_dest = scratch.path().join("backup-wal-dest.sqlite3");
    let backup_dest_wal = capture_uncheckpointed_wal_v2_db(
        scratch.path(),
        account_id,
        &backup_dest,
        "VELO-WAL-ONLY-ORDER-BACKUP-DEST",
        "8888",
    );
    let backup_dest_shm = PathBuf::from(format!("{}-shm", backup_dest.display()));
    let backup_dest_journal = PathBuf::from(format!("{}-journal", backup_dest.display()));

    let live_src = VeloIntentDatabase::open(&src_path, Environment::Testnet, account_id).unwrap();
    let mut backup_hook_ran = false;
    let backup_err = live_src
        .backup_to_with_before_publish_hook_for_test(&backup_dest, |dest| {
            backup_hook_ran = true;
            assert!(!backup_dest_wal.exists());
            assert!(!backup_dest_shm.exists());
            assert!(!backup_dest_journal.exists());
            assert_clean_non_wal_sqlite_file(dest);

            let ro = Connection::open_with_flags(
                dest,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .unwrap();
            let (epoch, latch): (i64, i64) = ro
                .query_row(
                    "SELECT owner_epoch, restored_requires_reconcile FROM db_meta WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!((epoch, latch), (11, 1));
            let cid: String = ro
                .query_row("SELECT client_order_id FROM order_intents", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(cid, "VELO-WAL-ONLY-ORDER-BACKUP-DEST");
            Err("simulated SIGKILL before final backup publish rename".into())
        })
        .expect_err("simulated pre-publish interruption must abort backup before rename");
    assert!(backup_hook_ran);
    assert_eq!(backup_err.code(), "db_backup_failed");

    // Reopening `backup_dest` after pre-publish crash preserves 100% of committed WAL rows.
    {
        let reopened_dest =
            VeloIntentDatabase::open(&backup_dest, Environment::Testnet, account_id).unwrap();
        assert_eq!(reopened_dest.owner_epoch(), 11);
        assert!(reopened_dest.restored_requires_reconcile());
        let intents = reopened_dest.list_order_intents().unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0].client_order_id,
            ClientOrderId::from("VELO-WAL-ONLY-ORDER-BACKUP-DEST")
        );
        let risk = reopened_dest.load_risk_settings().unwrap();
        assert!(risk.paused);
        assert_eq!(risk.max_order_notional, Some(Decimal::from(8888)));
    }

    // Sub-case C: `backup_to` overwriting non-SQLite garbage bytes with stale sidecars still
    // succeeds cleanly, clears stale sidecars, and produces a valid DELETE-mode backup.
    let garbage_dest = scratch.path().join("garbage-dest.sqlite3");
    let garbage_wal = PathBuf::from(format!("{}-wal", garbage_dest.display()));
    let garbage_shm = PathBuf::from(format!("{}-shm", garbage_dest.display()));
    let garbage_journal = PathBuf::from(format!("{}-journal", garbage_dest.display()));
    fs::write(&garbage_dest, b"not-a-sqlite-header-garbage-bytes").unwrap();
    fs::write(&garbage_wal, b"stale-wal").unwrap();
    fs::write(&garbage_shm, b"stale-shm").unwrap();
    fs::write(&garbage_journal, b"stale-journal").unwrap();
    live_src.backup_to(&garbage_dest).unwrap();
    assert_clean_non_wal_sqlite_file(&garbage_dest);
    assert!(!garbage_wal.exists());
    assert!(!garbage_shm.exists());
    assert!(!garbage_journal.exists());
}

#[test]
fn scenario_13_common_db_ownership_lock_blocks_live_handle_replace_and_concurrent_open() {
    let scratch = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // Prepare a valid source DB + backup snapshot.
    let src_path = scratch.path().join("src-live.sqlite3");
    let backup_path = scratch.path().join("valid-backup.sqlite3");
    let live_src = VeloIntentDatabase::open(&src_path, Environment::Testnet, account_id).unwrap();
    live_src
        .add_order(&sample_limit_order("VELO-LOCK-BACKUP-ORDER"), None)
        .unwrap();
    live_src.backup_to(&backup_path).unwrap();

    // 1. Self-backup (`source_path == dest_path`) MUST be explicitly rejected.
    let self_backup_err = live_src
        .backup_to(&src_path)
        .expect_err("backup_to onto its own live source path must be rejected");
    assert_eq!(self_backup_err.code(), "db_backup_failed");

    // 2. Open a live `VeloIntentDatabase` on `dest_path`:
    //    - Second `VeloIntentDatabase::open(&dest_path)` MUST fail with `db_locked`.
    //    - `restore_from_backup(&backup_path, &dest_path)` MUST fail with `db_locked` (dest untouched).
    //    - `live_src.backup_to(&dest_path)` MUST fail with `db_locked` (dest untouched).
    let dest_path = scratch.path().join("live-dest.sqlite3");
    let live_dest = VeloIntentDatabase::open(&dest_path, Environment::Testnet, account_id).unwrap();
    live_dest
        .add_order(&sample_limit_order("VELO-LIVE-DEST-ORDER"), None)
        .unwrap();
    live_dest.flush_writes().unwrap();

    let double_open_err = VeloIntentDatabase::open(&dest_path, Environment::Testnet, account_id)
        .expect_err("second concurrent VeloIntentDatabase::open on same path must fail closed");
    assert_eq!(double_open_err.code(), "db_locked");

    let live_restore_err = VeloIntentDatabase::restore_from_backup(&backup_path, &dest_path)
        .expect_err("restore_from_backup over live open VeloIntentDatabase must fail closed");
    assert_eq!(live_restore_err.code(), "db_locked");

    let live_backup_err = live_src
        .backup_to(&dest_path)
        .expect_err("backup_to over live open VeloIntentDatabase must fail closed");
    assert_eq!(live_backup_err.code(), "db_locked");

    // Destination live handle & data remain 100% intact.
    let live_intents = live_dest.list_order_intents().unwrap();
    assert_eq!(live_intents.len(), 1);
    assert_eq!(
        live_intents[0].client_order_id,
        ClientOrderId::from("VELO-LIVE-DEST-ORDER")
    );

    // Once the live destination handle drops, both `backup_to` and `restore_from_backup` succeed.
    drop(live_dest);
    live_src.backup_to(&dest_path).unwrap();
    assert_clean_non_wal_sqlite_file(&dest_path);
    let receipt = VeloIntentDatabase::restore_from_backup(&backup_path, &dest_path).unwrap();
    assert_eq!(receipt.new_owner_epoch, 2);
    assert!(receipt.restored_requires_reconcile);

    // 3. While `restore_from_backup` holds `DbFileLock` (via hook + synchronization channel),
    //    concurrent `VeloIntentDatabase::open(target_path)` and `backup_to(target_path)` MUST fail
    //    cleanly with `db_locked`, and `open` succeeds once restore finishes and releases the lock.
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let backup_for_thread = backup_path.clone();
    let target_for_thread = dest_path.clone();

    let restore_thread = thread::spawn(move || {
        VeloIntentDatabase::restore_from_backup_with_before_publish_hook_for_test(
            &backup_for_thread,
            &target_for_thread,
            |_target| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            },
        )
    });

    // Wait until restore thread holds `DbFileLock` on `dest_path`.
    entered_rx.recv().unwrap();

    let concurrent_open_err =
        VeloIntentDatabase::open(&dest_path, Environment::Testnet, account_id).expect_err(
            "concurrent VeloIntentDatabase::open during restore must fail with db_locked",
        );
    assert_eq!(concurrent_open_err.code(), "db_locked");

    let concurrent_backup_err = live_src
        .backup_to(&dest_path)
        .expect_err("concurrent backup_to during restore must fail with db_locked");
    assert_eq!(concurrent_backup_err.code(), "db_locked");

    // Release restore thread and verify clean completion + reopen succeeds with epoch 3.
    release_tx.send(()).unwrap();
    let concurrent_receipt = restore_thread.join().unwrap().unwrap();
    assert_eq!(concurrent_receipt.previous_owner_epoch, 2);
    assert_eq!(concurrent_receipt.new_owner_epoch, 3);

    let reopened = VeloIntentDatabase::open(&dest_path, Environment::Testnet, account_id).unwrap();
    assert_eq!(reopened.owner_epoch(), 3);
    assert!(reopened.restored_requires_reconcile());
    drop(reopened);

    // 4. Cross-process OS lock contention proof: holding an OS exclusive lock directly on
    //    `<path>.velo.lock` (bypassing the in-process registry) MUST also reject `open`,
    //    `restore_from_backup`, and `backup_to` with `db_locked` until released!
    let os_locked_target = scratch.path().join("os-locked.sqlite3");
    drop(VeloIntentDatabase::open(&os_locked_target, Environment::Testnet, account_id).unwrap());
    let os_lock_path = PathBuf::from(format!("{}.velo.lock", os_locked_target.display()));
    let os_lock_file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&os_lock_path)
        .unwrap();
    os_lock_file.try_lock().unwrap();

    assert_eq!(
        VeloIntentDatabase::open(&os_locked_target, Environment::Testnet, account_id)
            .expect_err("OS-locked DB open must fail with db_locked")
            .code(),
        "db_locked"
    );
    assert_eq!(
        VeloIntentDatabase::restore_from_backup(&backup_path, &os_locked_target)
            .expect_err("OS-locked DB restore must fail with db_locked")
            .code(),
        "db_locked"
    );
    assert_eq!(
        live_src
            .backup_to(&os_locked_target)
            .expect_err("OS-locked DB backup_to must fail with db_locked")
            .code(),
        "db_locked"
    );

    os_lock_file.unlock().unwrap();
    drop(os_lock_file);

    let os_unlocked_receipt =
        VeloIntentDatabase::restore_from_backup(&backup_path, &os_locked_target).unwrap();
    assert_eq!(os_unlocked_receipt.new_owner_epoch, 2);
    let os_unlocked_db =
        VeloIntentDatabase::open(&os_locked_target, Environment::Testnet, account_id).unwrap();
    assert_eq!(os_unlocked_db.owner_epoch(), 2);
}

fn list_velo_lock_files(dir: &Path) -> Vec<String> {
    let mut locks: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.to_ascii_lowercase().ends_with(".velo.lock"))
        .collect();
    locks.sort();
    locks
}

#[test]
fn scenario_14_canonical_db_path_blocks_windows_aliases_and_case_variants() {
    let scratch = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // 1. Fresh DB creation (file does not exist yet on open #1 -> second open after creation
    //    resolves the exact same canonical path, lock key, and single `.velo.lock` file).
    let state_dir = scratch.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let state_path = state_dir.join("state.sqlite3");
    assert!(!state_path.exists());

    let live_state =
        VeloIntentDatabase::open(&state_path, Environment::Testnet, account_id).unwrap();
    live_state
        .add_order(&sample_limit_order("VELO-ALIAS-LIVE-ORDER"), None)
        .unwrap();
    live_state.flush_writes().unwrap();
    assert_eq!(
        list_velo_lock_files(&state_dir),
        vec!["state.sqlite3.velo.lock".to_owned()]
    );

    let second_open = VeloIntentDatabase::open(&state_path, Environment::Testnet, account_id)
        .expect_err("second open after fresh creation must fail with db_locked");
    assert_eq!(second_open.code(), "db_locked");

    // Non-filename paths are rejected cleanly on all platforms without creating lock files.
    for invalid in [
        PathBuf::from(""),
        PathBuf::from("."),
        PathBuf::from(".."),
        state_dir.join("."),
        state_dir.join(".."),
        PathBuf::from(format!("{}/", state_path.display())),
    ] {
        let err = VeloIntentDatabase::open(&invalid, Environment::Testnet, account_id)
            .expect_err("non-filename path must fail validation");
        assert_eq!(err.code(), "db_invalid_path", "path={}", invalid.display());
    }
    assert_eq!(
        list_velo_lock_files(&state_dir),
        vec!["state.sqlite3.velo.lock".to_owned()]
    );

    // Prepare a separate live DB and a valid backup in another directory for backup/restore checks.
    let other_dir = scratch.path().join("other");
    fs::create_dir_all(&other_dir).unwrap();
    let other_path = other_dir.join("other.sqlite3");
    let valid_backup = other_dir.join("valid-backup.sqlite3");
    let other_live =
        VeloIntentDatabase::open(&other_path, Environment::Testnet, account_id).unwrap();
    other_live
        .add_order(&sample_limit_order("VELO-OTHER-ORDER"), None)
        .unwrap();
    other_live.backup_to(&valid_backup).unwrap();

    // Symlink refusal remains intact before following symlinks (best-effort on Windows if
    // unprivileged symlink creation is disallowed by OS policy).
    let symlink_path = state_dir.join("state-link.sqlite3");
    let symlink_created = {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&state_path, &symlink_path).is_ok()
        }
        #[cfg(windows)]
        {
            std::os::windows::fs::symlink_file(&state_path, &symlink_path).is_ok()
        }
    };
    if symlink_created {
        let sym_open_err =
            VeloIntentDatabase::open(&symlink_path, Environment::Testnet, account_id)
                .expect_err("opening a symlink must fail closed");
        assert_eq!(sym_open_err.code(), "db_integrity_check_failed");
        let sym_backup_err = other_live
            .backup_to(&symlink_path)
            .expect_err("backup_to over symlink must fail closed");
        assert_eq!(sym_backup_err.code(), "db_backup_failed");
        let sym_restore_err = VeloIntentDatabase::restore_from_backup(&valid_backup, &symlink_path)
            .expect_err("restore_from_backup over symlink must fail closed");
        assert_eq!(sym_restore_err.code(), "db_restore_failed");
        assert_eq!(
            list_velo_lock_files(&state_dir),
            vec!["state.sqlite3.velo.lock".to_owned()]
        );
    }

    #[cfg(windows)]
    {
        let trailing_dot = state_dir.join("state.sqlite3.");
        let trailing_space = state_dir.join("state.sqlite3 ");
        let ads_default = state_dir.join("state.sqlite3::$DATA");
        let ads_named = state_dir.join("state.sqlite3:stream");
        let upper_case = state_dir.join("STATE.SQLITE3");
        let verbatim_exact = PathBuf::from(format!(
            r"\\?\{}",
            fs::canonicalize(&state_path)
                .unwrap()
                .to_string_lossy()
                .trim_start_matches(r"\\?\")
        ));
        let verbatim_upper = PathBuf::from(format!(
            r"\\?\{}",
            fs::canonicalize(&state_dir)
                .unwrap()
                .join("STATE.SQLITE3")
                .to_string_lossy()
                .trim_start_matches(r"\\?\")
        ));

        // 2. While `state.sqlite3` is live, opening trailing-dot, trailing-space, and colon/ADS
        //    aliases MUST fail with `db_invalid_path`, and case-variant / `\\?\` forms MUST fail
        //    with `db_locked`, without spawning a second handle or creating a second `.velo.lock`.
        for alias in [&trailing_dot, &trailing_space, &ads_default, &ads_named] {
            let err = VeloIntentDatabase::open(alias, Environment::Testnet, account_id)
                .expect_err("Windows path alias open must fail closed");
            assert_eq!(
                err.code(),
                "db_invalid_path",
                "unexpected code for open({})",
                alias.display()
            );
        }
        for canonical_alias in [&upper_case, &verbatim_exact, &verbatim_upper] {
            let err = VeloIntentDatabase::open(canonical_alias, Environment::Testnet, account_id)
                .expect_err("case/verbatim variant of live DB must fail with db_locked");
            assert_eq!(
                err.code(),
                "db_locked",
                "unexpected code for open({})",
                canonical_alias.display()
            );
        }
        assert_eq!(
            list_velo_lock_files(&state_dir),
            vec!["state.sqlite3.velo.lock".to_owned()],
            "alias open attempts must never create a second .velo.lock file"
        );

        // 3. `backup_to` rejects alias spellings, refuses self-overwrite via case variant,
        //    and refuses active-target overwrite via case variant with `db_locked`.
        let self_case_backup_err = live_state
            .backup_to(&upper_case)
            .expect_err("backup_to onto own case-variant path must refuse self-overwrite");
        assert_eq!(self_case_backup_err.code(), "db_backup_failed");

        for alias in [&trailing_dot, &trailing_space, &ads_default, &ads_named] {
            assert_eq!(
                live_state
                    .backup_to(alias)
                    .expect_err("live_state.backup_to alias must fail")
                    .code(),
                "db_invalid_path"
            );
            assert_eq!(
                other_live
                    .backup_to(alias)
                    .expect_err("other_live.backup_to alias must fail")
                    .code(),
                "db_invalid_path"
            );
        }
        let active_case_backup_err = other_live
            .backup_to(&upper_case)
            .expect_err("backup_to over live DB via case variant must fail with db_locked");
        assert_eq!(active_case_backup_err.code(), "db_locked");

        // 4. `restore_from_backup` rejects alias spellings for both target and backup paths,
        //    refuses self-overwrite via case variant, and refuses active-target overwrite via
        //    case variant with `db_locked`.
        for alias in [&trailing_dot, &trailing_space, &ads_default, &ads_named] {
            assert_eq!(
                VeloIntentDatabase::restore_from_backup(&valid_backup, alias)
                    .expect_err("restore onto Windows alias target must fail")
                    .code(),
                "db_invalid_path"
            );
        }
        for backup_alias in [
            other_dir.join("valid-backup.sqlite3."),
            other_dir.join("valid-backup.sqlite3 "),
            other_dir.join("valid-backup.sqlite3::$DATA"),
        ] {
            assert_eq!(
                VeloIntentDatabase::restore_from_backup(
                    &backup_alias,
                    &state_dir.join("fresh.sqlite3")
                )
                .expect_err("restore from Windows alias backup path must fail")
                .code(),
                "db_invalid_path"
            );
        }
        let active_case_restore_err =
            VeloIntentDatabase::restore_from_backup(&valid_backup, &upper_case)
                .expect_err("restore over live DB via case variant must fail with db_locked");
        assert_eq!(active_case_restore_err.code(), "db_locked");

        let upper_valid_backup = other_dir.join("VALID-BACKUP.SQLITE3");
        let self_case_restore_err =
            VeloIntentDatabase::restore_from_backup(&valid_backup, &upper_valid_backup)
                .expect_err("restore onto own backup path via case variant must fail");
        assert_eq!(self_case_restore_err.code(), "db_restore_failed");

        // Original live handle and data remain 100% intact with a single `.velo.lock` file.
        let intents = live_state.list_order_intents().unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0].client_order_id,
            ClientOrderId::from("VELO-ALIAS-LIVE-ORDER")
        );
        assert_eq!(
            list_velo_lock_files(&state_dir),
            vec!["state.sqlite3.velo.lock".to_owned()]
        );

        // 5. Cross-process OS lock contention proof: drop `live_state` (releasing in-process key),
        //    hold an OS exclusive lock directly on `state.sqlite3.velo.lock`, and confirm `open`,
        //    `backup_to`, and `restore_from_backup` via `STATE.SQLITE3` ALL resolve to the same
        //    canonical `.velo.lock` file and fail with `db_locked`.
        drop(live_state);
        let os_lock_path = state_dir.join("state.sqlite3.velo.lock");
        let os_lock_file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&os_lock_path)
            .unwrap();
        os_lock_file.try_lock().unwrap();

        assert_eq!(
            VeloIntentDatabase::open(&upper_case, Environment::Testnet, account_id)
                .expect_err("OS-locked open via case variant must fail with db_locked")
                .code(),
            "db_locked"
        );
        assert_eq!(
            other_live
                .backup_to(&upper_case)
                .expect_err("OS-locked backup_to via case variant must fail with db_locked")
                .code(),
            "db_locked"
        );
        assert_eq!(
            VeloIntentDatabase::restore_from_backup(&valid_backup, &upper_case)
                .expect_err("OS-locked restore via case variant must fail with db_locked")
                .code(),
            "db_locked"
        );
        assert_eq!(
            list_velo_lock_files(&state_dir),
            vec!["state.sqlite3.velo.lock".to_owned()]
        );

        os_lock_file.unlock().unwrap();
        drop(os_lock_file);

        // After lock release, reopening via case variant succeeds cleanly and keeps the single
        // canonical lock file + original intent data intact.
        let reopened =
            VeloIntentDatabase::open(&upper_case, Environment::Testnet, account_id).unwrap();
        let reopened_intents = reopened.list_order_intents().unwrap();
        assert_eq!(reopened_intents.len(), 1);
        assert_eq!(
            reopened_intents[0].client_order_id,
            ClientOrderId::from("VELO-ALIAS-LIVE-ORDER")
        );
        assert_eq!(
            list_velo_lock_files(&state_dir),
            vec!["state.sqlite3.velo.lock".to_owned()]
        );
        drop(reopened);
    }
}

#[test]
fn scenario_15_hard_links_and_windows_ambiguous_parent_dirs_fail_closed() {
    let scratch = TempDir::new().unwrap();
    let account_id = AccountId::from("HYPERLIQUID-001");

    // Prepare a separate live DB + valid backup for backup_to / restore_from_backup assertions.
    let other_dir = scratch.path().join("other");
    fs::create_dir_all(&other_dir).unwrap();
    let other_path = other_dir.join("other.sqlite3");
    let valid_backup = other_dir.join("valid-backup.sqlite3");
    let other_live =
        VeloIntentDatabase::open(&other_path, Environment::Testnet, account_id).unwrap();
    other_live
        .add_order(&sample_limit_order("VELO-S15-OTHER-ORDER"), None)
        .unwrap();
    other_live.backup_to(&valid_backup).unwrap();

    // Part A: Hard-linked database files (`nlink > 1`) and hard-linked `.velo.lock` files
    // MUST fail closed with `db_invalid_path` across `open`, `backup_to`, and `restore_from_backup`.
    let hl_dir = scratch.path().join("hardlinks");
    fs::create_dir_all(&hl_dir).unwrap();
    let state_path = hl_dir.join("state.sqlite3");
    {
        let db = VeloIntentDatabase::open(&state_path, Environment::Testnet, account_id).unwrap();
        db.add_order(&sample_limit_order("VELO-S15-HARDLINK-ORDER"), None)
            .unwrap();
        db.flush_writes().unwrap();
    }
    let state_bytes_before = fs::read(&state_path).unwrap();

    let hardlink_path = hl_dir.join("state-hardlink.sqlite3");
    if fs::hard_link(&state_path, &hardlink_path).is_ok() {
        // Opening either name of the hard-linked DB fails closed without creating a second lock/WAL.
        assert_eq!(
            VeloIntentDatabase::open(&state_path, Environment::Testnet, account_id)
                .expect_err("open on hard-linked original DB must fail closed")
                .code(),
            "db_integrity_check_failed"
        );
        assert_eq!(
            VeloIntentDatabase::open(&hardlink_path, Environment::Testnet, account_id)
                .expect_err("open on hard-linked alias DB must fail closed")
                .code(),
            "db_integrity_check_failed"
        );
        assert!(
            !PathBuf::from(format!("{}-wal", hardlink_path.display())).exists(),
            "hard-link refusal must not open SQLite or create -wal"
        );
        assert_eq!(
            list_velo_lock_files(&hl_dir),
            vec!["state.sqlite3.velo.lock".to_owned()],
            "hard-link refusal must not create a second .velo.lock file"
        );

        // `backup_to` targeting either hard-linked name fails closed and leaves bytes untouched.
        assert_eq!(
            other_live
                .backup_to(&state_path)
                .expect_err("backup_to over hard-linked DB must fail with db_invalid_path")
                .code(),
            "db_invalid_path"
        );
        assert_eq!(
            other_live
                .backup_to(&hardlink_path)
                .expect_err("backup_to over hard-linked alias must fail with db_invalid_path")
                .code(),
            "db_invalid_path"
        );
        assert_eq!(fs::read(&state_path).unwrap(), state_bytes_before);

        // `restore_from_backup` targeting either hard-linked name fails closed.
        assert_eq!(
            VeloIntentDatabase::restore_from_backup(&valid_backup, &state_path)
                .expect_err("restore over hard-linked DB must fail with db_invalid_path")
                .code(),
            "db_invalid_path"
        );
        assert_eq!(
            VeloIntentDatabase::restore_from_backup(&valid_backup, &hardlink_path)
                .expect_err("restore over hard-linked alias must fail with db_invalid_path")
                .code(),
            "db_invalid_path"
        );
        assert_eq!(fs::read(&state_path).unwrap(), state_bytes_before);

        // `restore_from_backup` FROM a hard-linked backup file also fails closed without creating target.
        let backup_hardlink = other_dir.join("valid-backup-hardlink.sqlite3");
        fs::hard_link(&valid_backup, &backup_hardlink).unwrap();
        let fresh_restore_target = hl_dir.join("fresh-restore-target.sqlite3");
        assert_eq!(
            VeloIntentDatabase::restore_from_backup(&valid_backup, &fresh_restore_target)
                .expect_err("restore from hard-linked backup must fail with db_invalid_path")
                .code(),
            "db_invalid_path"
        );
        assert_eq!(
            VeloIntentDatabase::restore_from_backup(&backup_hardlink, &fresh_restore_target)
                .expect_err("restore from hard-linked backup alias must fail with db_invalid_path")
                .code(),
            "db_invalid_path"
        );
        assert!(!fresh_restore_target.exists());
        fs::remove_file(&backup_hardlink).unwrap();

        // Unlink the DB hard link and verify hard-linked `.velo.lock` also fails closed.
        fs::remove_file(&hardlink_path).unwrap();
        let lock_path = hl_dir.join("state.sqlite3.velo.lock");
        let lock_hardlink = hl_dir.join("state-lock-alias.velo.lock");
        fs::hard_link(&lock_path, &lock_hardlink).unwrap();
        assert_eq!(
            VeloIntentDatabase::open(&state_path, Environment::Testnet, account_id)
                .expect_err("open with hard-linked .velo.lock must fail closed")
                .code(),
            "db_integrity_check_failed"
        );
        assert_eq!(
            other_live
                .backup_to(&state_path)
                .expect_err("backup_to with hard-linked .velo.lock must fail closed")
                .code(),
            "db_backup_failed"
        );
        assert_eq!(
            VeloIntentDatabase::restore_from_backup(&valid_backup, &state_path)
                .expect_err("restore with hard-linked .velo.lock must fail closed")
                .code(),
            "db_restore_failed"
        );
        fs::remove_file(&lock_hardlink).unwrap();

        // Once hard links are removed, live open recovers cleanly and preserves original intent.
        let live_state =
            VeloIntentDatabase::open(&state_path, Environment::Testnet, account_id).unwrap();
        let intents = live_state.list_order_intents().unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0].client_order_id,
            ClientOrderId::from("VELO-S15-HARDLINK-ORDER")
        );

        // Creating a hard link to a live DB blocks subsequent `backup_to` from that handle.
        fs::hard_link(&state_path, &hardlink_path).unwrap();
        let blocked_backup_dest = hl_dir.join("blocked-src-backup.sqlite3");
        assert_eq!(
            live_state
                .backup_to(&blocked_backup_dest)
                .expect_err("backup_to from live DB hard-linked after open must fail closed")
                .code(),
            "db_invalid_path"
        );
        assert!(!blocked_backup_dest.exists());
        fs::remove_file(&hardlink_path).unwrap();
        drop(live_state);
    }

    // Part B (Windows): Verbatim ambiguous parent directories (`\\?\...\state.` and `\\?\...\state `)
    // MUST fail closed with `db_invalid_path` and NEVER redirect into sibling `state\` after `\\?\`
    // prefix normalization.
    #[cfg(windows)]
    {
        struct VerbatimDirGuard(Vec<PathBuf>);
        impl Drop for VerbatimDirGuard {
            fn drop(&mut self) {
                for dir in &self.0 {
                    let _ = fs::remove_dir_all(dir);
                }
            }
        }

        let base_dir = scratch.path().join("verbatim-parent-test");
        fs::create_dir_all(&base_dir).unwrap();
        let clean_state_dir = base_dir.join("state");
        fs::create_dir(&clean_state_dir).unwrap();

        let canonical_base = fs::canonicalize(&base_dir).unwrap();
        let canonical_base_str = canonical_base.to_string_lossy();
        let verbatim_prefix = if canonical_base_str.starts_with(r"\\?\") {
            canonical_base_str.into_owned()
        } else {
            format!(r"\\?\{canonical_base_str}")
        };

        let verbatim_dot_dir = PathBuf::from(format!(r"{verbatim_prefix}\state."));
        let verbatim_space_dir = PathBuf::from(format!(r"{verbatim_prefix}\state "));
        fs::create_dir(&verbatim_dot_dir).unwrap();
        fs::create_dir(&verbatim_space_dir).unwrap();
        let _cleanup = VerbatimDirGuard(vec![verbatim_dot_dir.clone(), verbatim_space_dir.clone()]);

        let dot_db = verbatim_dot_dir.join("db.sqlite3");
        let space_db = verbatim_space_dir.join("db.sqlite3");
        let reserved_parent_db = base_dir.join("CON .dir").join("db.sqlite3");
        let reserved_space_file_db = clean_state_dir.join("CON .sqlite3");

        for bad_target in [
            &dot_db,
            &space_db,
            &reserved_parent_db,
            &reserved_space_file_db,
        ] {
            assert_eq!(
                VeloIntentDatabase::open(bad_target, Environment::Testnet, account_id)
                    .expect_err("open on ambiguous Windows parent/reserved path must fail closed")
                    .code(),
                "db_invalid_path",
                "target={}",
                bad_target.display()
            );
            assert_eq!(
                other_live
                    .backup_to(bad_target)
                    .expect_err("backup_to ambiguous Windows parent/reserved path must fail closed")
                    .code(),
                "db_invalid_path",
                "target={}",
                bad_target.display()
            );
            assert_eq!(
                VeloIntentDatabase::restore_from_backup(&valid_backup, bad_target)
                    .expect_err(
                        "restore to ambiguous Windows parent/reserved path must fail closed"
                    )
                    .code(),
                "db_invalid_path",
                "target={}",
                bad_target.display()
            );
        }

        // Clean sibling `state\` directory and both verbatim directories MUST remain 100% untouched
        // (zero DB files, zero `.velo.lock` files, zero sidecars).
        let clean_entries: Vec<String> = fs::read_dir(&clean_state_dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            clean_entries.is_empty(),
            "ambiguous verbatim parent attempts must leave clean state\\ directory untouched, found: {clean_entries:?}"
        );
        let dot_entries: Vec<String> = fs::read_dir(&verbatim_dot_dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            dot_entries.is_empty(),
            "verbatim state. directory must remain empty, found: {dot_entries:?}"
        );
        let space_entries: Vec<String> = fs::read_dir(&verbatim_space_dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            space_entries.is_empty(),
            "verbatim 'state ' directory must remain empty, found: {space_entries:?}"
        );
    }
}
