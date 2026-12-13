use std::{fmt::Write as _, path::Path};

use nautilus_model::identifiers::{AccountId, ClientOrderId};
use rusqlite::{Connection, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use velo_venues::derive_cloid_hex;

use super::{IntentDbError, backup::PreMigrationBackupInfo, current_unix_ms};

/// Current SQLite intent database schema version supported by this binary.
pub const CURRENT_SCHEMA_VERSION: u32 = 3;

/// Alias for [`CURRENT_SCHEMA_VERSION`].
pub const LATEST_SCHEMA_VERSION: u32 = CURRENT_SCHEMA_VERSION;

/// Declarative SQLite schema migration step with a deterministic SHA-256 checksum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigrationStep {
    pub version: u32,
    pub name: &'static str,
    pub sql: &'static str,
}

const V1_SCHEMA_SQL: &str = "CREATE TABLE IF NOT EXISTS order_intents (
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
CREATE INDEX IF NOT EXISTS idx_order_intents_account_cloid
    ON order_intents (account_id, cloid COLLATE NOCASE);
CREATE TABLE IF NOT EXISTS account_risk_settings (
    account_id TEXT PRIMARY KEY,
    max_order_notional TEXT,
    max_market_exposure TEXT,
    paused INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS native_order_attempts (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    intent TEXT NOT NULL,
    venue_order_id TEXT,
    rejection TEXT,
    created_at_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_native_attempts_pending
    ON native_order_attempts (account_id, sequence)
    WHERE venue_order_id IS NULL AND rejection IS NULL;";

const V2_SCHEMA_SQL: &str = "CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS db_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    owner_epoch INTEGER NOT NULL DEFAULT 1,
    restored_requires_reconcile INTEGER NOT NULL DEFAULT 0,
    last_backup_ms INTEGER,
    last_backup_path TEXT
);
INSERT OR IGNORE INTO db_meta (id, owner_epoch, restored_requires_reconcile)
VALUES (1, 1, 0);
CREATE TABLE IF NOT EXISTS nuke_tasks (
    task_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    state TEXT NOT NULL,
    force_close_all INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    report_json TEXT
);";

const V3_SCHEMA_SQL: &str = "CREATE TABLE IF NOT EXISTS smart_order_parents (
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
    ON smart_order_parents (account_id, status, updated_at_ms);";

/// Ordered schema migrations from `v1` baseline through [`CURRENT_SCHEMA_VERSION`].
pub const MIGRATIONS: &[MigrationStep] = &[
    MigrationStep {
        version: 1,
        name: "v1_baseline_intent_tables",
        sql: V1_SCHEMA_SQL,
    },
    MigrationStep {
        version: 2,
        name: "v2_migrations_meta_and_nuke_tasks",
        sql: V2_SCHEMA_SQL,
    },
    MigrationStep {
        version: 3,
        name: "v3_smart_order_parents",
        sql: V3_SCHEMA_SQL,
    },
];

/// Computes the deterministic lowercase 64-hex SHA-256 checksum for a migration SQL script.
#[must_use]
pub fn migration_checksum(sql: &str) -> String {
    let digest = Sha256::digest(sql.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

pub(super) struct DbMetaRow {
    pub(super) owner_epoch: u64,
    pub(super) restored_requires_reconcile: bool,
    pub(super) last_backup_ms: Option<u64>,
}

pub(super) fn inspect_connection_schema_version(
    conn: &Connection,
    migrations: &[MigrationStep],
) -> Result<u32, String> {
    let mut stmt = conn
        .prepare("SELECT version, checksum FROM schema_migrations ORDER BY version ASC")
        .map_err(|e| format!("failed to query schema_migrations in backup: {e}"))?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|e| format!("failed to read schema_migrations in backup: {e}"))?;
    let mut max_ver = 0u32;
    for row in rows {
        let (raw_ver, actual_checksum) =
            row.map_err(|e| format!("invalid schema_migrations row in backup: {e}"))?;
        let ver = u32::try_from(raw_ver)
            .map_err(|_| format!("invalid schema version {raw_ver} in backup"))?;
        let step = migrations
            .iter()
            .find(|m| m.version == ver)
            .ok_or_else(|| format!("unknown migration version v{ver} in backup"))?;
        let expected = migration_checksum(step.sql);
        if actual_checksum != expected {
            return Err(format!("backup migration v{ver} checksum mismatch"));
        }
        max_ver = max_ver.max(ver);
    }
    Ok(max_ver)
}

pub(super) fn apply_pending_migrations_in_tx(
    tx: &rusqlite::Transaction<'_>,
    detected_version: u32,
    target_version: u32,
    migrations: &[MigrationStep],
    now_ms: i64,
) -> Result<(), IntentDbError> {
    let mut ordered: Vec<&MigrationStep> = migrations
        .iter()
        .filter(|step| step.version <= target_version)
        .collect();
    ordered.sort_by_key(|step| step.version);

    if detected_version == 1 {
        // Backfill `created_at_ms` column on ancient v1 SQLite DBs created before it existed.
        let has_created_at_ms: bool = {
            let mut stmt = tx
                .prepare("PRAGMA table_info(native_order_attempts)")
                .map_err(|e| IntentDbError::MigrationFailed {
                    version: 1,
                    detail: e.to_string(),
                })?;
            let cols = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|e| IntentDbError::MigrationFailed {
                    version: 1,
                    detail: e.to_string(),
                })?;
            let mut found = false;
            for col in cols {
                if col.map_err(|e| IntentDbError::MigrationFailed {
                    version: 1,
                    detail: e.to_string(),
                })? == "created_at_ms"
                {
                    found = true;
                    break;
                }
            }
            found
        };
        if !has_created_at_ms {
            tx.execute(
                "ALTER TABLE native_order_attempts ADD COLUMN created_at_ms INTEGER",
                [],
            )
            .map_err(|e| IntentDbError::MigrationFailed {
                version: 1,
                detail: e.to_string(),
            })?;
        }
    }

    for step in &ordered {
        if step.version > detected_version {
            tx.execute_batch(step.sql)
                .map_err(|e| IntentDbError::MigrationFailed {
                    version: step.version,
                    detail: format!("step '{}' failed: {e}", step.name),
                })?;
        }
    }

    if detected_version < target_version {
        for step in &ordered {
            let checksum = migration_checksum(step.sql);
            tx.execute(
                "INSERT OR IGNORE INTO schema_migrations (version, checksum, applied_at_ms)
                 VALUES (?1, ?2, ?3)",
                params![i64::from(step.version), checksum, now_ms],
            )
            .map_err(|e| IntentDbError::MigrationFailed {
                version: step.version,
                detail: format!("failed to record schema_migrations entry: {e}"),
            })?;
        }
    }

    Ok(())
}

pub(super) fn apply_migrations_and_load_meta(
    conn: &mut Connection,
    path: &Path,
    account_id: AccountId,
    detected_version: u32,
    target_version: u32,
    migrations: &[MigrationStep],
    pre_migration_backup: Option<&PreMigrationBackupInfo>,
) -> Result<DbMetaRow, IntentDbError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|source| IntentDbError::Sqlite {
            context: "failed to begin migration transaction".into(),
            source,
        })?;

    let now_ms = i64::try_from(current_unix_ms()).unwrap_or(i64::MAX);
    if detected_version < target_version {
        apply_pending_migrations_in_tx(&tx, detected_version, target_version, migrations, now_ms)?;
    }

    tx.execute(
        "INSERT OR IGNORE INTO db_meta (id, owner_epoch, restored_requires_reconcile)
         VALUES (1, 1, 0)",
        [],
    )
    .map_err(|source| IntentDbError::Sqlite {
        context: "failed to ensure db_meta singleton row".into(),
        source,
    })?;

    if let Some(backup) = pre_migration_backup {
        let backup_path_str = backup.path.to_string_lossy().into_owned();
        let backup_ts_i64 = i64::try_from(backup.ts_ms).unwrap_or(i64::MAX);
        tx.execute(
            "UPDATE db_meta SET last_backup_ms = ?1, last_backup_path = ?2 WHERE id = 1",
            params![backup_ts_i64, backup_path_str],
        )
        .map_err(|source| IntentDbError::Sqlite {
            context: "failed to record pre-migration backup metadata".into(),
            source,
        })?;
    }

    // Transparently backfill any legacy rows whose cloid used an older derivation
    // so restart reconciliation by cloid stays 100% consistent with the wire adapter.
    let mut stale_rows: Vec<(String, String)> = Vec::new();
    {
        let mut stmt = tx
            .prepare("SELECT client_order_id, cloid FROM order_intents WHERE account_id = ?1")
            .map_err(|source| IntentDbError::Sqlite {
                context: "failed to query order_intents for cloid backfill".into(),
                source,
            })?;
        let rows = stmt
            .query_map(params![account_id.as_str()], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|source| IntentDbError::Sqlite {
                context: "failed to scan order_intents for cloid backfill".into(),
                source,
            })?;
        for row in rows {
            let (cid, existing_cloid) = row.map_err(|source| IntentDbError::Sqlite {
                context: "failed to read order_intents row".into(),
                source,
            })?;
            let canonical = derive_cloid_hex(ClientOrderId::from(cid.as_str()));
            if !existing_cloid.eq_ignore_ascii_case(&canonical) {
                stale_rows.push((cid, canonical));
            }
        }
    }
    if !stale_rows.is_empty() {
        let mut update = tx
            .prepare(
                "UPDATE order_intents SET cloid = ?1 WHERE account_id = ?2 AND client_order_id = ?3",
            )
            .map_err(|source| IntentDbError::Sqlite {
                context: "failed to prepare cloid backfill update".into(),
                source,
            })?;
        for (cid, canonical) in stale_rows {
            update
                .execute(params![canonical, account_id.as_str(), cid])
                .map_err(|source| IntentDbError::Sqlite {
                    context: "failed to execute cloid backfill update".into(),
                    source,
                })?;
        }
    }

    let (raw_owner_epoch, restored, last_backup_ms): (i64, i64, Option<i64>) = tx
        .query_row(
            "SELECT owner_epoch, restored_requires_reconcile, last_backup_ms
             FROM db_meta WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|source| IntentDbError::Sqlite {
            context: "failed to read db_meta row".into(),
            source,
        })?;
    let owner_epoch =
        u64::try_from(raw_owner_epoch).map_err(|_| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: format!("invalid negative owner_epoch ({raw_owner_epoch}) in db_meta"),
        })?;
    let meta = DbMetaRow {
        owner_epoch,
        restored_requires_reconcile: restored != 0,
        last_backup_ms: last_backup_ms.and_then(|v| u64::try_from(v).ok()),
    };

    tx.commit().map_err(|source| IntentDbError::Sqlite {
        context: "failed to commit migration transaction".into(),
        source,
    })?;

    Ok(meta)
}
