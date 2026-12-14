use std::{collections::HashSet, path::Path};

use nautilus_model::identifiers::AccountId;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use velo_command::protocol::Environment;

use super::IntentDbError;

/// Current application-owned SQLite intent database format version stored in `db_meta.format_version`.
///
/// Strictly distinct from SQLite's auto-incrementing `PRAGMA schema_version` (never used) and
/// strictly newer than all retired pre-v5 migration schemas (v1–v3).
pub const CURRENT_FORMAT_VERSION: u32 = 4;

/// Alias for [`CURRENT_FORMAT_VERSION`].
pub const CURRENT_SCHEMA_VERSION: u32 = CURRENT_FORMAT_VERSION;

/// Alias for [`CURRENT_FORMAT_VERSION`].
pub const LATEST_SCHEMA_VERSION: u32 = CURRENT_FORMAT_VERSION;

/// Single clean creation DDL initialized atomically in one `BEGIN IMMEDIATE` transaction for
/// brand-new databases. Zero legacy V1–V4 migration tables or upgrade chains exist.
pub const CLEAN_CREATE_SCHEMA_SQL: &str = "CREATE TABLE db_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    format_version INTEGER NOT NULL,
    environment TEXT NOT NULL,
    account_id TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL DEFAULT 1,
    restored_requires_reconcile INTEGER NOT NULL DEFAULT 0,
    last_backup_ms INTEGER,
    last_backup_path TEXT
);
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
    ON order_intents (account_id, cloid COLLATE NOCASE);
CREATE TABLE account_risk_settings (
    account_id TEXT PRIMARY KEY,
    max_order_notional TEXT,
    max_market_exposure TEXT,
    max_account_exposure TEXT,
    max_adverse_price_bps TEXT,
    max_spread_bps TEXT,
    paused INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE native_order_attempts (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    intent TEXT NOT NULL,
    venue_order_id TEXT,
    rejection TEXT,
    created_at_ms INTEGER
);
CREATE INDEX idx_native_attempts_pending
    ON native_order_attempts (account_id, sequence)
    WHERE venue_order_id IS NULL AND rejection IS NULL;
CREATE TABLE nuke_tasks (
    task_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    state TEXT NOT NULL,
    force_close_all INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    report_json TEXT
);
CREATE TABLE smart_order_parents (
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
    owner_strategy_id TEXT,
    owner_epoch INTEGER NOT NULL,
    run_epoch INTEGER NOT NULL,
    seed INTEGER NOT NULL,
    state_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX idx_smart_order_parents_account_status_updated
    ON smart_order_parents (account_id, status, updated_at_ms);
CREATE INDEX idx_smart_order_parents_owner
    ON smart_order_parents (account_id, owner_strategy_id, owner_epoch, run_epoch);";

/// Canonical table and column inventory required for [`CURRENT_FORMAT_VERSION`].
pub(super) const REQUIRED_TABLES: &[(&str, &[&str])] = &[
    (
        "db_meta",
        &[
            "id",
            "format_version",
            "environment",
            "account_id",
            "owner_epoch",
            "restored_requires_reconcile",
            "last_backup_ms",
            "last_backup_path",
        ],
    ),
    (
        "order_intents",
        &[
            "account_id",
            "client_order_id",
            "cloid",
            "instrument_id",
            "side",
            "qty",
            "price",
            "order_type",
            "reduce_only",
            "client_id",
            "order_json",
        ],
    ),
    (
        "account_risk_settings",
        &[
            "account_id",
            "max_order_notional",
            "max_market_exposure",
            "max_account_exposure",
            "max_adverse_price_bps",
            "max_spread_bps",
            "paused",
        ],
    ),
    (
        "native_order_attempts",
        &[
            "sequence",
            "account_id",
            "instrument_id",
            "intent",
            "venue_order_id",
            "rejection",
            "created_at_ms",
        ],
    ),
    (
        "nuke_tasks",
        &[
            "task_id",
            "account_id",
            "state",
            "force_close_all",
            "created_at_ms",
            "updated_at_ms",
            "report_json",
        ],
    ),
    (
        "smart_order_parents",
        &[
            "parent_id",
            "account_id",
            "instrument_id",
            "kind",
            "side",
            "reduce_only",
            "status",
            "total_qty",
            "filled_qty",
            "remaining_qty",
            "price_bound",
            "deadline_ms",
            "owner_strategy_id",
            "owner_epoch",
            "run_epoch",
            "seed",
            "state_json",
            "created_at_ms",
            "updated_at_ms",
        ],
    ),
];

/// Canonical primary key columns (in exact ordinal order) required on every table for
/// [`CURRENT_FORMAT_VERSION`].
const REQUIRED_PRIMARY_KEYS: &[(&str, &[&str])] = &[
    ("db_meta", &["id"]),
    ("order_intents", &["account_id", "client_order_id"]),
    ("account_risk_settings", &["account_id"]),
    ("native_order_attempts", &["sequence"]),
    ("nuke_tasks", &["task_id"]),
    ("smart_order_parents", &["parent_id"]),
];

/// Canonical non-rowid `UNIQUE` / `PRIMARY KEY` index column sets relied upon by
/// `ON CONFLICT(...)` statements in `writer.rs` and `repo_*.rs`.
const REQUIRED_UNIQUE_CONSTRAINTS: &[(&str, &[&str])] = &[
    ("order_intents", &["account_id", "client_order_id"]),
    ("account_risk_settings", &["account_id"]),
    ("nuke_tasks", &["task_id"]),
    ("smart_order_parents", &["parent_id"]),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DbMetaRow {
    pub(super) format_version: u32,
    pub(super) environment: String,
    pub(super) account_id: String,
    pub(super) owner_epoch: u64,
    pub(super) restored_requires_reconcile: bool,
    pub(super) last_backup_ms: Option<u64>,
}

pub(super) fn verify_integrity_check(conn: &Connection, path: &Path) -> Result<(), IntentDbError> {
    let result: String = conn
        .query_row("PRAGMA integrity_check(1)", [], |row| row.get(0))
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: err.to_string(),
        })?;
    if !result.eq_ignore_ascii_case("ok") {
        return Err(IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: result,
        });
    }
    Ok(())
}

pub(super) fn list_table_names(
    conn: &Connection,
    path: &Path,
) -> Result<HashSet<String>, IntentDbError> {
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: err.to_string(),
        })?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: err.to_string(),
        })?;
    let mut names = HashSet::new();
    for row in rows {
        names.insert(row.map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: err.to_string(),
        })?);
    }
    Ok(names)
}

fn inspect_table_columns_and_pk(
    conn: &Connection,
    path: &Path,
    table: &str,
) -> Result<(HashSet<String>, Vec<String>), IntentDbError> {
    let pragma = format!("PRAGMA table_info({table})");
    let mut stmt = conn
        .prepare(&pragma)
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("failed to inspect columns of {table}: {err}"),
        })?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, i64>(5)?))
        })
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("failed to read columns of {table}: {err}"),
        })?;
    let mut cols = HashSet::new();
    let mut pk_entries: Vec<(i64, String)> = Vec::new();
    for row in rows {
        let (name, pk_pos) = row.map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("failed to decode column info of {table}: {err}"),
        })?;
        if pk_pos > 0 {
            pk_entries.push((pk_pos, name.clone()));
        }
        cols.insert(name);
    }
    pk_entries.sort_by_key(|(pos, _)| *pos);
    let pk_cols = pk_entries.into_iter().map(|(_, name)| name).collect();
    Ok((cols, pk_cols))
}

fn table_has_unique_constraint(
    conn: &Connection,
    path: &Path,
    table: &str,
    required_cols: &[&str],
) -> Result<bool, IntentDbError> {
    let list_pragma = format!("PRAGMA index_list({table})");
    let mut stmt =
        conn.prepare(&list_pragma)
            .map_err(|err| IntentDbError::IntegrityCheckFailed {
                path: path.to_path_buf(),
                reason: "integrity_check_failed",
                detail: format!("failed to inspect indexes of {table}: {err}"),
            })?;
    let indexes = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("failed to read indexes of {table}: {err}"),
        })?;

    let mut unique_index_names = Vec::new();
    for row in indexes {
        let (name, unique, partial) = row.map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("failed to decode index entry of {table}: {err}"),
        })?;
        if unique != 0 && partial == 0 {
            unique_index_names.push(name);
        }
    }

    for idx_name in unique_index_names {
        let escaped = idx_name.replace('\'', "''");
        let info_pragma = format!("PRAGMA index_info('{escaped}')");
        let mut info_stmt =
            conn.prepare(&info_pragma)
                .map_err(|err| IntentDbError::IntegrityCheckFailed {
                    path: path.to_path_buf(),
                    reason: "integrity_check_failed",
                    detail: format!("failed to inspect index '{idx_name}' on {table}: {err}"),
                })?;
        let col_rows = info_stmt
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(2)?))
            })
            .map_err(|err| IntentDbError::IntegrityCheckFailed {
                path: path.to_path_buf(),
                reason: "integrity_check_failed",
                detail: format!("failed to read index '{idx_name}' on {table}: {err}"),
            })?;
        let mut cols: Vec<(i64, String)> = Vec::new();
        let mut valid_column_index = true;
        for col_row in col_rows {
            let (seqno, col_name) = col_row.map_err(|err| IntentDbError::IntegrityCheckFailed {
                path: path.to_path_buf(),
                reason: "integrity_check_failed",
                detail: format!("failed to decode index '{idx_name}' on {table}: {err}"),
            })?;
            match col_name {
                Some(name) => cols.push((seqno, name)),
                None => {
                    valid_column_index = false;
                    break;
                }
            }
        }
        if !valid_column_index {
            continue;
        }
        cols.sort_by_key(|(seqno, _)| *seqno);
        if cols.len() == required_cols.len()
            && cols
                .iter()
                .zip(required_cols.iter())
                .all(|((_, actual), expected)| actual == expected)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Validates physical integrity, application-owned `db_meta.format_version`, complete table/column
/// structure, and (ONLY AFTER structure and version pass) optional `(environment, account_id)`
/// identity on a read-only / staged WAL-consistent SQLite connection.
pub(super) fn validate_connection_schema_and_identity(
    conn: &Connection,
    path: &Path,
    expected_identity: Option<(Environment, AccountId)>,
) -> Result<DbMetaRow, IntentDbError> {
    verify_integrity_check(conn, path)?;
    let tables = list_table_names(conn, path)?;

    if !tables.contains("db_meta") {
        // Detect retired legacy v1 schema (3 original tables, no db_meta / no schema_migrations).
        if !tables.contains("schema_migrations")
            && tables.contains("order_intents")
            && tables.contains("account_risk_settings")
            && tables.contains("native_order_attempts")
        {
            return Err(IntentDbError::SchemaVersionUnsupported {
                reason: "legacy_schema",
                actual: "1".to_owned(),
                expected: CURRENT_FORMAT_VERSION,
            });
        }
        return Err(IntentDbError::SchemaIncomplete {
            reason: "missing_table",
            target: "db_meta".to_owned(),
        });
    }

    let (db_meta_cols, db_meta_pk) = inspect_table_columns_and_pk(conn, path, "db_meta")?;
    if !db_meta_cols.contains("format_version") {
        // Detect retired legacy v2/v3 databases (had `db_meta` without `format_version` +
        // populated `schema_migrations`).
        if tables.contains("schema_migrations") {
            let max_legacy_ver: Option<i64> = conn
                .query_row("SELECT MAX(version) FROM schema_migrations", [], |row| {
                    row.get(0)
                })
                .optional()
                .map_err(|err| IntentDbError::IntegrityCheckFailed {
                    path: path.to_path_buf(),
                    reason: "integrity_check_failed",
                    detail: format!("failed to inspect legacy schema_migrations: {err}"),
                })?
                .flatten();
            if let Some(raw_ver) = max_legacy_ver
                && raw_ver > 0
            {
                let legacy_ver = u32::try_from(raw_ver).unwrap_or(u32::MAX);
                if legacy_ver > CURRENT_FORMAT_VERSION {
                    return Err(IntentDbError::SchemaVersionTooNew {
                        db_version: legacy_ver,
                        binary_version: CURRENT_FORMAT_VERSION,
                    });
                }
                return Err(IntentDbError::SchemaVersionUnsupported {
                    reason: "legacy_schema",
                    actual: legacy_ver.to_string(),
                    expected: CURRENT_FORMAT_VERSION,
                });
            }
        }
        return Err(IntentDbError::SchemaIncomplete {
            reason: "missing_column",
            target: "db_meta.format_version".to_owned(),
        });
    }

    let raw_version: Option<rusqlite::types::Value> = conn
        .query_row(
            "SELECT format_version FROM db_meta WHERE id = 1",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("failed to read db_meta.format_version: {err}"),
        })?;

    let actual_version = match raw_version {
        None | Some(rusqlite::types::Value::Null) => {
            return Err(IntentDbError::SchemaVersionUnsupported {
                reason: "format_version_mismatch",
                actual: "missing".to_owned(),
                expected: CURRENT_FORMAT_VERSION,
            });
        }
        Some(rusqlite::types::Value::Integer(v)) if v < 0 => {
            return Err(IntentDbError::SchemaVersionUnsupported {
                reason: "format_version_mismatch",
                actual: v.to_string(),
                expected: CURRENT_FORMAT_VERSION,
            });
        }
        Some(rusqlite::types::Value::Integer(v)) => u32::try_from(v).unwrap_or(u32::MAX),
        Some(rusqlite::types::Value::Text(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(IntentDbError::SchemaVersionUnsupported {
                    reason: "format_version_mismatch",
                    actual: "missing".to_owned(),
                    expected: CURRENT_FORMAT_VERSION,
                });
            }
            match trimmed.parse::<i64>() {
                Ok(v) if v >= 0 => u32::try_from(v).unwrap_or(u32::MAX),
                _ => {
                    return Err(IntentDbError::SchemaVersionUnsupported {
                        reason: "format_version_mismatch",
                        actual: trimmed.to_owned(),
                        expected: CURRENT_FORMAT_VERSION,
                    });
                }
            }
        }
        Some(_) => {
            return Err(IntentDbError::SchemaVersionUnsupported {
                reason: "format_version_mismatch",
                actual: "invalid".to_owned(),
                expected: CURRENT_FORMAT_VERSION,
            });
        }
    };

    if actual_version > CURRENT_FORMAT_VERSION {
        return Err(IntentDbError::SchemaVersionTooNew {
            db_version: actual_version,
            binary_version: CURRENT_FORMAT_VERSION,
        });
    }
    if actual_version < CURRENT_FORMAT_VERSION {
        return Err(IntentDbError::SchemaVersionUnsupported {
            reason: "format_version_mismatch",
            actual: actual_version.to_string(),
            expected: CURRENT_FORMAT_VERSION,
        });
    }

    // Current format version matches: verify EVERY required table, column, PRIMARY KEY, and
    // UNIQUE constraint BEFORE identity checks.
    let mut table_pks: std::collections::HashMap<&str, Vec<String>> =
        std::collections::HashMap::with_capacity(REQUIRED_TABLES.len());
    for &(table, columns) in REQUIRED_TABLES {
        if !tables.contains(table) {
            return Err(IntentDbError::SchemaIncomplete {
                reason: "missing_table",
                target: table.to_owned(),
            });
        }
        let (existing_cols, pk_cols) = if table == "db_meta" {
            (db_meta_cols.clone(), db_meta_pk.clone())
        } else {
            inspect_table_columns_and_pk(conn, path, table)?
        };
        for &col in columns {
            if !existing_cols.contains(col) {
                return Err(IntentDbError::SchemaIncomplete {
                    reason: "missing_column",
                    target: format!("{table}.{col}"),
                });
            }
        }
        table_pks.insert(table, pk_cols);
    }

    for &(table, expected_pk) in REQUIRED_PRIMARY_KEYS {
        let actual_pk = table_pks.get(table).map(Vec::as_slice).unwrap_or(&[]);
        let matches_pk = actual_pk.len() == expected_pk.len()
            && actual_pk
                .iter()
                .zip(expected_pk.iter())
                .all(|(actual, expected)| actual == expected);
        if !matches_pk {
            return Err(IntentDbError::SchemaIncomplete {
                reason: "missing_primary_key",
                target: format!("{table}({})", expected_pk.join(",")),
            });
        }
    }

    for &(table, expected_unique) in REQUIRED_UNIQUE_CONSTRAINTS {
        if !table_has_unique_constraint(conn, path, table, expected_unique)? {
            return Err(IntentDbError::SchemaIncomplete {
                reason: "missing_unique_constraint",
                target: format!("{table}({})", expected_unique.join(",")),
            });
        }
    }

    let (environment, db_account_id, raw_owner_epoch, restored, last_backup_ms): (
        String,
        String,
        i64,
        i64,
        Option<i64>,
    ) = conn
        .query_row(
            "SELECT environment, account_id, owner_epoch, restored_requires_reconcile, last_backup_ms
             FROM db_meta WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        )
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("failed to read db_meta row: {err}"),
        })?;

    let owner_epoch =
        u64::try_from(raw_owner_epoch).map_err(|_| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            reason: "integrity_check_failed",
            detail: format!("invalid negative owner_epoch ({raw_owner_epoch}) in db_meta"),
        })?;

    if let Some((expected_env, expected_account)) = expected_identity {
        if environment != expected_env.as_str() {
            return Err(IntentDbError::IdentityMismatch {
                reason: "environment_mismatch",
                expected: expected_env.as_str().to_owned(),
                actual: environment,
            });
        }
        if db_account_id != expected_account.as_str() {
            return Err(IntentDbError::IdentityMismatch {
                reason: "account_mismatch",
                expected: expected_account.as_str().to_owned(),
                actual: db_account_id,
            });
        }
    }

    Ok(DbMetaRow {
        format_version: actual_version,
        environment,
        account_id: db_account_id,
        owner_epoch,
        restored_requires_reconcile: restored != 0,
        last_backup_ms: last_backup_ms.and_then(|v| u64::try_from(v).ok()),
    })
}

/// Initializes a brand-new SQLite intent database in a single atomic `BEGIN IMMEDIATE` transaction.
pub(super) fn initialize_new_db_in_single_tx(
    conn: &mut Connection,
    environment: Environment,
    account_id: AccountId,
) -> Result<DbMetaRow, IntentDbError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|source| IntentDbError::Sqlite {
            context: "failed to begin schema initialization transaction".into(),
            source,
        })?;

    tx.execute_batch(CLEAN_CREATE_SCHEMA_SQL)
        .map_err(|source| IntentDbError::Sqlite {
            context: "failed to execute clean schema DDL".into(),
            source,
        })?;

    tx.execute(
        "INSERT INTO db_meta (
            id, format_version, environment, account_id, owner_epoch, restored_requires_reconcile
         ) VALUES (1, ?1, ?2, ?3, 1, 0)",
        params![
            i64::from(CURRENT_FORMAT_VERSION),
            environment.as_str(),
            account_id.as_str(),
        ],
    )
    .map_err(|source| IntentDbError::Sqlite {
        context: "failed to initialize db_meta singleton row".into(),
        source,
    })?;

    tx.commit().map_err(|source| IntentDbError::Sqlite {
        context: "failed to commit schema initialization transaction".into(),
        source,
    })?;

    Ok(DbMetaRow {
        format_version: CURRENT_FORMAT_VERSION,
        environment: environment.as_str().to_owned(),
        account_id: account_id.as_str().to_owned(),
        owner_epoch: 1,
        restored_requires_reconcile: false,
        last_backup_ms: None,
    })
}
