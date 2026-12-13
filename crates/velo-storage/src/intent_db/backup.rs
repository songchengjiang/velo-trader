use std::{
    collections::HashSet,
    ffi::OsStr,
    fs, io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::Duration,
};

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, TransactionBehavior, backup::Backup, params,
};
use velo_command::data_dir::{
    backups_dir_in, ensure_private_dir, ensure_private_file,
    pre_migration_backup_filename_for_stem, pre_migration_backup_prefix_for_stem,
};

use super::{
    IntentDbError, VeloIntentDatabase, current_unix_ms,
    lock::{
        DbFileLock, DbLockError, DbPathError, ResolvedDbPath,
        check_db_and_sidecars_not_hard_linked, db_parent_dir, resolve_canonical_db_path,
        same_resolved_db_path, sqlite_sidecar_path, validate_db_file_path,
    },
    migration::{
        CURRENT_SCHEMA_VERSION, MIGRATIONS, MigrationStep, apply_pending_migrations_in_tx,
        inspect_connection_schema_version, migration_checksum,
    },
    writer::DbCommand,
};

/// Number of most recent pre-migration backups retained per database stem.
pub const PRE_MIGRATION_BACKUP_RETENTION: usize = 10;

/// Receipt returned after an integrity-verified online SQLite backup completes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbBackupReceipt {
    pub backup_path: PathBuf,
    pub schema_version: u32,
    pub created_at_ms: u64,
    pub bytes: u64,
}

/// Receipt returned after a validated atomic restore into a target SQLite path completes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbRestoreReceipt {
    pub target_path: PathBuf,
    pub backup_path: PathBuf,
    pub schema_version: u32,
    pub previous_owner_epoch: u64,
    pub new_owner_epoch: u64,
    pub restored_requires_reconcile: bool,
}

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

impl VeloIntentDatabase {
    /// Creates an integrity-verified online SQLite backup snapshot at `dest_path`.
    ///
    /// Flushes all previously enqueued FIFO writes first, copies the live database via
    /// `rusqlite::backup::Backup` into a unique temp file alongside `dest_path`, runs
    /// `PRAGMA integrity_check(1)` and schema verification on the temp copy, syncs to disk
    /// with private permissions (`0o600` on Unix), and atomically replaces `dest_path` ONLY
    /// after verification passes. Any failure removes the temp file and leaves any existing
    /// valid `dest_path` untouched.
    ///
    /// # Errors
    ///
    /// Returns [`IntentDbError`] if flushing, copying, verification, or replacement fails.
    pub fn backup_to(&self, dest_path: &Path) -> Result<DbBackupReceipt, IntentDbError> {
        self.backup_to_inner(
            dest_path,
            None::<fn(&Path) -> Result<(), String>>,
            None::<fn(&Path) -> Result<(), String>>,
        )
    }

    /// Test hook allowing integration tests to inject a failure after writing the temporary
    /// backup file and before destination consolidation / atomic replacement to prove existing
    /// valid backups stay untouched.
    #[doc(hidden)]
    pub fn backup_to_with_hook_for_test<F>(
        &self,
        dest_path: &Path,
        post_copy_hook: F,
    ) -> Result<DbBackupReceipt, IntentDbError>
    where
        F: FnOnce(&Path) -> Result<(), String>,
    {
        self.backup_to_inner(
            dest_path,
            Some(post_copy_hook),
            None::<fn(&Path) -> Result<(), String>>,
        )
    }

    /// Test hook allowing integration tests to inspect filesystem state or simulate a crash
    /// (`SIGKILL` bypassing `Drop`) immediately AFTER destination WAL->DELETE consolidation and
    /// right BEFORE the final atomic `staged -> dest_path` publish rename.
    #[doc(hidden)]
    pub fn backup_to_with_before_publish_hook_for_test<B>(
        &self,
        dest_path: &Path,
        before_publish_hook: B,
    ) -> Result<DbBackupReceipt, IntentDbError>
    where
        B: FnOnce(&Path) -> Result<(), String>,
    {
        self.backup_to_inner(
            dest_path,
            None::<fn(&Path) -> Result<(), String>>,
            Some(before_publish_hook),
        )
    }

    fn backup_to_inner<F, B>(
        &self,
        dest_path: &Path,
        post_copy_hook: Option<F>,
        before_publish_hook: Option<B>,
    ) -> Result<DbBackupReceipt, IntentDbError>
    where
        F: FnOnce(&Path) -> Result<(), String>,
        B: FnOnce(&Path) -> Result<(), String>,
    {
        let Some(src_resolved) = self.inner.resolved_path.as_ref() else {
            return Err(IntentDbError::BackupFailed {
                dest_path: dest_path.to_path_buf(),
                detail: "cannot create file backup of an in-memory SQLite database".into(),
            });
        };
        check_db_and_sidecars_not_hard_linked(&src_resolved.canonical_path, "source database file")
            .map_err(|err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: src_resolved.canonical_path.clone(),
                    detail,
                },
                DbPathError::Symlink(detail) | DbPathError::NotRegularFile(detail) => {
                    IntentDbError::BackupFailed {
                        dest_path: dest_path.to_path_buf(),
                        detail,
                    }
                }
                DbPathError::Io(e) => IntentDbError::BackupFailed {
                    dest_path: dest_path.to_path_buf(),
                    detail: format!(
                        "cannot inspect source database '{}': {e}",
                        src_resolved.canonical_path.display()
                    ),
                },
            })?;
        let dest_resolved =
            resolve_canonical_db_path(dest_path, true).map_err(|err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: dest_path.to_path_buf(),
                    detail,
                },
                DbPathError::Symlink(detail) | DbPathError::NotRegularFile(detail) => {
                    IntentDbError::BackupFailed {
                        dest_path: dest_path.to_path_buf(),
                        detail,
                    }
                }
                DbPathError::Io(e) => IntentDbError::BackupFailed {
                    dest_path: dest_path.to_path_buf(),
                    detail: format!(
                        "cannot prepare backup destination '{}': {e}",
                        dest_path.display()
                    ),
                },
            })?;
        if same_resolved_db_path(src_resolved, &dest_resolved) {
            return Err(IntentDbError::BackupFailed {
                dest_path: dest_path.to_path_buf(),
                detail: "refusing to back up database onto its own live path".into(),
            });
        }
        // Flush all pending FIFO writes so the snapshot includes every committed intent.
        self.flush_writes()
            .map_err(|err| IntentDbError::BackupFailed {
                dest_path: dest_path.to_path_buf(),
                detail: format!("failed to flush pending writes before backup: {err}"),
            })?;

        let schema_version = self.inner.health.schema_version;
        let bytes = online_backup_file_to_dest(
            src_resolved,
            &dest_resolved,
            Some((schema_version, MIGRATIONS)),
            false,
            post_copy_hook,
            before_publish_hook,
        )
        .map_err(|err| match err {
            BackupOpError::InUse(detail) => IntentDbError::DatabaseInUse {
                path: dest_resolved.canonical_path.clone(),
                detail,
            },
            BackupOpError::InvalidPath(path, detail) => IntentDbError::InvalidPath { path, detail },
            BackupOpError::Failed(detail) => IntentDbError::BackupFailed {
                dest_path: dest_path.to_path_buf(),
                detail,
            },
        })?;

        let created_at_ms = current_unix_ms();
        let backup_path_str = dest_path.to_string_lossy().into_owned();
        let (reply, rx) = mpsc::sync_channel(1);
        if self
            .send_cmd(DbCommand::RecordBackupMeta {
                ts_ms: created_at_ms,
                backup_path: backup_path_str,
                reply,
            })
            .is_ok()
        {
            let _ = rx.recv();
        }
        *self
            .inner
            .health
            .last_backup_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(created_at_ms);

        Ok(DbBackupReceipt {
            backup_path: dest_path.to_path_buf(),
            schema_version,
            created_at_ms,
            bytes,
        })
    }

    /// Validates `backup_path` read-only, acquires the shared exclusive database ownership lock on
    /// `target_path`, establishes a strict target `owner_epoch` floor, stages a migrated
    /// `DELETE`-mode copy with strictly incremented `owner_epoch` (guarded against SQLite
    /// `i64::MAX` exhaustion) and `restored_requires_reconcile = 1`, verifies integrity,
    /// consolidates any existing target WAL/journal into self-contained `DELETE` mode in place so
    /// neither a pre-publication nor a post-publication crash can discard committed WAL writes or
    /// replay stale sidecars, and atomically replaces `target_path`.
    ///
    /// # Errors
    ///
    /// Returns [`IntentDbError::DatabaseInUse`], [`IntentDbError::RestoreFailed`],
    /// [`IntentDbError::RestoreTargetUnreadable`], or [`IntentDbError::OwnerEpochExhausted`].
    pub fn restore_from_backup(
        backup_path: &Path,
        target_path: &Path,
    ) -> Result<DbRestoreReceipt, IntentDbError> {
        Self::restore_from_backup_inner(
            backup_path,
            target_path,
            None::<fn(&Path) -> Result<(), String>>,
            None::<fn(&Path)>,
        )
    }

    /// Test hook allowing integration tests to inspect filesystem state or simulate a crash
    /// (`SIGKILL` bypassing `Drop`) immediately AFTER target WAL->DELETE consolidation (while
    /// `DbFileLock` is held) and right BEFORE the final atomic `staged -> target_path` publish
    /// rename.
    #[doc(hidden)]
    pub fn restore_from_backup_with_before_publish_hook_for_test<B>(
        backup_path: &Path,
        target_path: &Path,
        before_publish_hook: B,
    ) -> Result<DbRestoreReceipt, IntentDbError>
    where
        B: FnOnce(&Path) -> Result<(), String>,
    {
        Self::restore_from_backup_inner(
            backup_path,
            target_path,
            Some(before_publish_hook),
            None::<fn(&Path)>,
        )
    }

    /// Test hook allowing integration tests to inspect filesystem state at the exact interruption
    /// boundary immediately after publishing `target_path`.
    #[doc(hidden)]
    pub fn restore_from_backup_with_after_publish_hook_for_test<F>(
        backup_path: &Path,
        target_path: &Path,
        after_publish_hook: F,
    ) -> Result<DbRestoreReceipt, IntentDbError>
    where
        F: FnOnce(&Path),
    {
        Self::restore_from_backup_inner(
            backup_path,
            target_path,
            None::<fn(&Path) -> Result<(), String>>,
            Some(after_publish_hook),
        )
    }

    fn restore_from_backup_inner<B, F>(
        backup_path: &Path,
        target_path: &Path,
        before_publish_hook: Option<B>,
        after_publish_hook: Option<F>,
    ) -> Result<DbRestoreReceipt, IntentDbError>
    where
        B: FnOnce(&Path) -> Result<(), String>,
        F: FnOnce(&Path),
    {
        let restore_err = |detail: String| IntentDbError::RestoreFailed {
            backup_path: backup_path.to_path_buf(),
            target_path: target_path.to_path_buf(),
            detail,
        };

        // 0. Validate both filename paths BEFORE touching the filesystem (rejecting Windows
        //    path aliases like trailing `.`, trailing `' '`, or `:` without creating dirs).
        validate_db_file_path(backup_path).map_err(|detail| IntentDbError::InvalidPath {
            path: backup_path.to_path_buf(),
            detail,
        })?;
        validate_db_file_path(target_path).map_err(|detail| IntentDbError::InvalidPath {
            path: target_path.to_path_buf(),
            detail,
        })?;

        // 1. Resolve canonical backup_path and validate it exists as a non-empty regular file.
        let backup_resolved =
            resolve_canonical_db_path(backup_path, false).map_err(|err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: backup_path.to_path_buf(),
                    detail,
                },
                DbPathError::Symlink(_) | DbPathError::NotRegularFile(_) => {
                    restore_err("backup path must be a regular non-symlink file".into())
                }
                DbPathError::Io(e) => restore_err(format!("cannot inspect backup file: {e}")),
            })?;
        let backup_canonical = backup_resolved.canonical_path.as_path();
        check_db_and_sidecars_not_hard_linked(backup_canonical, "backup database file").map_err(
            |err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: backup_path.to_path_buf(),
                    detail,
                },
                DbPathError::Symlink(_) | DbPathError::NotRegularFile(_) => {
                    restore_err("backup path must be a regular non-symlink file".into())
                }
                DbPathError::Io(e) => restore_err(format!("cannot inspect backup file: {e}")),
            },
        )?;
        let backup_meta = fs::symlink_metadata(backup_canonical)
            .map_err(|e| restore_err(format!("cannot inspect backup file: {e}")))?;
        if backup_meta.file_type().is_symlink() || !backup_meta.is_file() {
            return Err(restore_err(
                "backup path must be a regular non-symlink file".into(),
            ));
        }
        if backup_meta.len() == 0 {
            return Err(restore_err("backup file is empty".into()));
        }

        // Fail-closed read-only integrity + schema version + checksum validation on backup_path.
        let backup_version =
            inspect_existing_db_readonly(backup_canonical, MIGRATIONS, CURRENT_SCHEMA_VERSION)
                .map_err(|e| restore_err(e.to_string()))?;
        if backup_version == 0 {
            return Err(restore_err(
                "backup file does not contain Velo intent database tables".into(),
            ));
        }

        // Resolve canonical target_path (refusing symlinks/directories, preparing target dir).
        let target_resolved =
            resolve_canonical_db_path(target_path, true).map_err(|err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: target_path.to_path_buf(),
                    detail,
                },
                DbPathError::Symlink(_) => restore_err("refusing to restore over a symlink".into()),
                DbPathError::NotRegularFile(_) => {
                    restore_err("refusing to restore over a directory".into())
                }
                DbPathError::Io(e) => restore_err(format!("cannot prepare target path: {e}")),
            })?;
        if same_resolved_db_path(&backup_resolved, &target_resolved) {
            return Err(restore_err(
                "refusing to restore database onto its own backup path".into(),
            ));
        }
        let target_canonical = target_resolved.canonical_path.as_path();
        let target_parent = db_parent_dir(target_canonical);

        // 2. Acquire the shared exclusive ownership lock on target_path (`<canonical>.velo.lock`
        //    + in-process registry) BEFORE inspecting target_path, consolidating sidecars, or
        //    publishing. Fails closed with `db_locked` if any live `VeloIntentDatabase` handle or
        //    concurrent maintenance operation holds it.
        let _op_lock =
            DbFileLock::try_acquire_exclusive(&target_resolved).map_err(|err| match err {
                DbLockError::InUse(detail) => IntentDbError::DatabaseInUse {
                    path: target_resolved.canonical_path.clone(),
                    detail,
                },
                DbLockError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: target_resolved.canonical_path.clone(),
                    detail,
                },
                DbLockError::InvalidLockFile(detail) => restore_err(detail),
                DbLockError::Io(e) => restore_err(format!("failed to acquire exclusive lock: {e}")),
            })?;

        // Re-verify backup source link count under the restore lock before opening SQLite.
        check_db_and_sidecars_not_hard_linked(backup_canonical, "backup database file").map_err(
            |err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: backup_path.to_path_buf(),
                    detail,
                },
                DbPathError::Symlink(_) | DbPathError::NotRegularFile(_) => {
                    restore_err("backup path must be a regular non-symlink file".into())
                }
                DbPathError::Io(e) => restore_err(format!("cannot inspect backup file: {e}")),
            },
        )?;

        // Establish strict target owner_epoch floor (stages hot -journal/-wal in a private temp
        // dir so SQLite recovers the true committed epoch without mutating live files; fails
        // closed on corrupt/unreadable existing targets instead of guessing 0).
        let target_existing_epoch = read_target_owner_epoch_strict(target_canonical)?;

        // 3. Stage clean copy of backup_path into a unique temp file in target_parent.
        let staged_path = unique_temp_path(target_parent, target_canonical, "restore");
        let mut guard = TempFileGuard::new(staged_path.clone());
        ensure_private_file(&staged_path)
            .map_err(|e| restore_err(format!("cannot create staged restore file: {e}")))?;

        let (previous_owner_epoch, new_owner_epoch) = {
            let src = open_source_db_for_readonly_or_staged_recovery(backup_canonical, true)
                .map_err(|e| restore_err(format!("cannot open backup read-only: {e}")))?;

            let mut staged_conn = Connection::open(&staged_path)
                .map_err(|e| restore_err(format!("cannot open staged restore DB: {e}")))?;
            staged_conn
                .busy_timeout(Duration::from_secs(5))
                .map_err(|e| restore_err(format!("failed to set staged busy_timeout: {e}")))?;

            {
                let backup = Backup::new(&src.conn, &mut staged_conn)
                    .map_err(|e| restore_err(format!("SQLite backup init failed: {e}")))?;
                backup
                    .run_to_completion(64, Duration::from_millis(5), None)
                    .map_err(|e| restore_err(format!("SQLite backup copy failed: {e}")))?;
            }
            drop(src);

            // Upgrade staged copy to CURRENT_SCHEMA_VERSION if backup was v1.
            let tx = staged_conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| restore_err(format!("failed to start staged restore tx: {e}")))?;
            let now_ms = i64::try_from(current_unix_ms()).unwrap_or(i64::MAX);
            if backup_version < CURRENT_SCHEMA_VERSION {
                apply_pending_migrations_in_tx(
                    &tx,
                    backup_version,
                    CURRENT_SCHEMA_VERSION,
                    MIGRATIONS,
                    now_ms,
                )
                .map_err(|e| restore_err(e.to_string()))?;
            }
            tx.execute(
                "INSERT OR IGNORE INTO db_meta (id, owner_epoch, restored_requires_reconcile)
                 VALUES (1, 1, 0)",
                [],
            )
            .map_err(|e| restore_err(format!("failed to initialize staged db_meta: {e}")))?;
            let raw_backup_epoch: i64 = tx
                .query_row("SELECT owner_epoch FROM db_meta WHERE id = 1", [], |row| {
                    row.get(0)
                })
                .map_err(|e| restore_err(format!("failed to read staged owner_epoch: {e}")))?;
            let backup_epoch = u64::try_from(raw_backup_epoch).map_err(|_| {
                restore_err(format!(
                    "backup contains invalid negative owner_epoch ({raw_backup_epoch})"
                ))
            })?;
            let floor = target_existing_epoch.max(backup_epoch);
            let next_u64 = floor
                .checked_add(1)
                .ok_or(IntentDbError::OwnerEpochExhausted { floor })?;
            let next_i64 = i64::try_from(next_u64)
                .map_err(|_| IntentDbError::OwnerEpochExhausted { floor })?;
            tx.execute(
                "UPDATE db_meta SET owner_epoch = ?1, restored_requires_reconcile = 1 WHERE id = 1",
                params![next_i64],
            )
            .map_err(|e| restore_err(format!("failed to update staged db_meta: {e}")))?;
            tx.commit()
                .map_err(|e| restore_err(format!("failed to commit staged restore tx: {e}")))?;

            // Keep restored image as a clean single-file DELETE-mode SQLite file before move.
            switch_connection_to_delete_journal_mode(&staged_conn).map_err(restore_err)?;
            verify_integrity_check(&staged_conn, &staged_path)
                .map_err(|e| restore_err(e.to_string()))?;
            (floor, next_u64)
        };

        // Ensure staged copy is synced and private before touching any live target files.
        remove_sqlite_sidecars(&staged_path);
        sync_and_secure_file(&staged_path)
            .map_err(|e| restore_err(format!("failed to sync staged restore file: {e}")))?;

        // 4. Crash-safe pre-publication transition: pre-flight check sidecars, consolidate any
        //    existing target WAL/journal into self-contained `DELETE` mode in place and `fsync`
        //    it so ZERO live sidecars remain BEFORE renaming `staged_path -> target_canonical`.
        //    - Crash before consolidation: original `target_canonical` + sidecars recover 100% of WAL.
        //    - Crash after consolidation, before rename: `target_canonical` ALREADY holds 100% of
        //      committed WAL writes durably in self-contained `DELETE` mode with zero sidecars.
        //    - Crash after rename: ZERO live sidecars exist, so new restored DB opens cleanly.
        consolidate_dest_and_clear_sidecars(target_canonical).map_err(restore_err)?;

        if let Some(hook) = before_publish_hook {
            hook(target_canonical).map_err(restore_err)?;
        }

        fs::rename(&staged_path, target_canonical)
            .map_err(|e| restore_err(format!("atomic replace of target DB failed: {e}")))?;
        guard.disarm();
        sync_dir_best_effort(target_parent);

        if let Some(hook) = after_publish_hook {
            hook(target_canonical);
        }

        Ok(DbRestoreReceipt {
            target_path: target_path.to_path_buf(),
            backup_path: backup_path.to_path_buf(),
            schema_version: CURRENT_SCHEMA_VERSION,
            previous_owner_epoch,
            new_owner_epoch,
            restored_requires_reconcile: true,
        })
    }
}

pub(super) struct PreMigrationBackupInfo {
    pub(super) path: PathBuf,
    pub(super) ts_ms: u64,
}

struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
            remove_sqlite_sidecars(&self.path);
        }
    }
}

fn remove_sqlite_sidecars(base: &Path) {
    for suffix in ["-wal", "-shm", "-journal"] {
        let _ = fs::remove_file(sqlite_sidecar_path(base, suffix));
    }
}

fn unique_temp_path(parent: &Path, target: &Path, tag: &str) -> PathBuf {
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy())
        .unwrap_or_else(|| std::borrow::Cow::Borrowed("velo.sqlite3"));
    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    parent.join(format!(".{name}.{tag}.{}.{seq}.tmp", std::process::id()))
}

pub(super) fn default_backup_dir_for_db(db_path: &Path) -> PathBuf {
    if let Some(parent) = db_path.parent()
        && parent.file_name() == Some(OsStr::new("state"))
        && let Some(data_root) = parent.parent()
    {
        return backups_dir_in(data_root);
    }
    if let Some(override_dir) = std::env::var_os("VELO_DATA_DIR").filter(|v| !v.is_empty()) {
        return backups_dir_in(&PathBuf::from(override_dir));
    }
    db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .join("backups")
}

fn sync_and_secure_file(path: &Path) -> io::Result<()> {
    ensure_private_file(path)?;
    let file = fs::OpenOptions::new().read(true).write(true).open(path)?;
    file.sync_all()?;
    Ok(())
}

fn sync_dir_best_effort(dir: &Path) {
    #[cfg(unix)]
    {
        if let Ok(file) = fs::File::open(dir) {
            let _ = file.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}

pub(super) fn verify_integrity_check(conn: &Connection, path: &Path) -> Result<(), IntentDbError> {
    let result: String = conn
        .query_row("PRAGMA integrity_check(1)", [], |row| row.get(0))
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: err.to_string(),
        })?;
    if !result.eq_ignore_ascii_case("ok") {
        return Err(IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: result,
        });
    }
    Ok(())
}

fn list_table_names(conn: &Connection, path: &Path) -> Result<HashSet<String>, IntentDbError> {
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: err.to_string(),
        })?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: err.to_string(),
        })?;
    let mut names = HashSet::new();
    for row in rows {
        names.insert(row.map_err(|err| IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: err.to_string(),
        })?);
    }
    Ok(names)
}

struct OpenedSourceDb {
    conn: Connection,
    _staged_dir: Option<tempfile::TempDir>,
}

enum BackupOpError {
    InUse(String),
    InvalidPath(PathBuf, String),
    Failed(String),
}

fn file_has_sqlite_header(path: &Path) -> bool {
    let Ok(mut file) = fs::File::open(path) else {
        return false;
    };
    let mut header = [0u8; 16];
    io::Read::read_exact(&mut file, &mut header).is_ok() && &header == b"SQLite format 3\0"
}

fn file_has_wal_header(path: &Path) -> bool {
    let Ok(mut file) = fs::File::open(path) else {
        return false;
    };
    let mut header = [0u8; 20];
    if io::Read::read_exact(&mut file, &mut header).is_err() {
        return false;
    }
    &header[..16] == b"SQLite format 3\0" && (header[18] == 2 || header[19] == 2)
}

fn preflight_check_regular_writable_removable(path: &Path, label: &str) -> Result<(), String> {
    let meta = fs::symlink_metadata(path)
        .map_err(|e| format!("failed to inspect {label} '{}': {e}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(format!(
            "refusing to modify non-regular {label} '{}'",
            path.display()
        ));
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_READ_DATA: u32 = 0x0001;
        const FILE_WRITE_DATA: u32 = 0x0002;
        const DELETE: u32 = 0x0001_0000;
        // Exclusive open requiring read + write + delete access fails closed BEFORE modifying any
        // byte of `dest_path` if ANY external handle keeps the file open (even read-only without
        // FILE_SHARE_DELETE).
        fs::OpenOptions::new()
            .access_mode(FILE_READ_DATA | FILE_WRITE_DATA | DELETE)
            .share_mode(0)
            .open(path)
            .map_err(|e| {
                format!(
                    "{label} '{}' is locked or cannot be modified/removed before publish: {e}",
                    path.display()
                )
            })?;
    }
    #[cfg(not(windows))]
    {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| {
                format!(
                    "{label} '{}' cannot be opened read-write before publish: {e}",
                    path.display()
                )
            })?;
    }
    Ok(())
}

fn any_sqlite_sidecar_exists(base: &Path) -> Result<bool, String> {
    for suffix in ["-journal", "-wal", "-shm"] {
        let sidecar = sqlite_sidecar_path(base, suffix);
        match fs::symlink_metadata(&sidecar) {
            Ok(_) => return Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(format!(
                    "failed to inspect sidecar '{}': {e}",
                    sidecar.display()
                ));
            }
        }
    }
    Ok(false)
}

/// Crash-safe pre-publication transition called strictly under `DbFileLock` on `dest_path`.
///
/// 1. Pre-flight validates `dest_path` (if present) and every existing sidecar (`-journal`, `-wal`,
///    `-shm`) BEFORE mutating any byte of `dest_path`, failing closed on symlinks/directories or
///    externally locked sidecars.
/// 2. If `dest_path` is an existing non-empty valid SQLite DB with any sidecars present, opens
///    `dest_path` directly in place, recovers any hot rollback journal or uncheckpointed WAL,
///    runs `PRAGMA wal_checkpoint(TRUNCATE)` verifying full completion (`busy == 0` and
///    `checkpointed == log` whenever `log >= 0`), switches `PRAGMA journal_mode = DELETE`, closes
///    the connection, and calls `sync_all()` on `dest_path`.
/// 3. Verifies ZERO SQLite sidecars (`-journal`, `-wal`, `-shm`) remain next to `dest_path` before
///    the caller performs the final atomic `fs::rename(&staged, dest_path)`.
///
/// As a result, a crash at ANY point before `fs::rename` preserves 100% of committed WAL writes
/// durably inside `dest_path`, and a crash at ANY point after `fs::rename` sees zero stale
/// sidecars next to the published replacement file.
fn consolidate_dest_and_clear_sidecars(dest_path: &Path) -> Result<(), String> {
    let (dest_exists, dest_len) = match fs::symlink_metadata(dest_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(format!(
                    "refusing to replace non-regular destination '{}'",
                    dest_path.display()
                ));
            }
            (true, meta.len())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => (false, 0),
        Err(e) => {
            return Err(format!(
                "failed to inspect destination '{}': {e}",
                dest_path.display()
            ));
        }
    };

    let has_sidecars = any_sqlite_sidecar_exists(dest_path)?;
    if !has_sidecars {
        if dest_exists {
            preflight_check_regular_writable_removable(dest_path, "destination database")?;
        }
        return Ok(());
    }

    // Step 1: Pre-flight verify EVERY existing sidecar AND dest_path BEFORE modifying any byte!
    for suffix in ["-journal", "-wal", "-shm"] {
        let sidecar = sqlite_sidecar_path(dest_path, suffix);
        match fs::symlink_metadata(&sidecar) {
            Ok(_) => preflight_check_regular_writable_removable(&sidecar, "sidecar")?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(format!(
                    "failed to inspect sidecar '{}': {e}",
                    sidecar.display()
                ));
            }
        }
    }
    if dest_exists {
        preflight_check_regular_writable_removable(dest_path, "destination database")?;
    }

    // Step 2: Consolidate existing valid SQLite destination into self-contained `DELETE` mode
    //         in place, or remove stale sidecars if destination is missing/empty/non-SQLite.
    if dest_exists && dest_len > 0 && file_has_sqlite_header(dest_path) {
        let was_wal = file_has_wal_header(dest_path);
        {
            let conn = Connection::open(dest_path).map_err(|e| {
                format!(
                    "failed to open destination '{}' for WAL->DELETE consolidation: {e}",
                    dest_path.display()
                )
            })?;
            conn.busy_timeout(Duration::from_secs(5)).map_err(|e| {
                format!("failed to set busy_timeout during destination consolidation: {e}")
            })?;

            // Trigger SQLite atomic recovery (hot rollback -journal or uncheckpointed -wal
            // without -shm) before checkpointing and mode transition.
            let _: i64 = conn
                .query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get(0))
                .map_err(|e| {
                    format!(
                        "failed to recover destination '{}' before publish: {e}",
                        dest_path.display()
                    )
                })?;

            let (busy, log, checkpointed): (i64, i64, i64) = conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .map_err(|e| {
                    format!(
                        "failed to checkpoint destination WAL '{}': {e}",
                        dest_path.display()
                    )
                })?;
            if busy != 0 {
                return Err(format!(
                    "destination WAL checkpoint was busy for '{}' (busy={busy}, log={log}, checkpointed={checkpointed})",
                    dest_path.display()
                ));
            }
            if log >= 0 && checkpointed != log {
                return Err(format!(
                    "destination WAL checkpoint was incomplete for '{}' (log={log}, checkpointed={checkpointed})",
                    dest_path.display()
                ));
            }

            let mode: String = conn
                .pragma_update_and_check(None, "journal_mode", "DELETE", |row| row.get(0))
                .map_err(|e| {
                    format!(
                        "failed to switch destination '{}' journal_mode to DELETE: {e}",
                        dest_path.display()
                    )
                })?;
            if !mode.eq_ignore_ascii_case("delete") {
                return Err(format!(
                    "expected destination '{}' journal_mode=DELETE before publish, got {mode}",
                    dest_path.display()
                ));
            }

            // If a stale -journal sat beside a WAL-mode DB, SQLite ignored it while in WAL mode;
            // execute a read now that the DB is in DELETE mode so SQLite cleans up any stale
            // rollback journal cleanly.
            let journal_path = sqlite_sidecar_path(dest_path, "-journal");
            if fs::symlink_metadata(&journal_path).is_ok() {
                let _: i64 = conn
                    .query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get(0))
                    .map_err(|e| {
                        format!(
                            "failed to verify destination '{}' after DELETE transition: {e}",
                            dest_path.display()
                        )
                    })?;
            }
        }

        // Durably flush consolidated main DB file before touching any remaining stray sidecars.
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(dest_path)
            .map_err(|e| {
                format!(
                    "failed to open consolidated destination '{}' for fsync: {e}",
                    dest_path.display()
                )
            })?;
        file.sync_all().map_err(|e| {
            format!(
                "failed to fsync consolidated destination '{}': {e}",
                dest_path.display()
            )
        })?;
        drop(file);

        if file_has_wal_header(dest_path) {
            return Err(format!(
                "destination '{}' still has WAL header after DELETE consolidation",
                dest_path.display()
            ));
        }

        let journal_path = sqlite_sidecar_path(dest_path, "-journal");
        if fs::symlink_metadata(&journal_path).is_ok() {
            return Err(format!(
                "destination rollback journal '{}' still exists after DELETE consolidation",
                journal_path.display()
            ));
        }

        let wal_path = sqlite_sidecar_path(dest_path, "-wal");
        if fs::symlink_metadata(&wal_path).is_ok() {
            if was_wal {
                return Err(format!(
                    "destination WAL '{}' still exists after WAL->DELETE consolidation",
                    wal_path.display()
                ));
            }
            // Destination was already in DELETE mode (never used -wal), so this is a stray file
            // with zero committed WAL frames for `dest_path`.
            fs::remove_file(&wal_path).map_err(|e| {
                format!(
                    "failed to remove stray WAL '{}' next to DELETE-mode destination: {e}",
                    wal_path.display()
                )
            })?;
        }

        let shm_path = sqlite_sidecar_path(dest_path, "-shm");
        if fs::symlink_metadata(&shm_path).is_ok() {
            // Only remove an orphan -shm once `dest_path` is confirmed self-contained DELETE mode
            // with neither -wal nor -journal present.
            fs::remove_file(&shm_path).map_err(|e| {
                format!(
                    "failed to remove orphan SHM '{}' after DELETE consolidation: {e}",
                    shm_path.display()
                )
            })?;
        }
    } else {
        // Missing, 0-byte, or non-SQLite garbage destination: no committed SQLite WAL writes exist
        // to preserve, so remove any stale sidecars after pre-flight verification.
        for suffix in ["-journal", "-wal", "-shm"] {
            let sidecar = sqlite_sidecar_path(dest_path, suffix);
            match fs::remove_file(&sidecar) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(format!(
                        "failed to remove stale sidecar '{}' before publish: {e}",
                        sidecar.display()
                    ));
                }
            }
        }
    }

    // Step 3: Final invariant check — ZERO sidecars may exist before atomic publish rename.
    for suffix in ["-journal", "-wal", "-shm"] {
        let sidecar = sqlite_sidecar_path(dest_path, suffix);
        match fs::symlink_metadata(&sidecar) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Ok(_) => {
                return Err(format!(
                    "sidecar '{}' still exists before atomic publish",
                    sidecar.display()
                ));
            }
            Err(e) => {
                return Err(format!(
                    "failed to verify removal of sidecar '{}': {e}",
                    sidecar.display()
                ));
            }
        }
    }

    let parent = dest_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    sync_dir_best_effort(parent);
    Ok(())
}

fn needs_staged_recovery(path: &Path) -> bool {
    let journal_path = sqlite_sidecar_path(path, "-journal");
    if fs::symlink_metadata(&journal_path).is_ok_and(|meta| meta.is_file()) {
        return true;
    }
    let wal_path = sqlite_sidecar_path(path, "-wal");
    let has_nonempty_wal =
        fs::symlink_metadata(&wal_path).is_ok_and(|meta| meta.is_file() && meta.len() > 0);
    if has_nonempty_wal {
        return true;
    }
    let shm_path = sqlite_sidecar_path(path, "-shm");
    file_has_wal_header(path) && !shm_path.exists()
}

/// Opens `path` read-only when possible, or stages `(db + -journal + -wal)` into a private
/// temporary directory when `allow_staged` is true and the database has a hot rollback `-journal`,
/// an unrecovered `-wal`, or a WAL header without `-shm`. Staging allows SQLite to perform genuine
/// hot-journal rollback and WAL recovery cleanly while keeping the original live files 100%
/// byte-for-byte untouched.
fn open_source_db_for_readonly_or_staged_recovery(
    path: &Path,
    allow_staged: bool,
) -> Result<OpenedSourceDb, String> {
    if allow_staged && needs_staged_recovery(path) {
        let staged_dir = tempfile::Builder::new()
            .prefix("velo-db-stage-")
            .tempdir()
            .map_err(|e| format!("failed to create recovery staging directory: {e}"))?;
        ensure_private_dir(staged_dir.path())
            .map_err(|e| format!("failed to secure recovery staging directory: {e}"))?;

        let staged_db = staged_dir.path().join("staged.sqlite3");
        fs::copy(path, &staged_db)
            .map_err(|e| format!("failed to stage database file '{}': {e}", path.display()))?;
        ensure_private_file(&staged_db)
            .map_err(|e| format!("failed to secure staged database file: {e}"))?;

        let journal_path = sqlite_sidecar_path(path, "-journal");
        if let Ok(journal_meta) = fs::symlink_metadata(&journal_path)
            && journal_meta.is_file()
        {
            let staged_journal = sqlite_sidecar_path(&staged_db, "-journal");
            fs::copy(&journal_path, &staged_journal).map_err(|e| {
                format!(
                    "failed to stage rollback journal '{}': {e}",
                    journal_path.display()
                )
            })?;
            ensure_private_file(&staged_journal)
                .map_err(|e| format!("failed to secure staged rollback journal: {e}"))?;
        }

        let wal_path = sqlite_sidecar_path(path, "-wal");
        if let Ok(wal_meta) = fs::symlink_metadata(&wal_path)
            && wal_meta.is_file()
        {
            let staged_wal = sqlite_sidecar_path(&staged_db, "-wal");
            fs::copy(&wal_path, &staged_wal)
                .map_err(|e| format!("failed to stage WAL file '{}': {e}", wal_path.display()))?;
            ensure_private_file(&staged_wal)
                .map_err(|e| format!("failed to secure staged WAL file: {e}"))?;
        }
        // Intentionally omit any stale `-shm` so SQLite cleanly rebuilds WAL-index from `-wal`.
        let conn = Connection::open(&staged_db)
            .map_err(|e| format!("failed to open staged database for recovery: {e}"))?;
        let _ = conn.busy_timeout(Duration::from_secs(5));
        return Ok(OpenedSourceDb {
            conn,
            _staged_dir: Some(staged_dir),
        });
    }

    let ro_flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, ro_flags)
        .map_err(|e| format!("failed to open SQLite database read-only: {e}"))?;
    let _ = conn.busy_timeout(Duration::from_secs(5));
    Ok(OpenedSourceDb {
        conn,
        _staged_dir: None,
    })
}

fn switch_connection_to_delete_journal_mode(conn: &Connection) -> Result<(), String> {
    let mode: String = conn
        .pragma_update_and_check(None, "journal_mode", "DELETE", |row| row.get(0))
        .map_err(|e| format!("failed to switch backup journal_mode to DELETE: {e}"))?;
    if !mode.eq_ignore_ascii_case("delete") {
        return Err(format!("expected backup journal_mode=DELETE, got {mode}"));
    }
    Ok(())
}

pub(super) fn inspect_existing_db_readonly(
    path: &Path,
    migrations: &[MigrationStep],
    target_version: u32,
) -> Result<u32, IntentDbError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(source) => {
            return Err(IntentDbError::Io {
                context: format!("failed to inspect database path '{}'", path.display()),
                source,
            });
        }
    };
    if meta.file_type().is_symlink() {
        return Err(IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: "refusing to open symlink as SQLite intent database".into(),
        });
    }
    if !meta.is_file() {
        return Err(IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail: "database path is not a regular file".into(),
        });
    }
    if meta.len() == 0 {
        return Ok(0);
    }

    let opened = open_source_db_for_readonly_or_staged_recovery(path, true).map_err(|detail| {
        IntentDbError::IntegrityCheckFailed {
            path: path.to_path_buf(),
            detail,
        }
    })?;
    let conn = &opened.conn;

    verify_integrity_check(conn, path)?;
    let tables = list_table_names(conn, path)?;

    if tables.contains("schema_migrations") {
        let mut stmt = conn
            .prepare("SELECT version, checksum FROM schema_migrations ORDER BY version ASC")
            .map_err(|err| IntentDbError::IntegrityCheckFailed {
                path: path.to_path_buf(),
                detail: format!("failed to query schema_migrations: {err}"),
            })?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|err| IntentDbError::IntegrityCheckFailed {
                path: path.to_path_buf(),
                detail: format!("failed to read schema_migrations: {err}"),
            })?;

        let mut recorded: Vec<(u32, String)> = Vec::new();
        for row in rows {
            let (raw_ver, checksum) = row.map_err(|err| IntentDbError::IntegrityCheckFailed {
                path: path.to_path_buf(),
                detail: format!("corrupt schema_migrations row: {err}"),
            })?;
            let version =
                u32::try_from(raw_ver).map_err(|_| IntentDbError::MigrationChecksumMismatch {
                    version: 0,
                    expected: "positive schema version".into(),
                    actual: raw_ver.to_string(),
                })?;
            recorded.push((version, checksum));
        }

        if recorded.is_empty() {
            return Err(IntentDbError::MigrationChecksumMismatch {
                version: 0,
                expected: "at least one recorded migration row".into(),
                actual: "<empty schema_migrations>".into(),
            });
        }

        let max_version = recorded.iter().map(|(v, _)| *v).max().unwrap_or(0);
        if max_version > target_version {
            return Err(IntentDbError::SchemaVersionTooNew {
                db_version: max_version,
                binary_version: target_version,
            });
        }

        for (version, actual_checksum) in &recorded {
            let Some(step) = migrations.iter().find(|m| m.version == *version) else {
                return Err(IntentDbError::MigrationChecksumMismatch {
                    version: *version,
                    expected: "<unknown migration version>".into(),
                    actual: actual_checksum.clone(),
                });
            };
            let expected = migration_checksum(step.sql);
            if actual_checksum != &expected {
                return Err(IntentDbError::MigrationChecksumMismatch {
                    version: *version,
                    expected,
                    actual: actual_checksum.clone(),
                });
            }
        }
        return Ok(max_version);
    }

    if tables.contains("order_intents")
        || tables.contains("account_risk_settings")
        || tables.contains("native_order_attempts")
    {
        return Ok(1);
    }

    if tables.is_empty() {
        return Ok(0);
    }

    Err(IntentDbError::IntegrityCheckFailed {
        path: path.to_path_buf(),
        detail: "unrecognized SQLite database schema (missing Velo intent tables)".into(),
    })
}

/// Strictly establishes the existing target's committed `owner_epoch` floor under the restore
/// lock.
///
/// - Missing target (`NotFound`) -> `Ok(0)`.
/// - Empty 0-byte target with no non-empty `-journal`/`-wal` -> `Ok(0)`.
/// - Existing DB with hot `-journal` or `-wal` -> staged into a private temp directory so SQLite
///   performs genuine rollback/WAL recovery and returns the exact committed `owner_epoch` without
///   mutating the live target yet.
/// - Valid `v1` DB without `db_meta` -> `Ok(1)`.
/// - Any unreadable, corrupt, unrecognized, or negative-epoch existing target -> FAILS CLOSED with
///   [`IntentDbError::RestoreTargetUnreadable`] (NEVER silently defaults to `0`).
fn read_target_owner_epoch_strict(path: &Path) -> Result<u64, IntentDbError> {
    let target_err = |detail: String| IntentDbError::RestoreTargetUnreadable {
        target_path: path.to_path_buf(),
        detail,
    };

    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(target_err(format!("cannot inspect target path: {e}"))),
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(target_err(
            "existing target path is not a regular non-symlink file".into(),
        ));
    }
    if meta.len() == 0 {
        let has_sidecar_data = ["-journal", "-wal"].iter().any(|suffix| {
            let sidecar = sqlite_sidecar_path(path, suffix);
            fs::symlink_metadata(&sidecar).is_ok_and(|m| m.is_file() && m.len() > 0)
        });
        if has_sidecar_data {
            return Err(target_err(
                "0-byte target database has non-empty journal/WAL sidecars".into(),
            ));
        }
        return Ok(0);
    }

    let opened = open_source_db_for_readonly_or_staged_recovery(path, true)
        .map_err(|e| target_err(format!("cannot open existing target DB: {e}")))?;
    verify_integrity_check(&opened.conn, path).map_err(|e| target_err(e.to_string()))?;
    let tables = list_table_names(&opened.conn, path).map_err(|e| target_err(e.to_string()))?;

    if tables.contains("db_meta") {
        let raw_epoch: Option<i64> = opened
            .conn
            .query_row("SELECT owner_epoch FROM db_meta WHERE id = 1", [], |row| {
                row.get(0)
            })
            .optional()
            .map_err(|e| target_err(format!("failed to read target db_meta.owner_epoch: {e}")))?;
        let Some(raw_epoch) = raw_epoch else {
            return Err(target_err(
                "existing target db_meta table is missing singleton row id = 1".into(),
            ));
        };
        return u64::try_from(raw_epoch).map_err(|_| {
            target_err(format!(
                "existing target has invalid negative owner_epoch ({raw_epoch})"
            ))
        });
    }

    if tables.contains("order_intents")
        || tables.contains("account_risk_settings")
        || tables.contains("native_order_attempts")
    {
        return Ok(1);
    }

    if tables.is_empty() {
        return Ok(0);
    }

    Err(target_err(
        "existing target is an unrecognized SQLite database (missing db_meta and Velo intent tables)"
            .into(),
    ))
}

fn online_backup_file_to_dest<F, B>(
    src_resolved: &ResolvedDbPath,
    dest_resolved: &ResolvedDbPath,
    expected_schema: Option<(u32, &[MigrationStep])>,
    allow_staged_wal: bool,
    post_copy_hook: Option<F>,
    before_publish_hook: Option<B>,
) -> Result<u64, BackupOpError>
where
    F: FnOnce(&Path) -> Result<(), String>,
    B: FnOnce(&Path) -> Result<(), String>,
{
    if same_resolved_db_path(src_resolved, dest_resolved) {
        return Err(BackupOpError::Failed(
            "refusing to back up database onto its own path".into(),
        ));
    }

    let src_path = src_resolved.canonical_path.as_path();
    let dest_path = dest_resolved.canonical_path.as_path();
    let parent = db_parent_dir(dest_path);

    // Acquire the shared exclusive ownership lock on `dest_resolved` BEFORE inspecting `dest_path`,
    // staging/consolidating sidecars, or publishing.
    let _dest_lock = DbFileLock::try_acquire_exclusive(dest_resolved).map_err(|err| match err {
        DbLockError::InUse(detail) => BackupOpError::InUse(detail),
        DbLockError::InvalidPath(detail) => {
            BackupOpError::InvalidPath(dest_resolved.canonical_path.clone(), detail)
        }
        DbLockError::InvalidLockFile(detail) => BackupOpError::Failed(detail),
        DbLockError::Io(e) => {
            BackupOpError::Failed(format!("failed to acquire exclusive destination lock: {e}"))
        }
    })?;

    check_db_and_sidecars_not_hard_linked(src_path, "source database file").map_err(
        |err| match err {
            DbPathError::InvalidPath(detail) => {
                BackupOpError::InvalidPath(src_resolved.canonical_path.clone(), detail)
            }
            DbPathError::Symlink(detail) | DbPathError::NotRegularFile(detail) => {
                BackupOpError::Failed(detail)
            }
            DbPathError::Io(e) => BackupOpError::Failed(format!(
                "failed to inspect source database '{}': {e}",
                src_path.display()
            )),
        },
    )?;

    let temp_path = unique_temp_path(parent, dest_path, "backup");
    let mut guard = TempFileGuard::new(temp_path.clone());
    ensure_private_file(&temp_path).map_err(|e| {
        BackupOpError::Failed(format!("failed to create temporary backup file: {e}"))
    })?;

    {
        let src = open_source_db_for_readonly_or_staged_recovery(src_path, allow_staged_wal)
            .map_err(BackupOpError::Failed)?;

        let mut dst_conn = Connection::open(&temp_path).map_err(|e| {
            BackupOpError::Failed(format!("failed to open temporary backup DB: {e}"))
        })?;
        dst_conn.busy_timeout(Duration::from_secs(5)).map_err(|e| {
            BackupOpError::Failed(format!(
                "failed to configure temporary backup busy_timeout: {e}"
            ))
        })?;

        {
            let backup = Backup::new(&src.conn, &mut dst_conn).map_err(|e| {
                BackupOpError::Failed(format!("failed to initialize SQLite online backup: {e}"))
            })?;
            backup
                .run_to_completion(64, Duration::from_millis(5), None)
                .map_err(|e| {
                    BackupOpError::Failed(format!("SQLite online backup transfer failed: {e}"))
                })?;
        }
        drop(src);

        // `rusqlite::backup::Backup` copies page 1 verbatim from WAL-mode sources, which leaves
        // WAL header bytes (0x02, 0x02) on the destination. Switch explicitly to `DELETE` journal
        // mode so every backup is a clean, self-contained single-file SQLite image.
        switch_connection_to_delete_journal_mode(&dst_conn).map_err(BackupOpError::Failed)?;
        verify_integrity_check(&dst_conn, &temp_path)
            .map_err(|e| BackupOpError::Failed(e.to_string()))?;
        if let Some((expected_ver, migrations)) = expected_schema {
            let ver = inspect_connection_schema_version(&dst_conn, migrations)
                .map_err(BackupOpError::Failed)?;
            if ver != expected_ver {
                return Err(BackupOpError::Failed(format!(
                    "backup schema version mismatch: expected v{expected_ver}, got v{ver}"
                )));
            }
        }
    }

    remove_sqlite_sidecars(&temp_path);
    sync_and_secure_file(&temp_path)
        .map_err(|e| BackupOpError::Failed(format!("failed to sync temporary backup file: {e}")))?;

    if let Some(hook) = post_copy_hook {
        hook(&temp_path).map_err(BackupOpError::Failed)?;
    }

    let bytes = fs::metadata(&temp_path)
        .map_err(|e| BackupOpError::Failed(format!("failed to stat temporary backup file: {e}")))?
        .len();

    // Crash-safe pre-publication transition under `_dest_lock`: pre-flight check sidecars,
    // consolidate any existing valid SQLite destination WAL/journal into self-contained `DELETE`
    // mode in place + fsync (or remove stale sidecars for non-SQLite/missing destinations), and
    // verify ZERO sidecars remain before atomic publish rename.
    consolidate_dest_and_clear_sidecars(dest_path).map_err(BackupOpError::Failed)?;

    if let Some(hook) = before_publish_hook {
        hook(dest_path).map_err(BackupOpError::Failed)?;
    }

    fs::rename(&temp_path, dest_path).map_err(|e| {
        BackupOpError::Failed(format!("failed to atomically install backup file: {e}"))
    })?;
    guard.disarm();
    sync_dir_best_effort(parent);
    Ok(bytes)
}

pub(super) fn create_pre_migration_backup(
    src_resolved: &ResolvedDbPath,
    backup_dir: &Path,
    target_version: u32,
) -> Result<PreMigrationBackupInfo, IntentDbError> {
    let src_path = src_resolved.canonical_path.as_path();
    ensure_private_dir(backup_dir).map_err(|err| IntentDbError::PreMigrationBackupFailed {
        source_path: src_path.to_path_buf(),
        backup_path: Some(backup_dir.to_path_buf()),
        detail: format!("failed to prepare backup directory: {err}"),
    })?;

    let stem = src_path
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "velo-intent".to_owned());

    let mut ts_ms = current_unix_ms();
    let dest_path = loop {
        let candidate = backup_dir.join(pre_migration_backup_filename_for_stem(
            &stem,
            target_version,
            ts_ms,
        ));
        if !candidate.exists() {
            break candidate;
        }
        ts_ms = ts_ms.saturating_add(1);
    };
    let dest_resolved = resolve_canonical_db_path(&dest_path, true).map_err(|err| match err {
        DbPathError::InvalidPath(detail)
        | DbPathError::Symlink(detail)
        | DbPathError::NotRegularFile(detail) => IntentDbError::PreMigrationBackupFailed {
            source_path: src_path.to_path_buf(),
            backup_path: Some(dest_path.clone()),
            detail,
        },
        DbPathError::Io(e) => IntentDbError::PreMigrationBackupFailed {
            source_path: src_path.to_path_buf(),
            backup_path: Some(dest_path.clone()),
            detail: format!("failed to resolve pre-migration backup path: {e}"),
        },
    })?;

    online_backup_file_to_dest(
        src_resolved,
        &dest_resolved,
        None,
        true,
        None::<fn(&Path) -> Result<(), String>>,
        None::<fn(&Path) -> Result<(), String>>,
    )
    .map_err(|err| match err {
        BackupOpError::InUse(detail) => IntentDbError::DatabaseInUse {
            path: dest_resolved.canonical_path.clone(),
            detail,
        },
        BackupOpError::InvalidPath(path, detail) => IntentDbError::InvalidPath { path, detail },
        BackupOpError::Failed(detail) => IntentDbError::PreMigrationBackupFailed {
            source_path: src_path.to_path_buf(),
            backup_path: Some(dest_path.clone()),
            detail,
        },
    })?;

    prune_pre_migration_backups(
        backup_dir,
        &stem,
        &dest_path,
        PRE_MIGRATION_BACKUP_RETENTION,
    );

    Ok(PreMigrationBackupInfo {
        path: dest_path,
        ts_ms,
    })
}

pub(super) fn prune_pre_migration_backups(
    backup_dir: &Path,
    stem: &str,
    just_created: &Path,
    max_keep: usize,
) {
    let prefix = pre_migration_backup_prefix_for_stem(stem);
    let Ok(entries) = fs::read_dir(backup_dir) else {
        return;
    };
    let mut others: Vec<(u64, String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path == just_created {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with(&prefix) || !name.ends_with(".sqlite3") {
            continue;
        }
        let ts = parse_pre_migration_backup_ts(&name).unwrap_or(0);
        others.push((ts, name, path));
    }
    // Keep the newest `max_keep - 1` older backups alongside `just_created`.
    others.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let keep_old = max_keep.saturating_sub(1);
    for (_, _, stale_path) in others.into_iter().skip(keep_old) {
        let _ = fs::remove_file(stale_path);
    }
}

fn parse_pre_migration_backup_ts(filename: &str) -> Option<u64> {
    let without_ext = filename.strip_suffix(".sqlite3")?;
    let (_, ts_str) = without_ext.rsplit_once('-')?;
    ts_str.parse::<u64>().ok()
}
