//! Minimal pre-submission intent persistence implementing Nautilus [`CacheDatabaseAdapter`].
//!
//! Architecture Decision D4 & Production Invariant #2:
//! - Only `add_order` (pre-submission intent), `delete_order` (terminal cleanup), and
//!   `load_orders` / `load_index_order_client` touch SQLite `order_intents`.
//! - All hot-path updates (`update_order`, `add_account`, `update_account`, `add_position`,
//!   `update_position`, `add_quote`, `add_trade`, `add_bar`, `add_order_book`, `update_strategy`,
//!   snapshots, heartbeats) are pure in-memory No-ops (ZERO disk writes on hot path).
//! - All SQLite writes run on a dedicated FIFO background writer thread with ordered batched
//!   transactions and `PRAGMA wal_autocheckpoint = 0`, while a dedicated background checkpointer
//!   thread runs periodic `PRAGMA wal_checkpoint(PASSIVE)`.
//! - An [`IntentPersistenceFence`] ensures the multi-threaded Tokio execution path waits for
//!   each order's WAL commit before sending its WS frame (overlapping WAL commit with EIP-712
//!   signing off `LocalSet`).
//! - Partitioned by `account_id` across 3 minimal WAL tables:
//!   1. `order_intents`
//!   2. `account_risk_settings`
//!   3. `native_order_attempts`

use std::{
    fmt, io,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Sender},
    },
    thread::{self, JoinHandle},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use ahash::AHashMap;
use async_trait::async_trait;
use nautilus_common::cache::{
    CacheConfig,
    database::{CacheDatabaseAdapter, CacheDatabaseFactory},
};
use nautilus_core::UUID4;
use nautilus_model::identifiers::{AccountId, TraderId};
use rusqlite::Connection;
use velo_venues::IntentPersistenceFence;

mod backup;
mod fence;
mod lock;
mod repo_intents;
mod repo_nuke;
mod repo_smart_orders;
mod schema;
mod writer;

#[cfg(test)]
mod tests;

pub use backup::{DbBackupReceipt, DbRestoreReceipt};
pub use fence::OrderListStageGuard;
pub use repo_intents::{
    AccountRiskSettings, NativeOrderAttempt, PersistedOrderIntent, RiskLimitUpdate,
    deterministic_cloid_hex,
};
pub use repo_nuke::PersistedNukeTask;
pub use repo_smart_orders::{PersistedSmartOrderParent, parent_to_persisted, persisted_to_parent};
pub use schema::{
    CLEAN_CREATE_SCHEMA_SQL, CURRENT_FORMAT_VERSION, CURRENT_SCHEMA_VERSION, LATEST_SCHEMA_VERSION,
};
pub use velo_command::protocol::{DbHealthSummary, Environment, NukeTaskState};

use self::{
    backup::{PrecheckOutcome, precheck_db_path_readonly_locked},
    fence::{CheckpointNotifier, StagedOrderList, run_checkpoint_loop},
    lock::{DbFileLock, DbLockError, DbPathError, ResolvedDbPath, resolve_canonical_db_path},
    schema::initialize_new_db_in_single_tx,
    writer::{DbCommand, WriterState, run_writer_loop},
};

/// Structured fail-closed error type for [`VeloIntentDatabase`] open, precheck, backup, and restore.
#[derive(Debug)]
pub enum IntentDbError {
    IntegrityCheckFailed {
        path: PathBuf,
        reason: &'static str,
        detail: String,
    },
    SchemaVersionUnsupported {
        reason: &'static str,
        actual: String,
        expected: u32,
    },
    SchemaVersionTooNew {
        db_version: u32,
        binary_version: u32,
    },
    SchemaIncomplete {
        reason: &'static str,
        target: String,
    },
    IdentityMismatch {
        reason: &'static str,
        expected: String,
        actual: String,
    },
    BackupFailed {
        dest_path: PathBuf,
        detail: String,
    },
    RestoreFailed {
        backup_path: PathBuf,
        target_path: PathBuf,
        detail: String,
    },
    RestoreTargetUnreadable {
        target_path: PathBuf,
        detail: String,
    },
    OwnerEpochExhausted {
        floor: u64,
    },
    InvalidPath {
        path: PathBuf,
        detail: String,
    },
    DatabaseInUse {
        path: PathBuf,
        detail: String,
    },
    WalRequired {
        mode: String,
    },
    WriterStopped {
        context: &'static str,
    },
    Io {
        context: String,
        source: io::Error,
    },
    Sqlite {
        context: String,
        source: rusqlite::Error,
    },
}

impl IntentDbError {
    /// Returns the stable machine-readable error code for this database failure.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::IntegrityCheckFailed { .. } => "db_integrity_check_failed",
            Self::SchemaVersionUnsupported { .. } => "db_schema_version_unsupported",
            Self::SchemaVersionTooNew { .. } => "db_schema_version_too_new",
            Self::SchemaIncomplete { .. } => "db_schema_incomplete",
            Self::IdentityMismatch { .. } => "db_identity_mismatch",
            Self::BackupFailed { .. } => "db_backup_failed",
            Self::RestoreFailed { .. } => "db_restore_failed",
            Self::RestoreTargetUnreadable { .. } => "db_restore_target_unreadable",
            Self::OwnerEpochExhausted { .. } => "db_owner_epoch_exhausted",
            Self::InvalidPath { .. } => "db_invalid_path",
            Self::DatabaseInUse { .. } => "db_locked",
            Self::WalRequired { .. } => "db_wal_required",
            Self::WriterStopped { .. } => "db_writer_stopped",
            Self::Io { .. } => "db_io_error",
            Self::Sqlite { .. } => "db_sqlite_error",
        }
    }
}

impl fmt::Display for IntentDbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IntegrityCheckFailed {
                path,
                reason,
                detail,
            } => write!(
                f,
                "{}: SQLite integrity check failed for '{}' (reason={reason}): {detail}",
                self.code(),
                path.display()
            ),
            Self::SchemaVersionUnsupported {
                reason,
                actual,
                expected,
            } => write!(
                f,
                "{}: unsupported SQLite schema format (reason={reason} actual={actual} expected={expected})",
                self.code()
            ),
            Self::SchemaVersionTooNew {
                db_version,
                binary_version,
            } => write!(
                f,
                "{}: database schema version v{db_version} is newer than binary schema version v{binary_version} (reason=format_version_too_new actual={db_version} expected={binary_version})",
                self.code()
            ),
            Self::SchemaIncomplete { reason, target } => {
                let key = match *reason {
                    "missing_column" => "column",
                    "missing_primary_key" | "missing_unique_constraint" => "constraint",
                    _ => "table",
                };
                write!(
                    f,
                    "{}: database schema is incomplete (reason={reason} {key}={target})",
                    self.code()
                )
            }
            Self::IdentityMismatch {
                reason,
                expected,
                actual,
            } => write!(
                f,
                "{}: database identity mismatch (reason={reason} expected={expected} actual={actual})",
                self.code()
            ),
            Self::BackupFailed { dest_path, detail } => write!(
                f,
                "{}: online SQLite backup to '{}' failed: {detail}",
                self.code(),
                dest_path.display()
            ),
            Self::RestoreFailed {
                backup_path,
                target_path,
                detail,
            } => write!(
                f,
                "{}: failed to restore '{}' from backup '{}': {detail}",
                self.code(),
                target_path.display(),
                backup_path.display()
            ),
            Self::RestoreTargetUnreadable {
                target_path,
                detail,
            } => write!(
                f,
                "{}: existing restore target '{}' is unreadable or corrupt; refusing to guess owner_epoch: {detail}",
                self.code(),
                target_path.display()
            ),
            Self::OwnerEpochExhausted { floor } => write!(
                f,
                "{}: owner_epoch floor {floor} has reached SQLite signed 64-bit INTEGER limit ({}); cannot increment safely",
                self.code(),
                i64::MAX
            ),
            Self::InvalidPath { path, detail } => write!(
                f,
                "{}: invalid SQLite database path '{}': {detail}",
                self.code(),
                path.display()
            ),
            Self::DatabaseInUse { path, detail } => write!(
                f,
                "{}: database '{}' is currently in use by another Velo handle or maintenance operation: {detail}",
                self.code(),
                path.display()
            ),
            Self::WalRequired { mode } => write!(
                f,
                "{}: SQLite WAL mode is required for VeloIntentDatabase, got {mode}",
                self.code()
            ),
            Self::WriterStopped { context } => {
                write!(
                    f,
                    "{}: VeloIntentDatabase writer stopped ({context})",
                    self.code()
                )
            }
            Self::Io { context, source } => {
                write!(f, "{}: {context}: {source}", self.code())
            }
            Self::Sqlite { context, source } => {
                write!(f, "{}: {context}: {source}", self.code())
            }
        }
    }
}

impl std::error::Error for IntentDbError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Sqlite { source, .. } => Some(source),
            _ => None,
        }
    }
}

struct DbHealthState {
    schema_version: u32,
    expected_schema_version: u32,
    integrity_ok: bool,
    writable: AtomicBool,
    owner_epoch: AtomicU64,
    restored_requires_reconcile: AtomicBool,
    last_backup_ms: Mutex<Option<u64>>,
    db_path: String,
}

impl DbHealthState {
    fn snapshot(&self) -> DbHealthSummary {
        DbHealthSummary {
            schema_version: self.schema_version,
            expected_schema_version: self.expected_schema_version,
            integrity_ok: self.integrity_ok,
            writable: self.writable.load(Ordering::Acquire),
            owner_epoch: self.owner_epoch.load(Ordering::Acquire),
            restored_requires_reconcile: self.restored_requires_reconcile.load(Ordering::Acquire),
            last_backup_ms: *self
                .last_backup_ms
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            db_path: self.db_path.clone(),
        }
    }
}

struct IntentDbInner {
    path: PathBuf,
    resolved_path: Option<ResolvedDbPath>,
    account_id: AccountId,
    tx: Mutex<Option<Sender<DbCommand>>>,
    staged_lists: Mutex<AHashMap<nautilus_model::identifiers::OrderListId, StagedOrderList>>,
    fence: IntentPersistenceFence,
    write_count: Arc<AtomicU64>,
    committed_write_count: Arc<AtomicU64>,
    health: Arc<DbHealthState>,
    checkpoint_notifier: Option<Arc<CheckpointNotifier>>,
    writer_thread: Mutex<Option<JoinHandle<()>>>,
    checkpoint_thread: Mutex<Option<JoinHandle<()>>>,
    db_lock: Option<DbFileLock>,
    liveness: Arc<()>,
}

impl Drop for IntentDbInner {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = tx.send(DbCommand::Shutdown);
        }
        if let Some(handle) = self
            .writer_thread
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = handle.join();
        }
        if let Some(notifier) = &self.checkpoint_notifier {
            notifier.stop();
        }
        if let Some(handle) = self
            .checkpoint_thread
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = handle.join();
        }
        // Release the exclusive database ownership lock strictly AFTER both writer and
        // checkpointer threads have joined and all SQLite connections are closed.
        drop(self.db_lock.take());
    }
}

/// SQLite WAL-backed minimal intent database implementing [`CacheDatabaseAdapter`].
#[derive(Clone)]
pub struct VeloIntentDatabase {
    inner: Arc<IntentDbInner>,
}

impl fmt::Debug for VeloIntentDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VeloIntentDatabase")
            .field("path", &self.inner.path)
            .field("account_id", &self.inner.account_id)
            .field(
                "write_count",
                &self.inner.write_count.load(Ordering::Relaxed),
            )
            .field(
                "committed_write_count",
                &self.inner.committed_write_count.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl VeloIntentDatabase {
    /// Opens an existing verified database or initializes a brand-new SQLite WAL database at
    /// `path`, strictly scoped to `(environment, account_id)`.
    ///
    /// Performs strict fail-closed locked read-only WAL-consistent startup prechecks BEFORE ever
    /// opening the target path read-write:
    /// 1. Acquires the exclusive ownership lock (`<canonical>.velo.lock` + in-process registry)
    ///    after rejecting symlinks, non-regular files, hard-links, and ambiguous path aliases.
    /// 2. Only initializes a new database when `path` does NOT exist AND zero lingering
    ///    `-wal`/`-shm`/`-journal` sidecars exist.
    /// 3. Inspects any existing file (including 0-byte, corrupt, legacy v1/v2, wrong format
    ///    version, incomplete table/column — including WAL-only drops — or mismatched
    ///    environment/account) through a read-only WAL-consistent view with ZERO byte mutation of
    ///    the original database or its `-wal` file on rejection.
    ///
    /// # Errors
    ///
    /// Returns a structured [`IntentDbError`] with exact machine-readable error code and
    /// standalone `key=value` tags.
    pub fn open(
        path: &Path,
        environment: Environment,
        account_id: AccountId,
    ) -> Result<Self, IntentDbError> {
        Self::open_with_permissions(
            path,
            environment,
            account_id,
            velo_command::data_dir::ensure_private_file,
            velo_command::data_dir::ensure_private_file_if_exists,
        )
    }

    fn open_with_permissions(
        path: &Path,
        environment: Environment,
        account_id: AccountId,
        private_file: fn(&Path) -> io::Result<()>,
        private_sidecar: fn(&Path) -> io::Result<()>,
    ) -> Result<Self, IntentDbError> {
        let is_memory = path.to_string_lossy() == ":memory:";

        // 0. For all file-backed databases, validate and resolve ONE canonical path (rejecting
        //    ambiguous Windows filename aliases, symlinks, non-regular files, and hard-links),
        //    then acquire the shared exclusive ownership lock BEFORE inspecting or opening SQLite.
        let (resolved_path, db_lock) = if is_memory {
            (None, None)
        } else {
            let resolved = resolve_canonical_db_path(path, false).map_err(|err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: path.to_path_buf(),
                    detail,
                },
                DbPathError::Symlink(detail)
                | DbPathError::NotRegularFile(detail)
                | DbPathError::HardLink(detail) => IntentDbError::IntegrityCheckFailed {
                    path: path.to_path_buf(),
                    reason: "invalid_file_type",
                    detail,
                },
                DbPathError::Io(source) => IntentDbError::Io {
                    context: format!("failed to inspect database path '{}'", path.display()),
                    source,
                },
            })?;
            let lock = DbFileLock::try_acquire_exclusive(&resolved).map_err(|err| match err {
                DbLockError::InUse(detail) => IntentDbError::DatabaseInUse {
                    path: resolved.canonical_path.clone(),
                    detail,
                },
                DbLockError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: resolved.canonical_path.clone(),
                    detail,
                },
                DbLockError::InvalidLockFile(detail) => IntentDbError::IntegrityCheckFailed {
                    path: resolved.canonical_path.clone(),
                    reason: "invalid_file_type",
                    detail,
                },
                DbLockError::Io(source) => IntentDbError::Io {
                    context: format!(
                        "failed to acquire exclusive lock for '{}'",
                        resolved.canonical_path.display()
                    ),
                    source,
                },
            })?;
            (Some(resolved), Some(lock))
        };
        let effective_path: &Path = resolved_path
            .as_ref()
            .map_or(path, |r| r.canonical_path.as_path());

        // 1. Inside the SAME DbFileLock window, run the locked read-only WAL-consistent precheck
        //    BEFORE ever opening the original database read-write! On ANY rejection, the original
        //    main file and `-wal` stay 100% byte-for-byte identical.
        let precheck = if is_memory {
            PrecheckOutcome::CreateNew
        } else {
            precheck_db_path_readonly_locked(effective_path, environment, account_id)?
        };

        // 2. Open read-write ONLY after precheck confirms either brand-new absence (zero sidecars)
        //    or a valid, complete, identity-matching CURRENT_FORMAT_VERSION database.
        // The main file helper can create a file, so it must run only after precheck.
        // Protect existing sidecars before SQLite can recover, truncate or remove them.
        let permission_error = |path: &Path, source| IntentDbError::Io {
            context: format!("failed to secure SQLite file '{}'", path.display()),
            source,
        };
        let secure_sidecars = || {
            for suffix in ["-wal", "-shm", "-journal"] {
                let sidecar = lock::sqlite_sidecar_path(effective_path, suffix);
                private_sidecar(&sidecar).map_err(|err| permission_error(&sidecar, err))?;
            }
            Ok::<_, IntentDbError>(())
        };
        if !is_memory {
            private_file(effective_path).map_err(|err| permission_error(effective_path, err))?;
            secure_sidecars()?;
        }

        let mut conn =
            Connection::open(effective_path).map_err(|source| IntentDbError::Sqlite {
                context: format!(
                    "failed to open SQLite database '{}'",
                    effective_path.display()
                ),
                source,
            })?;
        conn.busy_timeout(Duration::from_secs(5))
            .map_err(|source| IntentDbError::Sqlite {
                context: "failed to configure SQLite busy_timeout".into(),
                source,
            })?;

        let meta = match precheck {
            PrecheckOutcome::CreateNew => {
                initialize_new_db_in_single_tx(&mut conn, environment, account_id)?
            }
            PrecheckOutcome::ExistingValid(meta) => meta,
        };

        // 3. Configure WAL mode and zero-hot-path-checkpoint pragmas.
        let mode: String = conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .map_err(|source| IntentDbError::Sqlite {
                context: "failed to query SQLite journal_mode".into(),
                source,
            })?;
        if !mode.eq_ignore_ascii_case("wal") {
            let updated: String = conn
                .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))
                .map_err(|source| IntentDbError::Sqlite {
                    context: "failed to enable SQLite WAL mode".into(),
                    source,
                })?;
            if !updated.eq_ignore_ascii_case("wal") && !is_memory {
                return Err(IntentDbError::WalRequired { mode: updated });
            }
        }
        if !is_memory {
            // WAL setup can create new sidecars.
            secure_sidecars()?;
        }
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(|source| IntentDbError::Sqlite {
                context: "failed to set SQLite synchronous=NORMAL".into(),
                source,
            })?;
        // Disable inline auto-checkpoint on the write path so hot order commits never stall
        // with multi-millisecond WAL flush spikes; periodic PASSIVE checkpoints run on a
        // dedicated background thread.
        conn.pragma_update(None, "wal_autocheckpoint", 0)
            .map_err(|source| IntentDbError::Sqlite {
                context: "failed to set SQLite wal_autocheckpoint=0".into(),
                source,
            })?;

        let (fence, fence_writer) = IntentPersistenceFence::new();
        let write_count = Arc::new(AtomicU64::new(0));
        let committed_write_count = Arc::new(AtomicU64::new(0));
        let health = Arc::new(DbHealthState {
            schema_version: meta.format_version,
            expected_schema_version: CURRENT_FORMAT_VERSION,
            integrity_ok: true,
            writable: AtomicBool::new(true),
            owner_epoch: AtomicU64::new(meta.owner_epoch),
            restored_requires_reconcile: AtomicBool::new(meta.restored_requires_reconcile),
            last_backup_ms: Mutex::new(meta.last_backup_ms),
            db_path: effective_path.to_string_lossy().into_owned(),
        });

        let (checkpoint_notifier, checkpoint_thread) = if is_memory {
            (None, None)
        } else {
            let ckpt_conn =
                Connection::open(effective_path).map_err(|source| IntentDbError::Sqlite {
                    context: format!(
                        "failed to open SQLite checkpointer for '{}'",
                        effective_path.display()
                    ),
                    source,
                })?;
            ckpt_conn
                .busy_timeout(Duration::from_secs(5))
                .map_err(|source| IntentDbError::Sqlite {
                    context: "failed to configure checkpointer busy_timeout".into(),
                    source,
                })?;
            ckpt_conn
                .pragma_update(None, "wal_autocheckpoint", 0)
                .map_err(|source| IntentDbError::Sqlite {
                    context: "failed to configure checkpointer wal_autocheckpoint".into(),
                    source,
                })?;
            let notifier = CheckpointNotifier::new();
            let notifier_for_thread = Arc::clone(&notifier);
            let handle = thread::Builder::new()
                .name("velod-intent-ckpt".to_owned())
                .spawn(move || run_checkpoint_loop(ckpt_conn, notifier_for_thread))
                .map_err(|source| IntentDbError::Io {
                    context: "failed to spawn velod-intent-ckpt thread".into(),
                    source,
                })?;
            (Some(notifier), Some(handle))
        };

        let (cmd_tx, cmd_rx) = mpsc::channel();
        let committed_for_writer = Arc::clone(&committed_write_count);
        let notifier_for_writer = checkpoint_notifier.clone();
        let health_for_writer = Arc::clone(&health);
        let writer_handle = match thread::Builder::new()
            .name("velod-intent-writer".to_owned())
            .spawn(move || {
                run_writer_loop(
                    conn,
                    account_id,
                    is_memory,
                    cmd_rx,
                    fence_writer,
                    WriterState {
                        committed_write_count: committed_for_writer,
                        checkpoint_notifier: notifier_for_writer,
                        health: health_for_writer,
                    },
                );
            }) {
            Ok(handle) => handle,
            Err(source) => {
                if let Some(notifier) = &checkpoint_notifier {
                    notifier.stop();
                }
                if let Some(handle) = checkpoint_thread {
                    let _ = handle.join();
                }
                return Err(IntentDbError::Io {
                    context: "failed to spawn velod-intent-writer thread".into(),
                    source,
                });
            }
        };

        let stored_path = effective_path.to_path_buf();
        Ok(Self {
            inner: Arc::new(IntentDbInner {
                path: stored_path,
                resolved_path,
                account_id,
                tx: Mutex::new(Some(cmd_tx)),
                staged_lists: Mutex::new(AHashMap::new()),
                fence,
                write_count,
                committed_write_count,
                health,
                checkpoint_notifier,
                writer_thread: Mutex::new(Some(writer_handle)),
                checkpoint_thread: Mutex::new(checkpoint_thread),
                db_lock,
                liveness: Arc::new(()),
            }),
        })
    }

    /// Returns a pure in-memory health snapshot (ZERO disk I/O).
    #[must_use]
    pub fn health_snapshot(&self) -> DbHealthSummary {
        self.inner.health.snapshot()
    }

    /// Returns the persisted monotonic `owner_epoch` from `db_meta` (pure in-memory read).
    #[must_use]
    pub fn owner_epoch(&self) -> u64 {
        self.inner.health.owner_epoch.load(Ordering::Acquire)
    }

    /// Returns `true` if this database was restored from backup and startup reconciliation
    /// has not yet cleared the latch (pure in-memory read).
    #[must_use]
    pub fn restored_requires_reconcile(&self) -> bool {
        self.inner
            .health
            .restored_requires_reconcile
            .load(Ordering::Acquire)
    }

    /// Clears `db_meta.restored_requires_reconcile = 0` durably via the background writer
    /// and updates the in-memory health cache.
    ///
    /// # Errors
    ///
    /// Returns [`IntentDbError`] if the writer stopped or the SQLite update failed.
    pub fn clear_restored_reconcile_flag(&self) -> Result<(), IntentDbError> {
        self.write_restored_reconcile_flag(false, || true)
            .map(|_| ())
    }

    /// Revalidate after waiting for the SQLite write lock, before committing the clear.
    pub fn write_restored_reconcile_flag(
        &self,
        required: bool,
        current: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<bool, IntentDbError> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::SetRestoredReconcile {
            required,
            current: Box::new(current),
            reply,
        })
        .map_err(|_| IntentDbError::WriterStopped {
            context: "clear_restored_reconcile_flag",
        })?;
        let res = rx.recv().map_err(|_| IntentDbError::WriterStopped {
            context: "clear_restored_reconcile_flag",
        })?;
        if !res.map_err(|err| IntentDbError::Sqlite {
            context: format!("failed to write restored_requires_reconcile: {err}"),
            source: rusqlite::Error::InvalidQuery,
        })? {
            return Ok(false);
        }
        self.inner
            .health
            .restored_requires_reconcile
            .store(required, Ordering::Release);
        Ok(true)
    }

    /// Returns a weak liveness handle that expires strictly AFTER [`IntentDbInner::drop`]
    /// has joined both background threads and released the exclusive `DbFileLock`.
    #[must_use]
    pub fn liveness_token(&self) -> Weak<()> {
        Arc::downgrade(&self.inner.liveness)
    }

    /// Returns the account identifier partitioning this database view.
    #[must_use]
    pub fn account_id(&self) -> AccountId {
        self.inner.account_id
    }

    fn send_cmd(&self, cmd: DbCommand) -> anyhow::Result<()> {
        let guard = self.inner.tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = guard.as_ref() else {
            anyhow::bail!("VeloIntentDatabase writer has shut down");
        };
        tx.send(cmd)
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer channel closed"))
    }

    pub(super) fn open_readonly_snapshot_conn(&self) -> anyhow::Result<Option<Connection>> {
        let Some(resolved) = self.inner.resolved_path.as_ref() else {
            return Ok(None);
        };
        let conn = Connection::open_with_flags(
            &resolved.canonical_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_millis(200))?;
        Ok(Some(conn))
    }
}

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// [`CacheDatabaseFactory`] injecting a shared [`VeloIntentDatabase`] into `LiveNode::prepare_cache()`.
#[derive(Clone, Debug)]
pub struct VeloIntentDatabaseFactory {
    db: VeloIntentDatabase,
}

impl VeloIntentDatabaseFactory {
    #[must_use]
    pub const fn new(db: VeloIntentDatabase) -> Self {
        Self { db }
    }
}

#[async_trait]
impl CacheDatabaseFactory for VeloIntentDatabaseFactory {
    async fn create(
        &self,
        _trader_id: TraderId,
        _instance_id: UUID4,
        _config: CacheConfig,
    ) -> anyhow::Result<Box<dyn CacheDatabaseAdapter>> {
        Ok(Box::new(self.db.clone()))
    }
}

impl velo_engine_core::RiskStateStore for VeloIntentDatabase {
    fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings> {
        Self::load_risk_settings(self)
    }

    fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()> {
        Self::save_risk_settings(self, settings)
    }

    fn owner_epoch(&self) -> u64 {
        Self::owner_epoch(self)
    }

    fn restored_requires_reconcile(&self) -> bool {
        Self::restored_requires_reconcile(self)
    }

    fn load_latest_nuke_startup_status(
        &self,
    ) -> anyhow::Result<Option<velo_engine_core::NukeStartupStatus>> {
        Ok(
            Self::load_latest_nuke_task(self)?.map(|task| velo_engine_core::NukeStartupStatus {
                in_progress: task.state.is_in_progress(),
                requires_startup_latch: task.requires_startup_latch(),
            }),
        )
    }

    fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings> {
        Self::set_risk_paused(self, paused)
    }

    fn set_risk_paused_with_seq(&self, paused: bool) -> anyhow::Result<(AccountRiskSettings, u64)> {
        Self::set_risk_paused_with_seq(self, paused)
    }

    fn enqueue_set_risk_paused_with_seq(
        &self,
        paused: bool,
    ) -> anyhow::Result<std::sync::mpsc::Receiver<anyhow::Result<(AccountRiskSettings, u64)>>> {
        Self::enqueue_set_risk_paused_with_seq(self, paused)
    }

    fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings> {
        Self::clear_risk_limits(self)
    }

    fn clear_risk_limits_with_price_guard(
        &self,
        max_adverse_price_bps: Option<u32>,
        max_spread_bps: Option<u32>,
    ) -> anyhow::Result<AccountRiskSettings> {
        Self::clear_risk_limits_with_price_guard(self, max_adverse_price_bps, max_spread_bps)
    }

    fn configure_risk_limits(
        &self,
        update: RiskLimitUpdate,
    ) -> anyhow::Result<AccountRiskSettings> {
        Self::configure_risk_limits(self, update)
    }

    fn clear_restored_reconcile_flag(&self) -> anyhow::Result<()> {
        Self::clear_restored_reconcile_flag(self).map_err(anyhow::Error::from)
    }
}

impl velo_engine_core::OrderIntentStore for VeloIntentDatabase {
    fn stage_order_list(
        &self,
        order_list_id: nautilus_model::identifiers::OrderListId,
        expected_len: usize,
    ) -> velo_engine_core::OrderListStageToken {
        velo_engine_core::OrderListStageToken::new(Self::stage_order_list(
            self,
            order_list_id,
            expected_len,
        ))
    }

    fn remove_order_intent(
        &self,
        client_order_id: &nautilus_model::identifiers::ClientOrderId,
    ) -> anyhow::Result<()> {
        Self::remove_order_intent(self, client_order_id)
    }
}
