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
    collections::HashSet,
    ffi::OsStr,
    fmt::{self, Write as _},
    fs, io,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, LazyLock, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Sender, SyncSender},
    },
    thread::{self, JoinHandle},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use ahash::AHashMap;
use async_trait::async_trait;
use bytes::Bytes;
use nautilus_common::cache::{
    CacheConfig,
    database::{CacheDatabaseAdapter, CacheDatabaseFactory, CacheMap},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    accounts::AccountAny,
    data::{Bar, CustomData, DataType, FundingRateUpdate, InstrumentClose, QuoteTick, TradeTick},
    enums::OrderStatus,
    events::{OrderEventAny, OrderSnapshot, OrderSubmitted, position::snapshot::PositionSnapshot},
    identifiers::{
        AccountId, ActorId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId,
        TraderId, VenueOrderId,
    },
    instruments::{InstrumentAny, SyntheticInstrument},
    orderbook::OrderBook,
    orders::{Order, OrderAny},
    position::Position,
    types::{Currency, Money},
};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, TransactionBehavior, backup::Backup, params,
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use ustr::Ustr;
use velo_command::data_dir::{
    backups_dir_in, ensure_private_dir, ensure_private_file,
    pre_migration_backup_filename_for_stem, pre_migration_backup_prefix_for_stem,
};
pub use velo_command::protocol::{DbHealthSummary, NukeTaskState};
use velo_venues::{IntentPersistenceFence, IntentPersistenceWriter, derive_cloid_hex};

const MAX_WRITE_BATCH_OPS: usize = 64;
const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const CHECKPOINT_COMMIT_THRESHOLD: u64 = 256;
/// Number of most recent pre-migration backups retained per database stem.
pub const PRE_MIGRATION_BACKUP_RETENTION: usize = 10;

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

/// Structured fail-closed error type for [`VeloIntentDatabase`] open, migration, backup, and restore.
#[derive(Debug)]
pub enum IntentDbError {
    IntegrityCheckFailed {
        path: PathBuf,
        detail: String,
    },
    SchemaVersionTooNew {
        db_version: u32,
        binary_version: u32,
    },
    MigrationChecksumMismatch {
        version: u32,
        expected: String,
        actual: String,
    },
    PreMigrationBackupFailed {
        source_path: PathBuf,
        backup_path: Option<PathBuf>,
        detail: String,
    },
    MigrationFailed {
        version: u32,
        detail: String,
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
            Self::SchemaVersionTooNew { .. } => "db_schema_version_too_new",
            Self::MigrationChecksumMismatch { .. } => "db_migration_checksum_mismatch",
            Self::PreMigrationBackupFailed { .. } => "db_pre_migration_backup_failed",
            Self::MigrationFailed { .. } => "db_migration_failed",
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
            Self::IntegrityCheckFailed { path, detail } => write!(
                f,
                "{}: SQLite integrity check failed for '{}': {detail}",
                self.code(),
                path.display()
            ),
            Self::SchemaVersionTooNew {
                db_version,
                binary_version,
            } => write!(
                f,
                "{}: database schema version v{db_version} is newer than binary schema version v{binary_version}; refusing downgrade",
                self.code()
            ),
            Self::MigrationChecksumMismatch {
                version,
                expected,
                actual,
            } => write!(
                f,
                "{}: migration v{version} checksum mismatch (expected {expected}, found {actual})",
                self.code()
            ),
            Self::PreMigrationBackupFailed {
                source_path,
                backup_path,
                detail,
            } => match backup_path {
                Some(dst) => write!(
                    f,
                    "{}: failed to create pre-migration backup of '{}' at '{}': {detail}",
                    self.code(),
                    source_path.display(),
                    dst.display()
                ),
                None => write!(
                    f,
                    "{}: failed to create pre-migration backup of '{}': {detail}",
                    self.code(),
                    source_path.display()
                ),
            },
            Self::MigrationFailed { version, detail } => write!(
                f,
                "{}: schema migration to v{version} failed and was rolled back atomically: {detail}",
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

/// Persisted account-level risk limits and pause flag (`account_risk_settings`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountRiskSettings {
    pub paused: bool,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
}

/// Persisted native venue extension attempt (`native_order_attempts`), e.g. native TWAP.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeOrderAttempt {
    pub sequence: i64,
    pub account_id: String,
    pub instrument_id: String,
    pub intent: String,
    pub venue_order_id: Option<String>,
    pub rejection: Option<String>,
    pub created_at_ms: Option<u64>,
}

/// Persisted pre-submission order intent summary row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedOrderIntent {
    pub client_order_id: ClientOrderId,
    pub cloid: String,
    pub instrument_id: InstrumentId,
    pub side: String,
    pub qty: String,
    pub price: Option<String>,
    pub order_type: String,
    pub reduce_only: bool,
    pub account_id: AccountId,
    pub client_id: Option<ClientId>,
}

/// Persisted crash-recoverable `nuke` task row (`nuke_tasks`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedNukeTask {
    pub task_id: String,
    pub account_id: String,
    pub state: NukeTaskState,
    pub force_close_all: bool,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub report_json: Option<String>,
}

impl PersistedNukeTask {
    /// Returns `true` when this persisted nuke task requires the account to remain latched
    /// (`paused = true`) on startup:
    /// - Always `true` for any in-progress state (`Latched`..=`Verifying`).
    /// - For `HaltedForManualReview`, `true` unless the persisted `NukeReport` explicitly
    ///   recorded operator unlatch (`latched == false`). Missing or unparseable `report_json`
    ///   fails closed (`true`).
    /// - `false` for `CompletedLatched` (whose pause latch is governed by `account_risk_settings.paused`).
    #[must_use]
    pub fn requires_startup_latch(&self) -> bool {
        if self.state.is_in_progress() {
            return true;
        }
        if self.state == NukeTaskState::HaltedForManualReview {
            return match self.report_json.as_deref() {
                Some(json) => serde_json::from_str::<velo_command::protocol::NukeReport>(json)
                    .map_or(true, |report| report.latched),
                None => true,
            };
        }
        false
    }
}

/// Persisted local smart-order parent row (`smart_order_parents`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedSmartOrderParent {
    pub parent_id: String,
    pub account_id: String,
    pub instrument_id: String,
    pub kind: String,
    pub side: String,
    pub reduce_only: bool,
    pub status: String,
    pub total_qty: String,
    pub filled_qty: String,
    pub remaining_qty: String,
    pub price_bound: Option<String>,
    pub deadline_ms: Option<u64>,
    pub owner_epoch: u64,
    pub run_epoch: u64,
    pub seed: u64,
    pub state_json: String,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

enum DbCommand {
    // Async non-blocking hot-path mutations (batched in strict FIFO order)
    AddOrder {
        seq: u64,
        order: Box<OrderAny>,
        client_id: Option<ClientId>,
    },
    /// Atomic multi-leg order list (e.g. `NormalTpsl` bracket or batch `SubmitOrderList`)
    /// enqueued as one indivisible message so queue slicing can never split its legs.
    AddOrderList {
        entries: OrderListEntries,
    },
    DeleteOrder {
        seq: u64,
        client_order_id: ClientOrderId,
    },
    FlushAllIntents {
        seq: u64,
        reply: SyncSender<anyhow::Result<()>>,
    },
    // Synchronous low-frequency mutations & barriers (run strictly after all prior queued writes)
    SyncBarrier {
        reply: SyncSender<anyhow::Result<()>>,
    },
    SaveRiskSettings {
        seq: u64,
        settings: AccountRiskSettings,
        reply: SyncSender<anyhow::Result<()>>,
    },
    RecordNativeAttempt {
        seq: u64,
        instrument_id: InstrumentId,
        intent: String,
        reply: SyncSender<anyhow::Result<i64>>,
    },
    ResolveNativeAccepted {
        seq: u64,
        sequence: i64,
        venue_order_id: String,
        reply: SyncSender<anyhow::Result<()>>,
    },
    ResolveNativeRejected {
        seq: u64,
        sequence: i64,
        reason: String,
        reply: SyncSender<anyhow::Result<()>>,
    },
    RecordBackupMeta {
        ts_ms: u64,
        backup_path: String,
        reply: SyncSender<anyhow::Result<()>>,
    },
    ClearRestoredReconcile {
        reply: SyncSender<anyhow::Result<()>>,
    },
    UpsertNukeTask {
        seq: u64,
        task: PersistedNukeTask,
        reply: SyncSender<anyhow::Result<()>>,
    },
    UpsertSmartOrderParent {
        seq: u64,
        row: Box<PersistedSmartOrderParent>,
        reply: SyncSender<anyhow::Result<()>>,
    },
    // FIFO-ordered reads (automatically flush all prior writes before reading)
    ListOrderIntents {
        reply: SyncSender<anyhow::Result<Vec<PersistedOrderIntent>>>,
    },
    FindOrderIntentByCloid {
        cloid: String,
        reply: SyncSender<anyhow::Result<Option<PersistedOrderIntent>>>,
    },
    LoadOrders {
        reply: SyncSender<anyhow::Result<AHashMap<ClientOrderId, OrderAny>>>,
    },
    LoadOrder {
        client_order_id: ClientOrderId,
        reply: SyncSender<anyhow::Result<Option<OrderAny>>>,
    },
    LoadIndexOrderClient {
        reply: SyncSender<anyhow::Result<AHashMap<ClientOrderId, ClientId>>>,
    },
    LoadRiskSettings {
        reply: SyncSender<anyhow::Result<AccountRiskSettings>>,
    },
    PendingNativeAttempts {
        reply: SyncSender<anyhow::Result<Vec<NativeOrderAttempt>>>,
    },
    KnownNativeVenueOrderIds {
        reply: SyncSender<anyhow::Result<std::collections::HashSet<String>>>,
    },
    LoadActiveNukeTask {
        reply: SyncSender<anyhow::Result<Option<PersistedNukeTask>>>,
    },
    LoadLatestNukeTask {
        reply: SyncSender<anyhow::Result<Option<PersistedNukeTask>>>,
    },
    LoadActiveSmartOrderParents {
        reply: SyncSender<anyhow::Result<Vec<PersistedSmartOrderParent>>>,
    },
    LoadSmartOrderParents {
        limit: usize,
        reply: SyncSender<anyhow::Result<Vec<PersistedSmartOrderParent>>>,
    },
    Shutdown,
}

#[derive(Default)]
struct CheckpointSignal {
    dirty: bool,
    commits_since: u64,
    explicit_waiters: Vec<SyncSender<anyhow::Result<()>>>,
    stop: bool,
}

struct CheckpointNotifier {
    state: Mutex<CheckpointSignal>,
    condvar: Condvar,
}

impl CheckpointNotifier {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CheckpointSignal::default()),
            condvar: Condvar::new(),
        })
    }

    fn note_commits(&self, count: u64) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.dirty = true;
        guard.commits_since = guard.commits_since.saturating_add(count);
        if guard.commits_since >= CHECKPOINT_COMMIT_THRESHOLD {
            self.condvar.notify_one();
        }
    }

    fn request_checkpoint(&self) -> anyhow::Result<()> {
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.stop {
                return Ok(());
            }
            guard.dirty = true;
            guard.explicit_waiters.push(tx);
            self.condvar.notify_one();
        }
        rx.recv()
            .map_err(|_| anyhow::anyhow!("intent database checkpointer stopped"))?
    }

    fn stop(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.stop = true;
        for waiter in guard.explicit_waiters.drain(..) {
            let _ = waiter.send(Ok(()));
        }
        self.condvar.notify_all();
    }
}

type OrderListEntries = Vec<(u64, Box<OrderAny>, Option<ClientId>)>;

struct StagedOrderList {
    expected_len: usize,
    entries: OrderListEntries,
}

/// RAII scope grouping all `add_order` calls for an `OrderListId` into a single atomic
/// `DbCommand::AddOrderList` so neither producer-consumer timing nor 64-op batch slicing
/// can split legs across separate SQLite transactions.
pub struct OrderListStageGuard {
    db: VeloIntentDatabase,
    order_list_id: nautilus_model::identifiers::OrderListId,
}

impl Drop for OrderListStageGuard {
    fn drop(&mut self) {
        let _ = self.db.flush_staged_order_list(self.order_list_id);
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
    /// Opens or creates the SQLite WAL database at `path`, scoped to `account_id`.
    ///
    /// Performs strict fail-closed startup guards before mutating disk:
    /// 1. `PRAGMA integrity_check(1)` on existing databases.
    /// 2. Schema downgrade refusal (`db_schema_version_too_new`) and checksum tamper refusal
    ///    (`db_migration_checksum_mismatch`) on read-only handles with zero writes.
    /// 3. Automatic integrity-verified pre-migration online backup under `<velo_data_dir>/backups`
    ///    whenever upgrading an existing database (`v1 -> v2`, etc.).
    /// 4. Atomic `BEGIN IMMEDIATE` schema migration transaction before enabling WAL mode and
    ///    spawning the dedicated FIFO background writer and `PASSIVE` checkpointer threads.
    ///
    /// # Errors
    ///
    /// Returns a structured [`IntentDbError`] if integrity, downgrade, checksum, pre-migration
    /// backup, migration, or WAL setup fails.
    pub fn open(path: &Path, account_id: AccountId) -> Result<Self, IntentDbError> {
        Self::open_internal(path, account_id, None, MIGRATIONS)
    }

    /// Opens or creates the SQLite WAL database at `path`, directing automatic pre-migration
    /// backups into `backup_dir` (useful in isolated tests).
    ///
    /// # Errors
    ///
    /// Returns a structured [`IntentDbError`] on guard, backup, migration, or SQLite failure.
    pub fn open_with_backup_dir(
        path: &Path,
        account_id: AccountId,
        backup_dir: &Path,
    ) -> Result<Self, IntentDbError> {
        Self::open_internal(path, account_id, Some(backup_dir), MIGRATIONS)
    }

    /// Opens or creates the SQLite WAL database with a custom migration table so integration
    /// tests can deterministically verify atomic rollback on a failing migration step.
    ///
    /// # Errors
    ///
    /// Returns a structured [`IntentDbError`] if validation, backup, or any migration step fails.
    #[doc(hidden)]
    pub fn open_with_migrations_for_test(
        path: &Path,
        account_id: AccountId,
        backup_dir: Option<&Path>,
        migrations: &[MigrationStep],
    ) -> Result<Self, IntentDbError> {
        Self::open_internal(path, account_id, backup_dir, migrations)
    }

    fn open_internal(
        path: &Path,
        account_id: AccountId,
        explicit_backup_dir: Option<&Path>,
        migrations: &[MigrationStep],
    ) -> Result<Self, IntentDbError> {
        let is_memory = path.to_string_lossy() == ":memory:";
        let target_version = migrations
            .iter()
            .map(|step| step.version)
            .max()
            .unwrap_or(CURRENT_SCHEMA_VERSION);

        // 0. For all file-backed databases, validate and resolve ONE canonical path (rejecting
        //    ambiguous Windows filename aliases and symlinks before following anything), then
        //    acquire the shared exclusive ownership lock (`<canonical>.velo.lock` + in-process
        //    registry) BEFORE inspecting/opening SQLite, backing up, migrating, or spawning threads.
        let (resolved_path, db_lock) = if is_memory {
            (None, None)
        } else {
            let resolved = resolve_canonical_db_path(path, false).map_err(|err| match err {
                DbPathError::InvalidPath(detail) => IntentDbError::InvalidPath {
                    path: path.to_path_buf(),
                    detail,
                },
                DbPathError::Symlink(_) => IntentDbError::IntegrityCheckFailed {
                    path: path.to_path_buf(),
                    detail: "refusing to open symlink as SQLite intent database".into(),
                },
                DbPathError::NotRegularFile(_) => IntentDbError::IntegrityCheckFailed {
                    path: path.to_path_buf(),
                    detail: "database path is not a regular file".into(),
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

        // 1. Fail-closed read-only inspection on existing non-empty database files BEFORE any
        //    write-capable open or WAL PRAGMA mutation so downgrade/tamper/corrupt files stay
        //    byte-for-byte untouched.
        let detected_version = if is_memory {
            0
        } else {
            inspect_existing_db_readonly(effective_path, migrations, target_version)?
        };

        // 2. Automatic fail-closed pre-migration online backup for existing databases that need
        //    schema upgrade (fresh/empty DBs do not produce spurious backups).
        let pre_migration_backup = if let Some(src_resolved) = resolved_path.as_ref()
            && detected_version > 0
            && detected_version < target_version
        {
            let backup_dir = explicit_backup_dir
                .map(Path::to_path_buf)
                .unwrap_or_else(|| default_backup_dir_for_db(path));
            let receipt = create_pre_migration_backup(src_resolved, &backup_dir, target_version)?;
            Some(receipt)
        } else {
            None
        };

        // 3. Open read-write and apply pending migrations atomically in one BEGIN IMMEDIATE tx
        //    before enabling WAL mode so a rolled-back migration leaves the source file clean.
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

        let meta = apply_migrations_and_load_meta(
            &mut conn,
            effective_path,
            account_id,
            detected_version,
            target_version,
            migrations,
            pre_migration_backup.as_ref(),
        )?;

        // 4. Configure WAL mode and zero-hot-path-checkpoint pragmas after migration succeeds.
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
            schema_version: target_version,
            expected_schema_version: CURRENT_SCHEMA_VERSION,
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
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ClearRestoredReconcile { reply })
            .map_err(|_| IntentDbError::WriterStopped {
                context: "clear_restored_reconcile_flag",
            })?;
        let res = rx.recv().map_err(|_| IntentDbError::WriterStopped {
            context: "clear_restored_reconcile_flag",
        })?;
        res.map_err(|err| IntentDbError::Sqlite {
            context: format!("failed to clear restored_requires_reconcile: {err}"),
            source: rusqlite::Error::InvalidQuery,
        })?;
        self.inner
            .health
            .restored_requires_reconcile
            .store(false, Ordering::Release);
        Ok(())
    }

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

    /// Returns the account identifier partitioning this database view.
    #[must_use]
    pub fn account_id(&self) -> AccountId {
        self.inner.account_id
    }

    /// Returns the shared async persistence fence tracking durable SQLite WAL commits.
    #[must_use]
    pub fn persistence_fence(&self) -> IntentPersistenceFence {
        self.inner.fence.clone()
    }

    /// Returns the total number of SQLite write operations enqueued through this handle.
    ///
    /// Used in automated tests to prove hot-path updates perform zero disk writes.
    #[must_use]
    pub fn write_count(&self) -> u64 {
        self.inner.write_count.load(Ordering::Acquire)
    }

    /// Returns the total number of SQLite write operations durably committed by the writer thread.
    #[must_use]
    pub fn committed_write_count(&self) -> u64 {
        self.inner.committed_write_count.load(Ordering::Acquire)
    }

    fn send_cmd(&self, cmd: DbCommand) -> anyhow::Result<()> {
        let guard = self.inner.tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = guard.as_ref() else {
            anyhow::bail!("VeloIntentDatabase writer has shut down");
        };
        tx.send(cmd)
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer channel closed"))
    }

    /// Begins staging every `add_order` call carrying `order_list_id` into one indivisible
    /// `DbCommand::AddOrderList` flushed once `expected_len` legs arrive (or when the returned
    /// guard drops).
    #[must_use]
    pub fn stage_order_list(
        &self,
        order_list_id: nautilus_model::identifiers::OrderListId,
        expected_len: usize,
    ) -> OrderListStageGuard {
        if expected_len > 1 {
            let mut staged = self
                .inner
                .staged_lists
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            staged
                .entry(order_list_id)
                .or_insert_with(|| StagedOrderList {
                    expected_len,
                    entries: Vec::with_capacity(expected_len),
                });
        }
        OrderListStageGuard {
            db: self.clone(),
            order_list_id,
        }
    }

    fn flush_staged_order_list(
        &self,
        order_list_id: nautilus_model::identifiers::OrderListId,
    ) -> anyhow::Result<()> {
        let entries = {
            let mut staged = self
                .inner
                .staged_lists
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            staged.remove(&order_list_id).map(|s| s.entries)
        };
        if let Some(entries) = entries
            && !entries.is_empty()
        {
            self.send_cmd(DbCommand::AddOrderList { entries })?;
        }
        Ok(())
    }

    fn flush_all_staged_order_lists(&self) -> anyhow::Result<()> {
        let drained: Vec<OrderListEntries> = {
            let mut staged = self
                .inner
                .staged_lists
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            staged
                .drain()
                .map(|(_, s)| s.entries)
                .filter(|e| !e.is_empty())
                .collect()
        };
        for entries in drained {
            self.send_cmd(DbCommand::AddOrderList { entries })?;
        }
        Ok(())
    }

    /// Blocks until every previously enqueued write has been committed to SQLite WAL.
    ///
    /// # Errors
    ///
    /// Returns an error if the writer stopped or a queued write failed.
    pub fn flush_writes(&self) -> anyhow::Result<()> {
        self.flush_all_staged_order_lists()?;
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::SyncBarrier { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped during flush"))?
    }

    /// Flushes all pending writes and requests a non-blocking `PRAGMA wal_checkpoint(PASSIVE)`
    /// on the background checkpoint thread.
    ///
    /// # Errors
    ///
    /// Returns an error if flushing or checkpointing fails.
    pub fn checkpoint_passive(&self) -> anyhow::Result<()> {
        self.flush_writes()?;
        if let Some(notifier) = &self.inner.checkpoint_notifier {
            notifier.request_checkpoint()?;
        }
        Ok(())
    }

    /// Lists persisted pre-submission order intents for this account (flushing prior writes first).
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn list_order_intents(&self) -> anyhow::Result<Vec<PersistedOrderIntent>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ListOrderIntents { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Looks up a persisted pre-submission order intent by its 128-bit hex `cloid` (case-insensitive).
    ///
    /// Uses `idx_order_intents_account_cloid` for crash-recovery reconciliation.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn find_order_intent_by_cloid(
        &self,
        cloid: &str,
    ) -> anyhow::Result<Option<PersistedOrderIntent>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::FindOrderIntentByCloid {
            cloid: cloid.to_owned(),
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Loads persisted risk limits and pause flag for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite read or decimal parsing fails.
    pub fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadRiskSettings { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Updates persisted `max_order_notional` and/or `max_market_exposure` for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn configure_risk_limits(
        &self,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<AccountRiskSettings> {
        let mut current = self.load_risk_settings()?;
        if let Some(limit) = max_order_notional {
            current.max_order_notional = Some(limit);
        }
        if let Some(limit) = max_market_exposure {
            current.max_market_exposure = Some(limit);
        }
        self.save_risk_settings(&current)?;
        Ok(current)
    }

    /// Clears stored notional limits while preserving the `paused` flag.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings> {
        let mut current = self.load_risk_settings()?;
        current.max_order_notional = None;
        current.max_market_exposure = None;
        self.save_risk_settings(&current)?;
        Ok(current)
    }

    /// Persists the `paused` flag (`halt` / `resume`) for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings> {
        let mut current = self.load_risk_settings()?;
        current.paused = paused;
        self.save_risk_settings(&current)?;
        Ok(current)
    }

    fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::SaveRiskSettings {
            seq,
            settings: settings.clone(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Records a pre-submission native venue action (e.g. TWAP) for crash recovery.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite insert fails.
    pub fn record_native_attempt(
        &self,
        instrument_id: InstrumentId,
        intent: &str,
    ) -> anyhow::Result<i64> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::RecordNativeAttempt {
            seq,
            instrument_id,
            intent: intent.to_owned(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Resolves a native order attempt with its confirmed venue order/TWAP ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite update fails.
    pub fn resolve_native_accepted(
        &self,
        sequence: i64,
        venue_order_id: &str,
    ) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ResolveNativeAccepted {
            seq,
            sequence,
            venue_order_id: venue_order_id.to_owned(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Resolves a native order attempt as rejected (or terminal/deleted).
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite update fails.
    pub fn resolve_native_rejected(&self, sequence: i64, reason: &str) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ResolveNativeRejected {
            seq,
            sequence,
            reason: reason.to_owned(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Returns native attempts that have neither a confirmed `venue_order_id` nor a `rejection`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn pending_native_attempts(&self) -> anyhow::Result<Vec<NativeOrderAttempt>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::PendingNativeAttempts { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Returns all previously confirmed `venue_order_id`s from `native_order_attempts` so
    /// unknown-receipt TWAP correlation never falsely matches an already-claimed TWAP.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn known_native_venue_order_ids(
        &self,
    ) -> anyhow::Result<std::collections::HashSet<String>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::KnownNativeVenueOrderIds { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Durably inserts or updates a crash-recoverable `nuke_tasks` row through the FIFO writer.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite upsert fails or the writer thread has stopped.
    pub fn upsert_nuke_task(&self, task: &PersistedNukeTask) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::UpsertNukeTask {
            seq,
            task: task.clone(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Loads any active (in-progress, non-terminal) `nuke_tasks` row for this account that must
    /// resume across a process restart.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails or the stored state string is invalid.
    pub fn load_active_nuke_task(&self) -> anyhow::Result<Option<PersistedNukeTask>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadActiveNukeTask { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Loads the most recent `nuke_tasks` row for this account (in-progress,
    /// `HaltedForManualReview`, or `CompletedLatched`) for startup latch recovery and
    /// `query status` inspection.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails or the stored state string is invalid.
    pub fn load_latest_nuke_task(&self) -> anyhow::Result<Option<PersistedNukeTask>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadLatestNukeTask { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Durably inserts or updates a local smart-order parent row (`smart_order_parents`) through
    /// the FIFO writer thread.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite upsert fails or the writer thread has stopped.
    pub fn upsert_smart_order_parent(&self, row: &PersistedSmartOrderParent) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::UpsertSmartOrderParent {
            seq,
            row: Box::new(row.clone()),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Loads all active (non-terminal: `active`, `paused`, `canceling`) `smart_order_parents` rows
    /// for this account in creation order.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails or the writer thread has stopped.
    pub fn load_active_smart_order_parents(
        &self,
    ) -> anyhow::Result<Vec<PersistedSmartOrderParent>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadActiveSmartOrderParents { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Loads up to `limit` most recently updated `smart_order_parents` rows for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails or the writer thread has stopped.
    pub fn load_smart_order_parents(
        &self,
        limit: usize,
    ) -> anyhow::Result<Vec<PersistedSmartOrderParent>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadSmartOrderParents { limit, reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Enqueues non-blocking deletion of a single persisted order intent by client order ID.
    ///
    /// Strictly ordered FIFO behind any preceding `add_order` for the same order.
    ///
    /// # Errors
    ///
    /// Returns an error if the background writer channel is closed.
    pub fn remove_order_intent(&self, client_order_id: &ClientOrderId) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        self.send_cmd(DbCommand::DeleteOrder {
            seq,
            client_order_id: *client_order_id,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn load_orders_sync(&self) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadOrders { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }
}

/// Deterministic 128-bit hex CLOID derived from a `ClientOrderId`, delegating to the
/// canonical venue derivation (`Cloid::from_client_order_id`).
#[must_use]
pub fn deterministic_cloid_hex(client_order_id: ClientOrderId) -> String {
    derive_cloid_hex(client_order_id)
}

struct DbMetaRow {
    owner_epoch: u64,
    restored_requires_reconcile: bool,
    last_backup_ms: Option<u64>,
}

struct PreMigrationBackupInfo {
    path: PathBuf,
    ts_ms: u64,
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

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn sqlite_sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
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

fn default_backup_dir_for_db(db_path: &Path) -> PathBuf {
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

fn verify_integrity_check(conn: &Connection, path: &Path) -> Result<(), IntentDbError> {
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

static ACTIVE_DB_LOCKS: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

enum DbLockError {
    InUse(String),
    InvalidPath(String),
    InvalidLockFile(String),
    Io(io::Error),
}

enum BackupOpError {
    InUse(String),
    InvalidPath(PathBuf, String),
    Failed(String),
}

/// Validated, canonically resolved file-backed SQLite database path.
///
/// All ownership locking (`.velo.lock` + `ACTIVE_DB_LOCKS`), path equality checks, SQLite
/// opens, and sidecar derivations (`-wal`, `-shm`, `-journal`) operate strictly on a single
/// [`ResolvedDbPath`] so Windows filename aliases (trailing `.`, trailing `' '`, `:`, case
/// variants, 8.3 short names, `\\?\` prefixes) can never bypass exclusive ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ResolvedDbPath {
    canonical_path: PathBuf,
    lock_key: PathBuf,
}

#[derive(Debug)]
enum DbPathError {
    InvalidPath(String),
    Symlink(String),
    NotRegularFile(String),
    Io(io::Error),
}

fn db_parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
fn is_windows_reserved_device_name(stem: &str) -> bool {
    let upper = stem.trim_end_matches(' ').to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "COM\u{00B9}"
            | "COM\u{00B2}"
            | "COM\u{00B3}"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
            | "LPT\u{00B9}"
            | "LPT\u{00B2}"
            | "LPT\u{00B3}"
    )
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
fn validate_windows_path_component(name: &str) -> Result<(), String> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(format!("invalid Windows path component '{name}'"));
    }
    if name.ends_with('.') || name.ends_with(' ') {
        return Err(format!(
            "invalid Windows path component '{name}': trailing '.' or ASCII space aliases another path"
        ));
    }
    if name.contains(':') {
        return Err(format!(
            "invalid Windows path component '{name}': ':' is disallowed (NTFS alternate data stream / drive alias)"
        ));
    }
    if name
        .chars()
        .any(|c| c.is_control() || matches!(c, '<' | '>' | '"' | '/' | '\\' | '|' | '?' | '*'))
    {
        return Err(format!(
            "invalid Windows path component '{name}': contains disallowed control or path characters"
        ));
    }
    let stem = name.split('.').next().unwrap_or(name);
    if is_windows_reserved_device_name(stem) {
        return Err(format!(
            "invalid Windows path component '{name}': reserved Windows device name"
        ));
    }
    Ok(())
}

#[cfg(windows)]
fn validate_windows_path_components(path: &Path) -> Result<(), String> {
    for component in path.components() {
        if let std::path::Component::Normal(segment) = component {
            let segment_str = segment.to_str().ok_or_else(|| {
                format!(
                    "path component in '{}' is not valid Unicode",
                    path.display()
                )
            })?;
            validate_windows_path_component(segment_str)?;
        }
    }
    Ok(())
}

fn file_hard_link_count_from_file(file: &fs::File) -> io::Result<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(file.metadata()?.nlink())
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
        };
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(u64::from(info.nNumberOfLinks))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = file;
        Ok(1)
    }
}

fn check_open_file_not_hard_linked(
    file: &fs::File,
    path: &Path,
    label: &str,
) -> Result<(), DbPathError> {
    let links = file_hard_link_count_from_file(file).map_err(DbPathError::Io)?;
    if links > 1 {
        return Err(DbPathError::InvalidPath(format!(
            "refusing to use hard-linked {label} '{}' (link count = {links})",
            path.display()
        )));
    }
    Ok(())
}

fn check_file_not_hard_linked(path: &Path, label: &str) -> Result<(), DbPathError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(DbPathError::Io(err)),
    };
    if meta.file_type().is_symlink() {
        return Err(DbPathError::Symlink(format!(
            "refusing to use symlink {label} '{}'",
            path.display()
        )));
    }
    if !meta.is_file() {
        return Err(DbPathError::NotRegularFile(format!(
            "{label} '{}' is not a regular file",
            path.display()
        )));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let links = meta.nlink();
        if links > 1 {
            return Err(DbPathError::InvalidPath(format!(
                "refusing to use hard-linked {label} '{}' (link count = {links})",
                path.display()
            )));
        }
        Ok(())
    }

    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ,
            FILE_SHARE_WRITE,
        };
        let file = match fs::OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
        {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(DbPathError::Io(err)),
        };
        let handle_meta = file.metadata().map_err(DbPathError::Io)?;
        if handle_meta.file_type().is_symlink() {
            return Err(DbPathError::Symlink(format!(
                "refusing to use symlink {label} '{}'",
                path.display()
            )));
        }
        if !handle_meta.is_file() {
            return Err(DbPathError::NotRegularFile(format!(
                "{label} '{}' is not a regular file",
                path.display()
            )));
        }
        check_open_file_not_hard_linked(&file, path, label)
    }

    #[cfg(not(any(unix, windows)))]
    {
        Ok(())
    }
}

fn check_db_and_sidecars_not_hard_linked(
    db_path: &Path,
    db_label: &str,
) -> Result<(), DbPathError> {
    check_file_not_hard_linked(db_path, db_label)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = sqlite_sidecar_path(db_path, suffix);
        check_file_not_hard_linked(&sidecar, "SQLite sidecar file")?;
    }
    Ok(())
}

fn validate_db_file_path(path: &Path) -> Result<&OsStr, String> {
    if path.as_os_str().is_empty() {
        return Err("database path cannot be empty".into());
    }

    // Inspect the raw OsStr BEFORE `Path::components()` normalizes away trailing `/` or `/.`.
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.contains(&0) {
            return Err(format!(
                "database path '{}' contains an embedded NUL character",
                path.display()
            ));
        }
        if matches!(
            wide.last().copied(),
            Some(c) if c == u16::from(b'/') || c == u16::from(b'\\')
        ) {
            return Err(format!(
                "database path '{}' must name a file, not a directory",
                path.display()
            ));
        }
        let tail_start = wide
            .iter()
            .rposition(|&c| c == u16::from(b'/') || c == u16::from(b'\\'))
            .map_or(0, |idx| idx + 1);
        let tail = &wide[tail_start..];
        if tail == [u16::from(b'.')] || tail == [u16::from(b'.'), u16::from(b'.')] {
            return Err(format!(
                "database path '{}' must end with a regular file name",
                path.display()
            ));
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let bytes = path.as_os_str().as_bytes();
        if bytes.contains(&0) {
            return Err(format!(
                "database path '{}' contains an embedded NUL byte",
                path.display()
            ));
        }
        if bytes.last() == Some(&b'/') {
            return Err(format!(
                "database path '{}' must name a file, not a directory",
                path.display()
            ));
        }
        let tail_start = bytes
            .iter()
            .rposition(|&b| b == b'/')
            .map_or(0, |idx| idx + 1);
        let tail = &bytes[tail_start..];
        if tail == b"." || tail == b".." {
            return Err(format!(
                "database path '{}' must end with a regular file name",
                path.display()
            ));
        }
    }

    let Some(std::path::Component::Normal(file_name)) = path.components().next_back() else {
        return Err(format!(
            "database path '{}' must end with a regular file name",
            path.display()
        ));
    };
    if file_name.is_empty() {
        return Err(format!(
            "database path '{}' has an empty file name",
            path.display()
        ));
    }

    #[cfg(windows)]
    {
        // Validate EVERY `Component::Normal` segment (not only `file_name`) so ambiguous parent
        // directories like `\\?\C:\tmp\state.\db.sqlite3` are rejected before touching disk or
        // creating directories and stripping `\\?\` can never redirect to a different directory.
        validate_windows_path_components(path)?;
    }

    Ok(file_name)
}

#[cfg(windows)]
fn strip_windows_verbatim_drive_prefix(path: &Path) -> Option<PathBuf> {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    // Matches `\\?\X:\...` where X is an ASCII drive letter.
    if wide.len() >= 7
        && wide[0] == u16::from(b'\\')
        && wide[1] == u16::from(b'\\')
        && wide[2] == u16::from(b'?')
        && wide[3] == u16::from(b'\\')
        && wide[4] <= 0x7f
        && (wide[4] as u8).is_ascii_alphabetic()
        && wide[5] == u16::from(b':')
        && wide[6] == u16::from(b'\\')
    {
        return Some(PathBuf::from(std::ffi::OsString::from_wide(&wide[4..])));
    }
    None
}

#[cfg(windows)]
fn normalize_resolved_canonical_path(path: PathBuf) -> PathBuf {
    use std::os::windows::ffi::OsStrExt;
    if let Some(stripped) = strip_windows_verbatim_drive_prefix(&path) {
        // Keep `\\?\` when near Win32 MAX_PATH (260 UTF-16 units) so sidecar/temp paths
        // (`.velo.lock`, `-journal`, `.tmp`) never exceed MAX_PATH. Because this runs on the
        // final assembled canonical path, existing and non-existing paths always normalize identically.
        if stripped.as_os_str().encode_wide().count() <= 200 {
            return stripped;
        }
    }
    path
}

#[cfg(not(windows))]
fn normalize_resolved_canonical_path(path: PathBuf) -> PathBuf {
    path
}

fn db_lock_key_from_canonical(canonical: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let normalized = strip_windows_verbatim_drive_prefix(canonical)
            .unwrap_or_else(|| canonical.to_path_buf());
        PathBuf::from(normalized.to_string_lossy().to_lowercase())
    }
    #[cfg(not(windows))]
    {
        canonical.to_path_buf()
    }
}

fn resolve_canonical_db_path(
    path: &Path,
    create_parent: bool,
) -> Result<ResolvedDbPath, DbPathError> {
    let file_name = validate_db_file_path(path).map_err(DbPathError::InvalidPath)?;

    #[cfg(windows)]
    if path.is_relative()
        && let Ok(cwd) = std::env::current_dir()
    {
        validate_windows_path_components(&cwd).map_err(DbPathError::InvalidPath)?;
    }

    // Check `symlink_metadata` FIRST so symlinks, non-regular files, and hard-linked DB files
    // (`nlink > 1`) are refused before `fs::canonicalize` ever follows a symlink or acquires locks.
    let target_exists = match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(DbPathError::Symlink(format!(
                    "refusing to use symlink '{}'",
                    path.display()
                )));
            }
            if !meta.is_file() {
                return Err(DbPathError::NotRegularFile(format!(
                    "database path '{}' is not a regular file",
                    path.display()
                )));
            }
            check_file_not_hard_linked(path, "database file")?;
            true
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => false,
        Err(err) => return Err(DbPathError::Io(err)),
    };

    let parent = db_parent_dir(path);
    if create_parent {
        ensure_private_dir(parent).map_err(DbPathError::Io)?;
    }

    let raw_canonical = if target_exists {
        fs::canonicalize(path).map_err(DbPathError::Io)?
    } else {
        let canonical_parent = fs::canonicalize(parent).map_err(DbPathError::Io)?;
        if !fs::metadata(&canonical_parent)
            .map_err(DbPathError::Io)?
            .is_dir()
        {
            return Err(DbPathError::Io(io::Error::new(
                io::ErrorKind::NotADirectory,
                format!(
                    "database parent path '{}' is not a directory",
                    parent.display()
                ),
            )));
        }
        canonical_parent.join(file_name)
    };

    #[cfg(windows)]
    {
        // Re-validate every `Component::Normal` segment on `raw_canonical` after canonicalization
        // (catching relative paths under an ambiguous cwd or junctions pointing into an ambiguous
        // directory) BEFORE `normalize_resolved_canonical_path` ever strips `\\?\`.
        validate_windows_path_components(&raw_canonical).map_err(DbPathError::InvalidPath)?;
    }

    let canonical_path = normalize_resolved_canonical_path(raw_canonical);
    let lock_key = db_lock_key_from_canonical(&canonical_path);

    Ok(ResolvedDbPath {
        canonical_path,
        lock_key,
    })
}

fn db_lock_path(canonical_db_path: &Path) -> PathBuf {
    sqlite_sidecar_path(canonical_db_path, ".velo.lock")
}

fn same_resolved_db_path(a: &ResolvedDbPath, b: &ResolvedDbPath) -> bool {
    a.lock_key == b.lock_key
}

/// Shared exclusive database ownership lock guarding a SQLite file path across BOTH:
/// - In-process handles (`ACTIVE_DB_LOCKS`, keyed on canonical normalized path), and
/// - Cross-process OS exclusive locks (`std::fs::File::try_lock` on `<canonical_path>.velo.lock`,
///   using `flock` on Unix and `LockFileEx` on Windows).
///
/// The `<canonical_path>.velo.lock` file is intentionally kept on disk across drop to avoid Unix
/// `flock` unlink-inode races, and backup retention ignores `.velo.lock`.
struct DbFileLock {
    key: PathBuf,
    file: Option<fs::File>,
}

struct InProcessKeyGuard(Option<PathBuf>);

impl Drop for InProcessKeyGuard {
    fn drop(&mut self) {
        if let Some(key) = self.0.take() {
            let mut active = ACTIVE_DB_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
            active.remove(&key);
        }
    }
}

impl DbFileLock {
    fn try_acquire_exclusive(resolved: &ResolvedDbPath) -> Result<Self, DbLockError> {
        let lock_path = db_lock_path(&resolved.canonical_path);
        match check_file_not_hard_linked(&lock_path, "lock file") {
            Ok(()) => {}
            Err(DbPathError::InvalidPath(detail)) => return Err(DbLockError::InvalidPath(detail)),
            Err(DbPathError::Symlink(detail) | DbPathError::NotRegularFile(detail)) => {
                return Err(DbLockError::InvalidLockFile(detail));
            }
            Err(DbPathError::Io(err)) => return Err(DbLockError::Io(err)),
        }

        let key = resolved.lock_key.clone();
        {
            let mut active = ACTIVE_DB_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
            if !active.insert(key.clone()) {
                return Err(DbLockError::InUse(format!(
                    "database path '{}' is already held by an active handle or maintenance operation in this process",
                    resolved.canonical_path.display()
                )));
            }
        }
        let mut key_guard = InProcessKeyGuard(Some(key));

        let mut options = fs::OpenOptions::new();
        options.create(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&lock_path).map_err(DbLockError::Io)?;
        let file_meta = file.metadata().map_err(DbLockError::Io)?;
        if !file_meta.is_file() {
            return Err(DbLockError::InvalidLockFile(format!(
                "lock path '{}' is not a regular file",
                lock_path.display()
            )));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = file.set_permissions(fs::Permissions::from_mode(0o600));
        }

        match file.try_lock() {
            Ok(()) => {
                // Re-verify link counts strictly AFTER acquiring the exclusive lock to close
                // TOCTOU windows on both `.velo.lock` (via the already-open handle) and the
                // target DB file + existing SQLite sidecars (`-wal`, `-shm`, `-journal`).
                if let Err(err) = check_open_file_not_hard_linked(&file, &lock_path, "lock file") {
                    let _ = file.unlock();
                    return Err(match err {
                        DbPathError::InvalidPath(detail) => DbLockError::InvalidPath(detail),
                        DbPathError::Symlink(detail) | DbPathError::NotRegularFile(detail) => {
                            DbLockError::InvalidLockFile(detail)
                        }
                        DbPathError::Io(err) => DbLockError::Io(err),
                    });
                }
                if let Err(err) =
                    check_db_and_sidecars_not_hard_linked(&resolved.canonical_path, "database file")
                {
                    let _ = file.unlock();
                    return Err(match err {
                        DbPathError::InvalidPath(detail) => DbLockError::InvalidPath(detail),
                        DbPathError::Symlink(detail) | DbPathError::NotRegularFile(detail) => {
                            DbLockError::InvalidLockFile(detail)
                        }
                        DbPathError::Io(err) => DbLockError::Io(err),
                    });
                }
                let key = key_guard.0.take().expect("in-process key guard armed");
                Ok(Self {
                    key,
                    file: Some(file),
                })
            }
            Err(fs::TryLockError::WouldBlock) => Err(DbLockError::InUse(format!(
                "exclusive OS lock '{}' is held by another process",
                lock_path.display()
            ))),
            Err(fs::TryLockError::Error(err)) => Err(DbLockError::Io(err)),
        }
    }
}

impl Drop for DbFileLock {
    fn drop(&mut self) {
        // Release the OS exclusive lock strictly BEFORE removing the key from `ACTIVE_DB_LOCKS`
        // so another thread in the same process never races a half-closed OS file handle.
        if let Some(file) = self.file.take() {
            let _ = file.unlock();
            drop(file);
        }
        let mut active = ACTIVE_DB_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
        active.remove(&self.key);
    }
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

fn inspect_existing_db_readonly(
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

fn inspect_connection_schema_version(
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

fn create_pre_migration_backup(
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

fn prune_pre_migration_backups(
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

fn apply_pending_migrations_in_tx(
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

fn apply_migrations_and_load_meta(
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

fn run_checkpoint_loop(conn: Connection, notifier: Arc<CheckpointNotifier>) {
    loop {
        let waiters = {
            let mut guard = notifier.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if guard.stop {
                    return;
                }
                if !guard.explicit_waiters.is_empty()
                    || guard.commits_since >= CHECKPOINT_COMMIT_THRESHOLD
                {
                    break;
                }
                let (next_guard, timeout_res) = notifier
                    .condvar
                    .wait_timeout(guard, CHECKPOINT_INTERVAL)
                    .unwrap_or_else(|e| e.into_inner());
                guard = next_guard;
                if guard.stop {
                    return;
                }
                if timeout_res.timed_out() && guard.dirty {
                    break;
                }
            }
            guard.dirty = false;
            guard.commits_since = 0;
            std::mem::take(&mut guard.explicit_waiters)
        };

        let result = run_passive_checkpoint(&conn);
        if let Err(ref err) = result {
            eprintln!("velod intent_db: background WAL checkpoint warning: {err}");
        }
        let err_msg = result.as_ref().err().map(ToString::to_string);
        for waiter in waiters {
            let reply = match &err_msg {
                None => Ok(()),
                Some(msg) => Err(anyhow::anyhow!("{msg}")),
            };
            let _ = waiter.send(reply);
        }
    }
}

fn run_passive_checkpoint(conn: &Connection) -> anyhow::Result<()> {
    conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_row| Ok(()))
        .map_err(anyhow::Error::from)
}

fn run_final_checkpoint(conn: &Connection) {
    let truncate_ok = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
        .is_ok();
    if !truncate_ok {
        let _ = run_passive_checkpoint(conn);
    }
}

fn is_async_batch_op(cmd: &DbCommand) -> bool {
    matches!(
        cmd,
        DbCommand::AddOrder { .. } | DbCommand::AddOrderList { .. } | DbCommand::DeleteOrder { .. }
    )
}

fn op_seq_bounds(cmd: &DbCommand) -> Option<(u64, u64)> {
    match cmd {
        DbCommand::AddOrder { seq, .. } | DbCommand::DeleteOrder { seq, .. } => Some((*seq, *seq)),
        DbCommand::AddOrderList { entries } => {
            let mut min_s = u64::MAX;
            let mut max_s = 0u64;
            for (seq, _, _) in entries {
                min_s = min_s.min(*seq);
                max_s = max_s.max(*seq);
            }
            (max_s > 0).then_some((min_s, max_s))
        }
        _ => None,
    }
}

struct WriterState {
    committed_write_count: Arc<AtomicU64>,
    checkpoint_notifier: Option<Arc<CheckpointNotifier>>,
    health: Arc<DbHealthState>,
}

fn run_writer_loop(
    mut conn: Connection,
    account_id: AccountId,
    is_memory: bool,
    rx: mpsc::Receiver<DbCommand>,
    fence_writer: IntentPersistenceWriter,
    WriterState {
        committed_write_count,
        checkpoint_notifier,
        health,
    }: WriterState,
) {
    let mut pending: Vec<DbCommand> = Vec::with_capacity(MAX_WRITE_BATCH_OPS);
    let mut carry_over: Option<DbCommand> = None;
    let mut pending_async_error: Option<String> = None;
    let mut shutdown = false;

    while !shutdown {
        let first = match carry_over.take() {
            Some(cmd) => cmd,
            None => match rx.recv() {
                Ok(cmd) => cmd,
                Err(_) => break,
            },
        };
        pending.push(first);
        while pending.len() < MAX_WRITE_BATCH_OPS {
            match rx.try_recv() {
                Ok(cmd) => pending.push(cmd),
                Err(_) => break,
            }
        }
        // Never slice an active `OrderListId` run across the `MAX_WRITE_BATCH_OPS` (64) boundary:
        // if the 64th queued op is an `AddOrder` belonging to an `OrderListId`, keep draining
        // contiguous members of that same `OrderListId` into this batch slice.
        if let Some(DbCommand::AddOrder { order, .. }) = pending.last()
            && let Some(tail_list_id) = order.order_list_id()
        {
            while let Ok(next_cmd) = rx.try_recv() {
                if let DbCommand::AddOrder {
                    order: next_order, ..
                } = &next_cmd
                    && next_order.order_list_id() == Some(tail_list_id)
                {
                    pending.push(next_cmd);
                } else {
                    carry_over = Some(next_cmd);
                    break;
                }
            }
        }

        let mut i = 0;
        while i < pending.len() {
            if is_async_batch_op(&pending[i]) {
                let start = i;
                while i < pending.len() && is_async_batch_op(&pending[i]) {
                    i += 1;
                }
                if let Some(err) = commit_async_batch(
                    &mut conn,
                    account_id,
                    &pending[start..i],
                    &fence_writer,
                    &committed_write_count,
                    checkpoint_notifier.as_deref(),
                    Some(&health),
                ) {
                    pending_async_error = Some(err);
                }
            } else {
                // Swap out the command to move owned reply senders without shifting the vec.
                let cmd = std::mem::replace(&mut pending[i], DbCommand::Shutdown);
                i += 1;
                match cmd {
                    DbCommand::Shutdown => {
                        shutdown = true;
                        break;
                    }
                    other => execute_single_cmd(
                        &mut conn,
                        account_id,
                        other,
                        &fence_writer,
                        &committed_write_count,
                        checkpoint_notifier.as_deref(),
                        &mut pending_async_error,
                        &health,
                    ),
                }
            }
        }
        pending.clear();
    }

    health.writable.store(false, Ordering::Release);
    if !is_memory {
        run_final_checkpoint(&conn);
    }
}

fn commit_async_batch(
    conn: &mut Connection,
    account_id: AccountId,
    ops: &[DbCommand],
    fence_writer: &IntentPersistenceWriter,
    committed_write_count: &AtomicU64,
    checkpoint_notifier: Option<&CheckpointNotifier>,
    health: Option<&DbHealthState>,
) -> Option<String> {
    let mut min_seq = u64::MAX;
    let mut max_seq = 0u64;
    for op in ops {
        if let Some((s, e)) = op_seq_bounds(op) {
            min_seq = min_seq.min(s);
            max_seq = max_seq.max(e);
        }
    }

    let result = apply_async_ops_in_tx(conn, account_id, ops);
    match result {
        Ok(count) => {
            if let Some(h) = health {
                h.writable.store(true, Ordering::Release);
            }
            committed_write_count.fetch_add(count, Ordering::AcqRel);
            if max_seq > 0 {
                fence_writer.mark_committed(max_seq);
            }
            if let Some(notifier) = checkpoint_notifier
                && count > 0
            {
                notifier.note_commits(count);
            }
            None
        }
        Err(err) if ops.len() > 1 => {
            // Isolate failing groups so a single failing write in a co-batched slice does not
            // poison unrelated sibling writes, while preserving all-or-nothing atomicity for
            // orders belonging to the same `OrderList` (e.g. `NormalTpsl` brackets).
            eprintln!(
                "velod intent_db: SQLite batch commit failed (seq {min_seq}..={max_seq}), retrying in isolated groups: {err}"
            );
            let mut any_failed_err: Option<String> = None;
            let mut idx = 0;
            while idx < ops.len() {
                let group_list_id = match &ops[idx] {
                    DbCommand::AddOrder { order, .. } => order.order_list_id(),
                    _ => None,
                };
                let mut end = idx + 1;
                if let Some(list_id) = group_list_id {
                    while end < ops.len() {
                        if let DbCommand::AddOrder { order, .. } = &ops[end]
                            && order.order_list_id() == Some(list_id)
                        {
                            end += 1;
                        } else {
                            break;
                        }
                    }
                }
                let group = &ops[idx..end];
                let mut grp_min = u64::MAX;
                let mut grp_max = 0u64;
                for op in group {
                    if let Some((s, e)) = op_seq_bounds(op) {
                        grp_min = grp_min.min(s);
                        grp_max = grp_max.max(e);
                    }
                }
                if grp_max == 0 {
                    idx = end;
                    continue;
                }
                match apply_async_ops_in_tx(conn, account_id, group) {
                    Ok(count) => {
                        if any_failed_err.is_none()
                            && let Some(h) = health
                        {
                            h.writable.store(true, Ordering::Release);
                        }
                        committed_write_count.fetch_add(count, Ordering::AcqRel);
                        fence_writer.mark_committed(grp_max);
                        if let Some(notifier) = checkpoint_notifier
                            && count > 0
                        {
                            notifier.note_commits(count);
                        }
                    }
                    Err(op_err) => {
                        let msg = op_err.to_string();
                        eprintln!(
                            "velod intent_db: SQLite write failed (seq {grp_min}..={grp_max}): {msg}"
                        );
                        if let Some(h) = health {
                            h.writable.store(false, Ordering::Release);
                        }
                        fence_writer.mark_failed_range(grp_min, grp_max, msg.clone());
                        any_failed_err = Some(msg);
                    }
                }
                idx = end;
            }
            any_failed_err
        }
        Err(err) => {
            let msg = err.to_string();
            eprintln!(
                "velod intent_db: SQLite batch commit failed (seq {min_seq}..={max_seq}): {msg}"
            );
            if let Some(h) = health {
                h.writable.store(false, Ordering::Release);
            }
            if max_seq > 0 {
                fence_writer.mark_failed_range(min_seq, max_seq, msg.clone());
            }
            Some(msg)
        }
    }
}

fn insert_order_intent_row(
    insert_stmt: &mut rusqlite::CachedStatement<'_>,
    account_id: AccountId,
    order: &OrderAny,
    client_id: Option<ClientId>,
) -> anyhow::Result<()> {
    let client_order_id = order.client_order_id();
    let cloid = deterministic_cloid_hex(client_order_id);
    let price = order
        .price()
        .or_else(|| order.trigger_price())
        .map(|p| p.to_string());
    let order_json = serde_json::to_string(order)?;
    insert_stmt.execute(params![
        account_id.as_str(),
        client_order_id.as_str(),
        cloid,
        order.instrument_id().to_string(),
        order.order_side().to_string(),
        order.quantity().to_string(),
        price,
        order.order_type().to_string(),
        i64::from(order.is_reduce_only()),
        client_id.map(|id| id.to_string()),
        order_json,
    ])?;
    Ok(())
}

fn apply_async_ops_in_tx(
    conn: &mut Connection,
    account_id: AccountId,
    ops: &[DbCommand],
) -> anyhow::Result<u64> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut count = 0u64;
    {
        let mut insert_stmt = tx.prepare_cached(
            "INSERT OR REPLACE INTO order_intents (
                account_id, client_order_id, cloid, instrument_id, side, qty, price,
                order_type, reduce_only, client_id, order_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        )?;
        let mut delete_stmt = tx.prepare_cached(
            "DELETE FROM order_intents WHERE account_id = ?1 AND client_order_id = ?2",
        )?;

        for op in ops {
            match op {
                DbCommand::AddOrder {
                    order, client_id, ..
                } => {
                    insert_order_intent_row(&mut insert_stmt, account_id, order, *client_id)?;
                    count += 1;
                }
                DbCommand::AddOrderList { entries } => {
                    for (_, order, client_id) in entries {
                        insert_order_intent_row(&mut insert_stmt, account_id, order, *client_id)?;
                        count += 1;
                    }
                }
                DbCommand::DeleteOrder {
                    client_order_id, ..
                } => {
                    delete_stmt.execute(params![account_id.as_str(), client_order_id.as_str(),])?;
                    count += 1;
                }
                _ => {}
            }
        }
    }
    tx.commit()?;
    Ok(count)
}

#[allow(clippy::too_many_arguments)]
fn execute_single_cmd(
    conn: &mut Connection,
    account_id: AccountId,
    cmd: DbCommand,
    fence_writer: &IntentPersistenceWriter,
    committed_write_count: &AtomicU64,
    checkpoint_notifier: Option<&CheckpointNotifier>,
    pending_async_error: &mut Option<String>,
    health: &DbHealthState,
) {
    match cmd {
        DbCommand::FlushAllIntents { seq, reply } => {
            let res = conn
                .execute(
                    "DELETE FROM order_intents WHERE account_id = ?1",
                    params![account_id.as_str()],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => {
                    health.writable.store(false, Ordering::Release);
                    fence_writer.mark_failed(seq, err.to_string());
                }
            }
            let _ = reply.send(res);
        }
        DbCommand::SyncBarrier { reply } => {
            let res = match pending_async_error.take() {
                Some(err) => Err(anyhow::anyhow!("Queued SQLite intent write failed: {err}")),
                None => Ok(()),
            };
            let _ = reply.send(res);
        }
        DbCommand::SaveRiskSettings {
            seq,
            settings,
            reply,
        } => {
            let res = conn
                .execute(
                    "INSERT INTO account_risk_settings (account_id, max_order_notional, max_market_exposure, paused)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(account_id) DO UPDATE SET
                        max_order_notional = excluded.max_order_notional,
                        max_market_exposure = excluded.max_market_exposure,
                        paused = excluded.paused",
                    params![
                        account_id.as_str(),
                        settings.max_order_notional.map(|d| d.normalize().to_string()),
                        settings.max_market_exposure.map(|d| d.normalize().to_string()),
                        i64::from(settings.paused),
                    ],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => {
                    health.writable.store(false, Ordering::Release);
                    fence_writer.mark_failed(seq, err.to_string());
                }
            }
            let _ = reply.send(res);
        }
        DbCommand::RecordNativeAttempt {
            seq,
            instrument_id,
            intent,
            reply,
        } => {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let res = conn
                .execute(
                    "INSERT INTO native_order_attempts (account_id, instrument_id, intent, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![account_id.as_str(), instrument_id.to_string(), intent, now_ms],
                )
                .map(|_| conn.last_insert_rowid())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(_) => {
                    health.writable.store(true, Ordering::Release);
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => {
                    health.writable.store(false, Ordering::Release);
                    fence_writer.mark_failed(seq, err.to_string());
                }
            }
            let _ = reply.send(res);
        }
        DbCommand::ResolveNativeAccepted {
            seq,
            sequence,
            venue_order_id,
            reply,
        } => {
            let res = conn
                .execute(
                    "UPDATE native_order_attempts
                     SET venue_order_id = ?1
                     WHERE sequence = ?2 AND account_id = ?3",
                    params![venue_order_id, sequence, account_id.as_str()],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => {
                    health.writable.store(false, Ordering::Release);
                    fence_writer.mark_failed(seq, err.to_string());
                }
            }
            let _ = reply.send(res);
        }
        DbCommand::ResolveNativeRejected {
            seq,
            sequence,
            reason,
            reply,
        } => {
            let res = conn
                .execute(
                    "UPDATE native_order_attempts
                     SET rejection = ?1
                     WHERE sequence = ?2 AND account_id = ?3",
                    params![reason, sequence, account_id.as_str()],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => {
                    health.writable.store(false, Ordering::Release);
                    fence_writer.mark_failed(seq, err.to_string());
                }
            }
            let _ = reply.send(res);
        }
        DbCommand::RecordBackupMeta {
            ts_ms,
            backup_path,
            reply,
        } => {
            let ts_ms_i64 = i64::try_from(ts_ms).unwrap_or(i64::MAX);
            let res = conn
                .execute(
                    "UPDATE db_meta SET last_backup_ms = ?1, last_backup_path = ?2 WHERE id = 1",
                    params![ts_ms_i64, backup_path],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(_) => health.writable.store(false, Ordering::Release),
            }
            let _ = reply.send(res);
        }
        DbCommand::ClearRestoredReconcile { reply } => {
            let res = conn
                .execute(
                    "UPDATE db_meta SET restored_requires_reconcile = 0 WHERE id = 1",
                    [],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(_) => health.writable.store(false, Ordering::Release),
            }
            let _ = reply.send(res);
        }
        DbCommand::UpsertNukeTask { seq, task, reply } => {
            let created_ms = i64::try_from(task.created_at_ms).unwrap_or(i64::MAX);
            let updated_ms = i64::try_from(task.updated_at_ms).unwrap_or(i64::MAX);
            let res = conn
                .execute(
                    "INSERT INTO nuke_tasks (
                        task_id, account_id, state, force_close_all,
                        created_at_ms, updated_at_ms, report_json
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(task_id) DO UPDATE SET
                        account_id = excluded.account_id,
                        state = excluded.state,
                        force_close_all = excluded.force_close_all,
                        updated_at_ms = excluded.updated_at_ms,
                        report_json = excluded.report_json",
                    params![
                        task.task_id,
                        account_id.as_str(),
                        task.state.as_str(),
                        i64::from(task.force_close_all),
                        created_ms,
                        updated_ms,
                        task.report_json,
                    ],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => {
                    health.writable.store(false, Ordering::Release);
                    fence_writer.mark_failed(seq, err.to_string());
                }
            }
            let _ = reply.send(res);
        }
        DbCommand::UpsertSmartOrderParent { seq, row, reply } => {
            let deadline_ms = row
                .deadline_ms
                .map(|v| i64::try_from(v).unwrap_or(i64::MAX));
            let owner_epoch = i64::try_from(row.owner_epoch).unwrap_or(i64::MAX);
            let run_epoch = i64::try_from(row.run_epoch).unwrap_or(i64::MAX);
            let seed = row.seed as i64;
            let created_ms = i64::try_from(row.created_at_ms).unwrap_or(i64::MAX);
            let updated_ms = i64::try_from(row.updated_at_ms).unwrap_or(i64::MAX);
            let res = conn
                .execute(
                    "INSERT INTO smart_order_parents (
                        parent_id, account_id, instrument_id, kind, side, reduce_only, status,
                        total_qty, filled_qty, remaining_qty, price_bound, deadline_ms,
                        owner_epoch, run_epoch, seed, state_json, created_at_ms, updated_at_ms
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
                     ON CONFLICT(parent_id) DO UPDATE SET
                        account_id = excluded.account_id,
                        instrument_id = excluded.instrument_id,
                        kind = excluded.kind,
                        side = excluded.side,
                        reduce_only = excluded.reduce_only,
                        status = excluded.status,
                        total_qty = excluded.total_qty,
                        filled_qty = excluded.filled_qty,
                        remaining_qty = excluded.remaining_qty,
                        price_bound = excluded.price_bound,
                        deadline_ms = excluded.deadline_ms,
                        owner_epoch = excluded.owner_epoch,
                        run_epoch = excluded.run_epoch,
                        seed = excluded.seed,
                        state_json = excluded.state_json,
                        updated_at_ms = excluded.updated_at_ms",
                    params![
                        row.parent_id,
                        account_id.as_str(),
                        row.instrument_id,
                        row.kind,
                        row.side,
                        i64::from(row.reduce_only),
                        row.status,
                        row.total_qty,
                        row.filled_qty,
                        row.remaining_qty,
                        row.price_bound,
                        deadline_ms,
                        owner_epoch,
                        run_epoch,
                        seed,
                        row.state_json,
                        created_ms,
                        updated_ms,
                    ],
                )
                .map(|_| ())
                .map_err(anyhow::Error::from);
            match &res {
                Ok(()) => {
                    health.writable.store(true, Ordering::Release);
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => {
                    health.writable.store(false, Ordering::Release);
                    fence_writer.mark_failed(seq, err.to_string());
                }
            }
            let _ = reply.send(res);
        }
        DbCommand::ListOrderIntents { reply } => {
            let res = query_order_intents(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::FindOrderIntentByCloid { cloid, reply } => {
            let res = query_order_intent_by_cloid(conn, account_id, &cloid);
            let _ = reply.send(res);
        }
        DbCommand::LoadOrders { reply } => {
            let res = query_load_orders(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::LoadOrder {
            client_order_id,
            reply,
        } => {
            let res = query_load_order(conn, account_id, &client_order_id);
            let _ = reply.send(res);
        }
        DbCommand::LoadIndexOrderClient { reply } => {
            let res = query_load_index_order_client(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::LoadRiskSettings { reply } => {
            let res = query_load_risk_settings(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::PendingNativeAttempts { reply } => {
            let res = query_pending_native_attempts(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::KnownNativeVenueOrderIds { reply } => {
            let res = query_known_native_venue_order_ids(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::LoadActiveNukeTask { reply } => {
            let res = query_load_active_nuke_task(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::LoadLatestNukeTask { reply } => {
            let res = query_load_latest_nuke_task(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::LoadActiveSmartOrderParents { reply } => {
            let res = query_load_active_smart_order_parents(conn, account_id);
            let _ = reply.send(res);
        }
        DbCommand::LoadSmartOrderParents { limit, reply } => {
            let res = query_load_smart_order_parents(conn, account_id, limit);
            let _ = reply.send(res);
        }
        DbCommand::AddOrder { .. }
        | DbCommand::AddOrderList { .. }
        | DbCommand::DeleteOrder { .. }
        | DbCommand::Shutdown => {}
    }
}

fn query_order_intents(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Vec<PersistedOrderIntent>> {
    let mut stmt = conn.prepare_cached(
        "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only, client_id
         FROM order_intents
         WHERE account_id = ?1
         ORDER BY rowid ASC",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
        let cid: String = row.get(0)?;
        let cloid: String = row.get(1)?;
        let inst: String = row.get(2)?;
        let side: String = row.get(3)?;
        let qty: String = row.get(4)?;
        let price: Option<String> = row.get(5)?;
        let order_type: String = row.get(6)?;
        let reduce_only: i64 = row.get(7)?;
        let client_id: Option<String> = row.get(8)?;
        Ok(PersistedOrderIntent {
            client_order_id: ClientOrderId::from(cid.as_str()),
            cloid,
            instrument_id: InstrumentId::from(inst.as_str()),
            side,
            qty,
            price,
            order_type,
            reduce_only: reduce_only != 0,
            account_id,
            client_id: client_id.map(|c| ClientId::from(c.as_str())),
        })
    })?;
    let mut intents = Vec::new();
    for row in rows {
        intents.push(row?);
    }
    Ok(intents)
}

fn query_order_intent_by_cloid(
    conn: &Connection,
    account_id: AccountId,
    cloid: &str,
) -> anyhow::Result<Option<PersistedOrderIntent>> {
    conn.query_row(
        "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only, client_id
         FROM order_intents
         WHERE account_id = ?1 AND cloid = ?2 COLLATE NOCASE",
        params![account_id.as_str(), cloid],
        |row| {
            let cid: String = row.get(0)?;
            let cloid: String = row.get(1)?;
            let inst: String = row.get(2)?;
            let side: String = row.get(3)?;
            let qty: String = row.get(4)?;
            let price: Option<String> = row.get(5)?;
            let order_type: String = row.get(6)?;
            let reduce_only: i64 = row.get(7)?;
            let client_id: Option<String> = row.get(8)?;
            Ok(PersistedOrderIntent {
                client_order_id: ClientOrderId::from(cid.as_str()),
                cloid,
                instrument_id: InstrumentId::from(inst.as_str()),
                side,
                qty,
                price,
                order_type,
                reduce_only: reduce_only != 0,
                account_id,
                client_id: client_id.map(|c| ClientId::from(c.as_str())),
            })
        },
    )
    .optional()
    .map_err(anyhow::Error::from)
}

fn hydrate_reloaded_order(mut order: OrderAny, account_id: AccountId) -> OrderAny {
    // Pre-submission intents are persisted once in `Initialized` state (zero hot-path
    // disk writes on `update_order`). On restart reload, hydrate `Initialized -> Submitted`
    // with this account's `AccountId` so Nautilus startup reconciliation can transition the
    // order to `Accepted` / `Filled` / `Canceled` / `Rejected` via `cloid` matching.
    if order.status() == OrderStatus::Initialized {
        let submitted = OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            account_id,
            UUID4::new(),
            order.init_event().ts_event,
            order.ts_last(),
        );
        let _ = order.apply(OrderEventAny::Submitted(submitted));
    }
    order
}

fn query_load_orders(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
    let mut stmt = conn.prepare_cached(
        "SELECT client_order_id, order_json FROM order_intents WHERE account_id = ?1",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
        let cid: String = row.get(0)?;
        let json: String = row.get(1)?;
        Ok((cid, json))
    })?;
    let mut map = AHashMap::new();
    for row in rows {
        let (cid, json) = row?;
        let order: OrderAny = serde_json::from_str(&json)?;
        let order = hydrate_reloaded_order(order, account_id);
        map.insert(ClientOrderId::from(cid.as_str()), order);
    }
    Ok(map)
}

fn query_load_order(
    conn: &Connection,
    account_id: AccountId,
    client_order_id: &ClientOrderId,
) -> anyhow::Result<Option<OrderAny>> {
    let json: Option<String> = conn
        .query_row(
            "SELECT order_json FROM order_intents
             WHERE account_id = ?1 AND client_order_id = ?2",
            params![account_id.as_str(), client_order_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    json.map(|raw| {
        serde_json::from_str::<OrderAny>(&raw)
            .map(|order| hydrate_reloaded_order(order, account_id))
            .map_err(anyhow::Error::from)
    })
    .transpose()
}

fn query_load_index_order_client(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<AHashMap<ClientOrderId, ClientId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT client_order_id, client_id FROM order_intents
         WHERE account_id = ?1 AND client_id IS NOT NULL",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
        let cid: String = row.get(0)?;
        let client_id: String = row.get(1)?;
        Ok((
            ClientOrderId::from(cid.as_str()),
            ClientId::from(client_id.as_str()),
        ))
    })?;
    let mut map = AHashMap::new();
    for row in rows {
        let (cid, client_id) = row?;
        map.insert(cid, client_id);
    }
    Ok(map)
}

fn query_load_risk_settings(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<AccountRiskSettings> {
    let row: Option<(Option<String>, Option<String>, i64)> = conn
        .query_row(
            "SELECT max_order_notional, max_market_exposure, paused
             FROM account_risk_settings
             WHERE account_id = ?1",
            params![account_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    match row {
        Some((max_order, max_market, paused)) => Ok(AccountRiskSettings {
            paused: paused != 0,
            max_order_notional: max_order
                .as_deref()
                .map(Decimal::from_str_exact)
                .transpose()?,
            max_market_exposure: max_market
                .as_deref()
                .map(Decimal::from_str_exact)
                .transpose()?,
        }),
        None => Ok(AccountRiskSettings::default()),
    }
}

fn query_pending_native_attempts(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Vec<NativeOrderAttempt>> {
    let mut stmt = conn.prepare_cached(
        "SELECT sequence, account_id, instrument_id, intent, venue_order_id, rejection, created_at_ms
         FROM native_order_attempts
         WHERE account_id = ?1 AND venue_order_id IS NULL AND rejection IS NULL
         ORDER BY sequence ASC",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
        let created_at_ms: Option<i64> = row.get(6)?;
        Ok(NativeOrderAttempt {
            sequence: row.get(0)?,
            account_id: row.get(1)?,
            instrument_id: row.get(2)?,
            intent: row.get(3)?,
            venue_order_id: row.get(4)?,
            rejection: row.get(5)?,
            created_at_ms: created_at_ms.and_then(|v| u64::try_from(v).ok()),
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn query_known_native_venue_order_ids(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<std::collections::HashSet<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT venue_order_id
         FROM native_order_attempts
         WHERE account_id = ?1 AND venue_order_id IS NOT NULL",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| row.get::<_, String>(0))?;
    let mut out = std::collections::HashSet::new();
    for row in rows {
        out.insert(row?);
    }
    Ok(out)
}

fn query_load_latest_nuke_task(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Option<PersistedNukeTask>> {
    type NukeTaskRow = (String, String, String, i64, i64, i64, Option<String>);
    let row: Option<NukeTaskRow> = conn
        .query_row(
            "SELECT task_id, account_id, state, force_close_all, created_at_ms, updated_at_ms, report_json
             FROM nuke_tasks
             WHERE account_id = ?1
             ORDER BY updated_at_ms DESC, created_at_ms DESC, rowid DESC
             LIMIT 1",
            params![account_id.as_str()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                ))
            },
        )
        .optional()?;
    let Some((
        task_id,
        acct,
        state_raw,
        force_close_all,
        created_at_ms,
        updated_at_ms,
        report_json,
    )) = row
    else {
        return Ok(None);
    };
    let state = NukeTaskState::parse(&state_raw).ok_or_else(|| {
        anyhow::anyhow!("invalid persisted nuke_tasks.state {state_raw:?} for task {task_id}")
    })?;
    Ok(Some(PersistedNukeTask {
        task_id,
        account_id: acct,
        state,
        force_close_all: force_close_all != 0,
        created_at_ms: u64::try_from(created_at_ms).unwrap_or(0),
        updated_at_ms: u64::try_from(updated_at_ms).unwrap_or(0),
        report_json,
    }))
}

fn query_load_active_nuke_task(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Option<PersistedNukeTask>> {
    let latest = query_load_latest_nuke_task(conn, account_id)?;
    Ok(latest.filter(|task| task.state.is_in_progress()))
}

fn map_smart_order_parent_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<PersistedSmartOrderParent> {
    let reduce_only: i64 = row.get(5)?;
    let deadline_ms: Option<i64> = row.get(11)?;
    let owner_epoch: i64 = row.get(12)?;
    let run_epoch: i64 = row.get(13)?;
    let seed: i64 = row.get(14)?;
    let created_at_ms: i64 = row.get(16)?;
    let updated_at_ms: i64 = row.get(17)?;
    Ok(PersistedSmartOrderParent {
        parent_id: row.get(0)?,
        account_id: row.get(1)?,
        instrument_id: row.get(2)?,
        kind: row.get(3)?,
        side: row.get(4)?,
        reduce_only: reduce_only != 0,
        status: row.get(6)?,
        total_qty: row.get(7)?,
        filled_qty: row.get(8)?,
        remaining_qty: row.get(9)?,
        price_bound: row.get(10)?,
        deadline_ms: deadline_ms.and_then(|v| u64::try_from(v).ok()),
        owner_epoch: u64::try_from(owner_epoch).unwrap_or(1),
        run_epoch: u64::try_from(run_epoch).unwrap_or(1),
        seed: seed as u64,
        state_json: row.get(15)?,
        created_at_ms: u64::try_from(created_at_ms).unwrap_or(0),
        updated_at_ms: u64::try_from(updated_at_ms).unwrap_or(0),
    })
}

fn query_load_active_smart_order_parents(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Vec<PersistedSmartOrderParent>> {
    let mut stmt = conn.prepare_cached(
        "SELECT parent_id, account_id, instrument_id, kind, side, reduce_only, status,
                total_qty, filled_qty, remaining_qty, price_bound, deadline_ms,
                owner_epoch, run_epoch, seed, state_json, created_at_ms, updated_at_ms
         FROM smart_order_parents
         WHERE account_id = ?1
           AND (
             status IN ('active', 'paused', 'canceling')
             OR (status = 'halted' AND state_json LIKE '%\"active_child_id\":\"%')
           )
         ORDER BY created_at_ms ASC, parent_id ASC",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], map_smart_order_parent_row)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn query_load_smart_order_parents(
    conn: &Connection,
    account_id: AccountId,
    limit: usize,
) -> anyhow::Result<Vec<PersistedSmartOrderParent>> {
    let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare_cached(
        "SELECT parent_id, account_id, instrument_id, kind, side, reduce_only, status,
                total_qty, filled_qty, remaining_qty, price_bound, deadline_ms,
                owner_epoch, run_epoch, seed, state_json, created_at_ms, updated_at_ms
         FROM smart_order_parents
         WHERE account_id = ?1
         ORDER BY updated_at_ms DESC, parent_id DESC
         LIMIT ?2",
    )?;
    let rows = stmt.query_map(
        params![account_id.as_str(), limit_i64],
        map_smart_order_parent_row,
    )?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn is_velo_pre_submission_intent(order: &OrderAny) -> bool {
    if order.is_closed() || order.init_event().reconciliation {
        return false;
    }
    if order.tags().is_some_and(|tags| {
        tags.iter()
            .any(|t| t.as_str().eq_ignore_ascii_case("RECONCILIATION"))
    }) {
        return false;
    }
    if order.strategy_id().as_str() == "EXTERNAL" {
        return false;
    }
    if order.status() != OrderStatus::Initialized || order.venue_order_id().is_some() {
        return false;
    }
    let cid = order.client_order_id();
    let s = cid.as_str();
    s.starts_with("VELO-") || s.starts_with("O-")
}

#[async_trait]
impl CacheDatabaseAdapter for VeloIntentDatabase {
    fn close(&mut self) -> anyhow::Result<()> {
        self.checkpoint_passive()
    }

    fn flush(&mut self) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::FlushAllIntents { seq, reply })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    async fn load_all(&self) -> anyhow::Result<CacheMap> {
        Ok(CacheMap {
            orders: self.load_orders_sync()?,
            ..CacheMap::default()
        })
    }

    fn load(&self) -> anyhow::Result<AHashMap<String, Bytes>> {
        Ok(AHashMap::new())
    }

    async fn load_currencies(&self) -> anyhow::Result<AHashMap<Ustr, Currency>> {
        Ok(AHashMap::new())
    }

    async fn load_instruments(&self) -> anyhow::Result<AHashMap<InstrumentId, InstrumentAny>> {
        Ok(AHashMap::new())
    }

    async fn load_instrument_closes(
        &self,
    ) -> anyhow::Result<AHashMap<InstrumentId, InstrumentClose>> {
        Ok(AHashMap::new())
    }

    async fn load_synthetics(&self) -> anyhow::Result<AHashMap<InstrumentId, SyntheticInstrument>> {
        Ok(AHashMap::new())
    }

    async fn load_accounts(&self) -> anyhow::Result<AHashMap<AccountId, AccountAny>> {
        Ok(AHashMap::new())
    }

    async fn load_orders(&self) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
        self.load_orders_sync()
    }

    async fn load_positions(&self) -> anyhow::Result<AHashMap<PositionId, Position>> {
        Ok(AHashMap::new())
    }

    fn load_index_order_position(&self) -> anyhow::Result<AHashMap<ClientOrderId, PositionId>> {
        Ok(AHashMap::new())
    }

    fn load_index_order_client(&self) -> anyhow::Result<AHashMap<ClientOrderId, ClientId>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadIndexOrderClient { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    async fn load_currency(&self, _code: &Ustr) -> anyhow::Result<Option<Currency>> {
        Ok(None)
    }

    async fn load_instrument(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<InstrumentAny>> {
        Ok(None)
    }

    async fn load_synthetic(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<SyntheticInstrument>> {
        Ok(None)
    }

    fn load_instrument_sync(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<InstrumentAny>> {
        Ok(None)
    }

    fn load_synthetic_sync(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<SyntheticInstrument>> {
        Ok(None)
    }

    async fn load_account(&self, _account_id: &AccountId) -> anyhow::Result<Option<AccountAny>> {
        Ok(None)
    }

    async fn load_order(
        &self,
        client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderAny>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadOrder {
            client_order_id: *client_order_id,
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    async fn load_position(&self, _position_id: &PositionId) -> anyhow::Result<Option<Position>> {
        Ok(None)
    }

    fn load_actor(&self, _actor_id: &ActorId) -> anyhow::Result<AHashMap<String, Bytes>> {
        Ok(AHashMap::new())
    }

    fn load_strategy(&self, _strategy_id: &StrategyId) -> anyhow::Result<AHashMap<String, Bytes>> {
        Ok(AHashMap::new())
    }

    fn load_signals(&self, _name: &str) -> anyhow::Result<Vec<nautilus_common::signal::Signal>> {
        Ok(Vec::new())
    }

    fn load_custom_data(&self, _data_type: &DataType) -> anyhow::Result<Vec<CustomData>> {
        Ok(Vec::new())
    }

    fn load_order_snapshot(
        &self,
        _client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderSnapshot>> {
        Ok(None)
    }

    fn load_position_snapshot(
        &self,
        _position_id: &PositionId,
    ) -> anyhow::Result<Option<PositionSnapshot>> {
        Ok(None)
    }

    fn load_quotes(&self, _instrument_id: &InstrumentId) -> anyhow::Result<Vec<QuoteTick>> {
        Ok(Vec::new())
    }

    fn load_trades(&self, _instrument_id: &InstrumentId) -> anyhow::Result<Vec<TradeTick>> {
        Ok(Vec::new())
    }

    fn load_funding_rates(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Vec<FundingRateUpdate>> {
        Ok(Vec::new())
    }

    fn load_bars(&self, _instrument_id: &InstrumentId) -> anyhow::Result<Vec<Bar>> {
        Ok(Vec::new())
    }

    // --- Only add_order and delete_order enqueue SQLite writes; everything else is hot-path No-op ---

    fn add_order(&self, order: &OrderAny, client_id: Option<ClientId>) -> anyhow::Result<()> {
        // Only persist genuine open pre-submission Velo/strategy intents (`Initialized`, not
        // closed, not `reconciliation = true`, no venue order ID yet, not `EXTERNAL` or
        // `RECONCILIATION`). Persisting external/reconciled/closed historical orders into
        // `order_intents` would leak phantom pending intents (`Unconfirmed Orders`) and prevent
        // Nautilus startup reconciliation from re-discovering external open orders across restarts.
        if !is_velo_pre_submission_intent(order) {
            return Ok(());
        }
        let seq = self.inner.fence.allocate_seq();
        self.inner
            .fence
            .record_order_seq(order.client_order_id(), seq);
        if let Some(list_id) = order.order_list_id() {
            let ready_batch = {
                let mut staged = self
                    .inner
                    .staged_lists
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = staged.get_mut(&list_id) {
                    slot.entries.push((seq, Box::new(order.clone()), client_id));
                    if slot.entries.len() >= slot.expected_len {
                        staged.remove(&list_id).map(|s| s.entries)
                    } else {
                        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
                        return Ok(());
                    }
                } else {
                    None
                }
            };
            if let Some(entries) = ready_batch {
                self.send_cmd(DbCommand::AddOrderList { entries })?;
                self.inner.write_count.fetch_add(1, Ordering::AcqRel);
                return Ok(());
            }
        }
        self.send_cmd(DbCommand::AddOrder {
            seq,
            order: Box::new(order.clone()),
            client_id,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn delete_order(&self, client_order_id: &ClientOrderId) -> anyhow::Result<()> {
        self.remove_order_intent(client_order_id)
    }

    // --- Hot-path zero disk write No-ops ---

    fn add(&self, _key: String, _value: Bytes) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_currency(&self, _currency: &Currency) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_instrument(&self, _instrument: &InstrumentAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_instrument_close(&self, _close: &InstrumentClose) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_synthetic(&self, _synthetic: &SyntheticInstrument) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_account(&self, _account: &AccountAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_order_snapshot(&self, _snapshot: &OrderSnapshot) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_position(&self, _position: &Position) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_position_snapshot(&self, _snapshot: &PositionSnapshot) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_order_book(&self, _order_book: &OrderBook) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_signal(&self, _signal: &nautilus_common::signal::Signal) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_custom_data(&self, _data: &CustomData) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_quote(&self, _quote: &QuoteTick) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_trade(&self, _trade: &TradeTick) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_funding_rate(&self, _funding_rate: &FundingRateUpdate) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_bar(&self, _bar: &Bar) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_actor(&self, _actor_id: &ActorId) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_strategy(&self, _component_id: &StrategyId) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_position(&self, _position_id: &PositionId) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_account_event(&self, _account_id: &AccountId, _event_id: &str) -> anyhow::Result<()> {
        Ok(())
    }

    fn index_venue_order_id(
        &self,
        _client_order_id: ClientOrderId,
        _venue_order_id: VenueOrderId,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn index_order_position(
        &self,
        _client_order_id: ClientOrderId,
        _position_id: PositionId,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn index_order_clients(&self, _claims: &[(ClientOrderId, ClientId)]) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_actor(
        &self,
        _actor_id: &ActorId,
        _state: &AHashMap<String, Bytes>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_strategy(
        &self,
        _strategy_id: &StrategyId,
        _state: &AHashMap<String, Bytes>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_account(&self, _account: &AccountAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_order(&self, _order_event: &OrderEventAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_order_from_state(&self, _order: &OrderAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_position(&self, _position: &Position) -> anyhow::Result<()> {
        Ok(())
    }

    fn snapshot_order_state(&self, _order: &OrderAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn snapshot_position_state(
        &self,
        _position: &Position,
        _ts_snapshot: UnixNanos,
        _unrealized_pnl: Option<Money>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn heartbeat(&self, _timestamp: UnixNanos) -> anyhow::Result<()> {
        Ok(())
    }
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

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use nautilus_model::{
        enums::{OrderSide, TimeInForce},
        orders::LimitOrder,
        types::{Price, Quantity},
    };
    use tempfile::TempDir;

    use super::*;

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
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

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
    fn legacy_non_canonical_cloid_rows_are_backfilled_on_reopen() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("legacy-cloid.sqlite3");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

        let cid = ClientOrderId::from("VELO-LMT-LEGACY-1");
        let expected_cloid = velo_venues::Cloid::from_client_order_id(cid).to_hex();
        let order = sample_limit_order(cid.as_str());
        db.add_order(&order, None).unwrap();
        drop(db);

        // Simulate a legacy row whose cloid was derived with a different hash (e.g. SHA-256).
        let legacy_cloid = "0xdeadbeefdeadbeefdeadbeefdeadbeef";
        assert_ne!(legacy_cloid, expected_cloid);
        {
            let raw = Connection::open(&db_path).unwrap();
            raw.execute(
                "UPDATE order_intents SET cloid = ?1 WHERE account_id = ?2 AND client_order_id = ?3",
                params![legacy_cloid, account_id.as_str(), cid.as_str()],
            )
            .unwrap();
        }

        let reopened = VeloIntentDatabase::open(&db_path, account_id).unwrap();
        let intents = reopened.list_order_intents().unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].cloid, expected_cloid);
        assert!(
            reopened
                .find_order_intent_by_cloid(&expected_cloid)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn rapid_add_and_delete_preserves_fifo_with_no_residual_rows() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("fifo.sqlite3");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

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
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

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
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();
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
        drop(VeloIntentDatabase::open(&db_path, account_id).unwrap());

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
        drop(VeloIntentDatabase::open(&db_path, account_id).unwrap());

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
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();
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
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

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
    fn pre_migration_backup_retention_keeps_most_recent_ten_and_never_deletes_newest() {
        let dir = TempDir::new().unwrap();
        let stem = "velo-testnet.0123456789abcdef";
        for i in 1u64..=12 {
            let name = pre_migration_backup_filename_for_stem(stem, 2, 1_700_000_000_000 + i);
            fs::write(dir.path().join(name), format!("backup-{i}")).unwrap();
        }
        // Unrelated stem must never be pruned.
        let other = dir
            .path()
            .join(pre_migration_backup_filename_for_stem("velo-mainnet", 2, 1));
        fs::write(&other, b"other-env").unwrap();

        let newest = dir.path().join(pre_migration_backup_filename_for_stem(
            stem,
            2,
            1_700_000_000_013,
        ));
        fs::write(&newest, b"newest").unwrap();
        // Persistent `.velo.lock` sidecar files must be ignored by backup retention pruning.
        let lock_file = db_lock_path(&newest);
        fs::write(&lock_file, b"").unwrap();

        prune_pre_migration_backups(dir.path(), stem, &newest, PRE_MIGRATION_BACKUP_RETENTION);

        assert!(newest.is_file());
        assert!(other.is_file());
        assert!(
            lock_file.is_file(),
            "backup retention pruning must ignore .velo.lock files"
        );
        let kept: Vec<String> = fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| {
                n.starts_with(&pre_migration_backup_prefix_for_stem(stem))
                    && n.ends_with(".sqlite3")
            })
            .collect();
        assert_eq!(kept.len(), PRE_MIGRATION_BACKUP_RETENTION);
        // Oldest 3 (..001, ..002, ..003) should have been pruned; ..004..=..013 remain.
        for dropped_i in 1u64..=3 {
            let dropped =
                pre_migration_backup_filename_for_stem(stem, 2, 1_700_000_000_000 + dropped_i);
            assert!(!kept.contains(&dropped), "expected {dropped} to be pruned");
        }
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
                PathBuf::from(format!(r"\\?\{}", after_create.canonical_path.display()));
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
            let long_handle =
                VeloIntentDatabase::open(&long_db, AccountId::from("HYPERLIQUID-001")).unwrap();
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
            let long_err =
                VeloIntentDatabase::open(&long_upper, AccountId::from("HYPERLIQUID-001"))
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
        drop(VeloIntentDatabase::open(&db_path, account_id).unwrap());

        let hardlink_path = dir.path().join("hardlink-alias.sqlite3");
        if fs::hard_link(&db_path, &hardlink_path).is_err() {
            // Skip only on exotic filesystems without hard-link support.
            return;
        }

        // Both names of the multiply-linked DB fail closed before touching locks or SQLite.
        assert!(matches!(
            resolve_canonical_db_path(&db_path, false),
            Err(DbPathError::InvalidPath(_))
        ));
        assert!(matches!(
            resolve_canonical_db_path(&hardlink_path, false),
            Err(DbPathError::InvalidPath(_))
        ));
        let err_alias = VeloIntentDatabase::open(&hardlink_path, account_id)
            .expect_err("hard-linked DB alias open must fail closed");
        assert_eq!(err_alias.code(), "db_invalid_path");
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
        let live = VeloIntentDatabase::open(&db_path, account_id).unwrap();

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

        // Hard-linked `.velo.lock` file must also fail closed with `db_invalid_path`.
        let lock_path = db_lock_path(&db_path);
        let lock_alias = dir.path().join("hardlink-lock-alias.velo.lock");
        fs::hard_link(&lock_path, &lock_alias).unwrap();
        let lock_err = VeloIntentDatabase::open(&db_path, account_id)
            .expect_err("hard-linked .velo.lock must fail closed");
        assert_eq!(lock_err.code(), "db_invalid_path");
        fs::remove_file(&lock_alias).unwrap();

        drop(VeloIntentDatabase::open(&db_path, account_id).unwrap());
    }

    #[test]
    fn nuke_tasks_upsert_load_active_and_load_latest_persist_across_reopen() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("nuke-tasks.sqlite3");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();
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
        let reopened = VeloIntentDatabase::open(&db_path, account_id).unwrap();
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
            base(NukeTaskState::HaltedForManualReview, latched_json.clone())
                .requires_startup_latch()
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
    fn v2_to_v3_migration_creates_pre_migration_backup_preserves_v2_tables_and_supports_smart_orders_crud()
     {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("state").join("velo-v2.sqlite3");
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let backup_dir = dir.path().join("backups");
        let account_id = AccountId::from("HYPERLIQUID-001");

        // 1. Seed a genuine v2 database using only MIGRATIONS[..2] and populate all v2 tables.
        {
            let v2_db = VeloIntentDatabase::open_with_migrations_for_test(
                &db_path,
                account_id,
                Some(&backup_dir),
                &MIGRATIONS[..2],
            )
            .unwrap();
            assert_eq!(v2_db.health_snapshot().schema_version, 2);
            v2_db
                .configure_risk_limits(Some(Decimal::from(1_500)), Some(Decimal::from(5_000)))
                .unwrap();
            let seq = v2_db
                .record_native_attempt(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    "twap buy 0.01 over 10",
                )
                .unwrap();
            assert!(seq > 0);
            v2_db
                .upsert_nuke_task(&PersistedNukeTask {
                    task_id: "nuke-v2-row".into(),
                    account_id: account_id.to_string(),
                    state: NukeTaskState::CompletedLatched,
                    force_close_all: false,
                    created_at_ms: 1_700_000_000_000,
                    updated_at_ms: 1_700_000_000_100,
                    report_json: None,
                })
                .unwrap();
        }

        // 2. Reopen with full v3 binary migrations -> must create verified pre-migration online
        //    backup in `backup_dir` and upgrade cleanly to v3 while preserving all v2 rows.
        let v3_db =
            VeloIntentDatabase::open_with_backup_dir(&db_path, account_id, &backup_dir).unwrap();
        let health = v3_db.health_snapshot();
        assert_eq!(health.schema_version, 3);
        assert_eq!(health.expected_schema_version, 3);
        assert!(health.integrity_ok);
        assert!(health.last_backup_ms.is_some());

        let backups: Vec<_> = fs::read_dir(&backup_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                name.contains("pre-v3") && name.ends_with(".sqlite3")
            })
            .collect();
        assert_eq!(
            backups.len(),
            1,
            "expected exactly one pre-v3 pre-migration backup in backup_dir"
        );
        // Verify pre-migration backup is a valid self-contained v2 SQLite DB.
        let backup_conn = Connection::open_with_flags(
            backups[0].path(),
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        verify_integrity_check(&backup_conn, &backups[0].path()).unwrap();
        let backup_ver = inspect_connection_schema_version(&backup_conn, &MIGRATIONS[..2]).unwrap();
        assert_eq!(backup_ver, 2);

        // Verify all v2 tables & rows survived migration untouched.
        let risk = v3_db.load_risk_settings().unwrap();
        assert_eq!(risk.max_order_notional, Some(Decimal::from(1_500)));
        assert_eq!(risk.max_market_exposure, Some(Decimal::from(5_000)));
        assert_eq!(v3_db.pending_native_attempts().unwrap().len(), 1);
        assert_eq!(
            v3_db.load_latest_nuke_task().unwrap().unwrap().task_id,
            "nuke-v2-row"
        );

        // 3. Exercise smart_order_parents CRUD including full 64-bit seed round-trip.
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
            owner_epoch: health.owner_epoch,
            run_epoch: 1,
            seed: u64::MAX - 42,
            state_json: r#"{"parent_id":"ALGO-TEST-1"}"#.into(),
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_010_000,
        };
        let completed_row = PersistedSmartOrderParent {
            parent_id: "ALGO-TEST-2".into(),
            status: "completed".into(),
            filled_qty: "0.010".into(),
            remaining_qty: "0".into(),
            updated_at_ms: 1_700_000_020_000,
            ..active_row.clone()
        };
        v3_db.upsert_smart_order_parent(&active_row).unwrap();
        v3_db.upsert_smart_order_parent(&completed_row).unwrap();

        let active = v3_db.load_active_smart_order_parents().unwrap();
        assert_eq!(active, vec![active_row.clone()]);

        let all = v3_db.load_smart_order_parents(10).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].parent_id, "ALGO-TEST-2");
        assert_eq!(all[1].parent_id, "ALGO-TEST-1");
        assert_eq!(all[1].seed, u64::MAX - 42);

        // 4. Halted rows with a non-null `active_child_id` MUST be returned by
        //    `load_active_smart_order_parents` for startup cancel/reconcile, while halted rows
        //    with `"active_child_id":null` are skipped.
        let halted_with_child = PersistedSmartOrderParent {
            parent_id: "ALGO-TEST-HALTED-OPEN".into(),
            status: "halted".into(),
            state_json: r#"{"parent_id":"ALGO-TEST-HALTED-OPEN","active_child_id":"VELO-ALGO-1"}"#
                .into(),
            created_at_ms: 1_700_000_005_000,
            updated_at_ms: 1_700_000_030_000,
            ..active_row.clone()
        };
        let halted_clean = PersistedSmartOrderParent {
            parent_id: "ALGO-TEST-HALTED-CLEAN".into(),
            status: "halted".into(),
            state_json: r#"{"parent_id":"ALGO-TEST-HALTED-CLEAN","active_child_id":null}"#.into(),
            created_at_ms: 1_700_000_006_000,
            updated_at_ms: 1_700_000_031_000,
            ..active_row.clone()
        };
        v3_db.upsert_smart_order_parent(&halted_with_child).unwrap();
        v3_db.upsert_smart_order_parent(&halted_clean).unwrap();

        let recoverable = v3_db.load_active_smart_order_parents().unwrap();
        assert_eq!(recoverable, vec![active_row, halted_with_child]);
    }

    #[test]
    fn add_order_skips_closed_and_reconciliation_orders_leaving_zero_unconfirmed_intents() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("reconcile-filter.sqlite3");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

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
}
