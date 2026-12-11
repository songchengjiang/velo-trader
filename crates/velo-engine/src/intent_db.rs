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
    fmt,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Sender, SyncSender},
    },
    thread::{self, JoinHandle},
    time::Duration,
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
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use rust_decimal::Decimal;
use ustr::Ustr;
use velo_venues::{IntentPersistenceFence, IntentPersistenceWriter, derive_cloid_hex};

const MAX_WRITE_BATCH_OPS: usize = 64;
const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const CHECKPOINT_COMMIT_THRESHOLD: u64 = 256;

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
        entries: Vec<(u64, Box<OrderAny>, Option<ClientId>)>,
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

struct StagedOrderList {
    expected_len: usize,
    entries: Vec<(u64, Box<OrderAny>, Option<ClientId>)>,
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

struct IntentDbInner {
    path: PathBuf,
    account_id: AccountId,
    tx: Mutex<Option<Sender<DbCommand>>>,
    staged_lists: Mutex<AHashMap<nautilus_model::identifiers::OrderListId, StagedOrderList>>,
    fence: IntentPersistenceFence,
    write_count: Arc<AtomicU64>,
    committed_write_count: Arc<AtomicU64>,
    checkpoint_notifier: Option<Arc<CheckpointNotifier>>,
    writer_thread: Mutex<Option<JoinHandle<()>>>,
    checkpoint_thread: Mutex<Option<JoinHandle<()>>>,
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
    /// Disables inline auto-checkpoint (`PRAGMA wal_autocheckpoint = 0`) on the hot write path
    /// and spawns:
    /// 1. A dedicated FIFO background SQLite writer thread supporting ordered batched commits.
    /// 2. A dedicated background WAL checkpointer thread (for file-backed databases) executing
    ///    periodic `PRAGMA wal_checkpoint(PASSIVE)`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be opened, WAL mode cannot be enabled, or
    /// schema creation fails.
    pub fn open(path: &Path, account_id: AccountId) -> anyhow::Result<Self> {
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        let is_memory = path.to_string_lossy() == ":memory:";
        let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            let updated: String =
                conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
            if !updated.eq_ignore_ascii_case("wal") && !is_memory {
                anyhow::bail!("SQLite WAL mode is required for VeloIntentDatabase, got {updated}");
            }
        }
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        // Disable inline auto-checkpoint on the write path so hot order commits never stall
        // with multi-millisecond WAL flush spikes; periodic PASSIVE checkpoints run on a
        // dedicated background thread.
        conn.pragma_update(None, "wal_autocheckpoint", 0)?;

        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS order_intents (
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
                WHERE venue_order_id IS NULL AND rejection IS NULL;",
        )?;
        // Backfill `created_at_ms` column on existing SQLite DBs created before it existed.
        let has_created_at_ms: bool = {
            let mut stmt = tx.prepare("PRAGMA table_info(native_order_attempts)")?;
            let cols = stmt.query_map([], |row| row.get::<_, String>(1))?;
            let mut found = false;
            for col in cols {
                if col? == "created_at_ms" {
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
            )?;
        }
        // Transparently backfill any legacy rows whose cloid used an older derivation
        // so restart reconciliation by cloid stays 100% consistent with the wire adapter.
        let mut stale_rows: Vec<(String, String)> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT client_order_id, cloid FROM order_intents WHERE account_id = ?1",
            )?;
            let rows = stmt.query_map(params![account_id.as_str()], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (cid, existing_cloid) = row?;
                let canonical = derive_cloid_hex(ClientOrderId::from(cid.as_str()));
                if !existing_cloid.eq_ignore_ascii_case(&canonical) {
                    stale_rows.push((cid, canonical));
                }
            }
        }
        if !stale_rows.is_empty() {
            let mut update = tx.prepare(
                "UPDATE order_intents SET cloid = ?1 WHERE account_id = ?2 AND client_order_id = ?3",
            )?;
            for (cid, canonical) in stale_rows {
                update.execute(params![canonical, account_id.as_str(), cid])?;
            }
        }
        tx.commit()?;

        let (fence, fence_writer) = IntentPersistenceFence::new();
        let write_count = Arc::new(AtomicU64::new(0));
        let committed_write_count = Arc::new(AtomicU64::new(0));

        let (checkpoint_notifier, checkpoint_thread) = if is_memory {
            (None, None)
        } else {
            let ckpt_conn = Connection::open(path)?;
            ckpt_conn.busy_timeout(Duration::from_secs(5))?;
            ckpt_conn.pragma_update(None, "wal_autocheckpoint", 0)?;
            let notifier = CheckpointNotifier::new();
            let notifier_for_thread = Arc::clone(&notifier);
            let handle = thread::Builder::new()
                .name("velod-intent-ckpt".to_owned())
                .spawn(move || run_checkpoint_loop(ckpt_conn, notifier_for_thread))?;
            (Some(notifier), Some(handle))
        };

        let (cmd_tx, cmd_rx) = mpsc::channel();
        let committed_for_writer = Arc::clone(&committed_write_count);
        let notifier_for_writer = checkpoint_notifier.clone();
        let writer_handle = thread::Builder::new()
            .name("velod-intent-writer".to_owned())
            .spawn(move || {
                run_writer_loop(
                    conn,
                    account_id,
                    is_memory,
                    cmd_rx,
                    fence_writer,
                    committed_for_writer,
                    notifier_for_writer,
                );
            })?;

        Ok(Self {
            inner: Arc::new(IntentDbInner {
                path: path.to_path_buf(),
                account_id,
                tx: Mutex::new(Some(cmd_tx)),
                staged_lists: Mutex::new(AHashMap::new()),
                fence,
                write_count,
                committed_write_count,
                checkpoint_notifier,
                writer_thread: Mutex::new(Some(writer_handle)),
                checkpoint_thread: Mutex::new(checkpoint_thread),
            }),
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
        let drained: Vec<Vec<(u64, Box<OrderAny>, Option<ClientId>)>> = {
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

fn run_writer_loop(
    mut conn: Connection,
    account_id: AccountId,
    is_memory: bool,
    rx: mpsc::Receiver<DbCommand>,
    fence_writer: IntentPersistenceWriter,
    committed_write_count: Arc<AtomicU64>,
    checkpoint_notifier: Option<Arc<CheckpointNotifier>>,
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
                    ),
                }
            }
        }
        pending.clear();
    }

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

fn execute_single_cmd(
    conn: &mut Connection,
    account_id: AccountId,
    cmd: DbCommand,
    fence_writer: &IntentPersistenceWriter,
    committed_write_count: &AtomicU64,
    checkpoint_notifier: Option<&CheckpointNotifier>,
    pending_async_error: &mut Option<String>,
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
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => fence_writer.mark_failed(seq, err.to_string()),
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
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => fence_writer.mark_failed(seq, err.to_string()),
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
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => fence_writer.mark_failed(seq, err.to_string()),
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
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => fence_writer.mark_failed(seq, err.to_string()),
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
                    committed_write_count.fetch_add(1, Ordering::AcqRel);
                    fence_writer.mark_committed(seq);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Err(err) => fence_writer.mark_failed(seq, err.to_string()),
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

        let err = commit_async_batch(&mut conn, account_id, &ops, &fence_writer, &committed, None);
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

        let err = commit_async_batch(&mut conn, account_id, &ops, &fence_writer, &committed, None);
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
}
