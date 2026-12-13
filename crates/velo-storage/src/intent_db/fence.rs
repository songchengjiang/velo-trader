use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::Ordering,
        mpsc::{self, SyncSender},
    },
    time::Duration,
};

use nautilus_model::{identifiers::ClientId, orders::OrderAny};
use rusqlite::Connection;
use velo_venues::IntentPersistenceFence;

use super::{VeloIntentDatabase, writer::DbCommand};

const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const CHECKPOINT_COMMIT_THRESHOLD: u64 = 256;

#[derive(Default)]
struct CheckpointSignal {
    dirty: bool,
    commits_since: u64,
    explicit_waiters: Vec<SyncSender<anyhow::Result<()>>>,
    stop: bool,
}

pub(super) struct CheckpointNotifier {
    state: Mutex<CheckpointSignal>,
    condvar: Condvar,
}

impl CheckpointNotifier {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CheckpointSignal::default()),
            condvar: Condvar::new(),
        })
    }

    pub(super) fn note_commits(&self, count: u64) {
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

    pub(super) fn stop(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.stop = true;
        for waiter in guard.explicit_waiters.drain(..) {
            let _ = waiter.send(Ok(()));
        }
        self.condvar.notify_all();
    }
}

pub(super) type OrderListEntries = Vec<(u64, Box<OrderAny>, Option<ClientId>)>;

pub(super) struct StagedOrderList {
    pub(super) expected_len: usize,
    pub(super) entries: OrderListEntries,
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

impl VeloIntentDatabase {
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

    pub(super) fn flush_staged_order_list(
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
}

pub(super) fn run_checkpoint_loop(conn: Connection, notifier: Arc<CheckpointNotifier>) {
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

pub(super) fn run_final_checkpoint(conn: &Connection) {
    // Final WAL truncation on shutdown is best-effort hygiene; cap busy_timeout so an external
    // SQLite lock never adds another multi-second stall onto host teardown / `disconnect`.
    let _ = conn.busy_timeout(Duration::from_millis(200));
    let truncate_ok = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
        .is_ok();
    if !truncate_ok {
        let _ = run_passive_checkpoint(conn);
    }
}
