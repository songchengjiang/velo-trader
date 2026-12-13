use std::sync::{atomic::Ordering, mpsc};

use nautilus_model::identifiers::AccountId;
use rusqlite::{Connection, params};
use smart_orders::SmartOrderParent;
use velo_command::protocol::CommandError;

use super::{VeloIntentDatabase, writer::DbCommand};

/// Maps a [`SmartOrderParent`] to its SQLite [`PersistedSmartOrderParent`] row.
///
/// # Errors
///
/// Returns an error if serializing `parent` into JSON fails.
pub fn parent_to_persisted(
    parent: &SmartOrderParent,
) -> Result<PersistedSmartOrderParent, CommandError> {
    let state_json = serde_json::to_string(parent)
        .map_err(|e| CommandError::new("algo_persist_failed", e.to_string()))?;
    Ok(PersistedSmartOrderParent {
        parent_id: parent.parent_id.clone(),
        account_id: parent.account_id.clone(),
        instrument_id: parent.instrument_id.clone(),
        kind: parent.kind.as_str().to_owned(),
        side: parent.side.to_string(),
        reduce_only: parent.reduce_only,
        status: parent.status.as_str().to_owned(),
        total_qty: parent.total_qty.to_string(),
        filled_qty: parent.filled_qty.to_string(),
        remaining_qty: parent.remaining_qty.to_string(),
        price_bound: parent.price_bound.map(|p| p.to_string()),
        deadline_ms: parent.deadline_ms,
        owner_epoch: parent.owner_epoch,
        run_epoch: parent.run_epoch,
        seed: parent.seed,
        state_json,
        created_at_ms: parent.created_at_ms,
        updated_at_ms: parent.updated_at_ms,
    })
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

impl VeloIntentDatabase {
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

    /// Enqueues a non-blocking FIFO upsert of a local smart-order parent row immediately on the
    /// caller thread (preserving exact enqueue order) and returns a one-shot receiver carrying
    /// the SQLite commit result so callers can wait off `LocalSet` or poll via `try_recv`.
    ///
    /// # Errors
    ///
    /// Returns an error if the writer channel has shut down.
    pub fn enqueue_upsert_smart_order_parent_with_ack(
        &self,
        row: &PersistedSmartOrderParent,
    ) -> anyhow::Result<mpsc::Receiver<anyhow::Result<()>>> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::UpsertSmartOrderParent {
            seq,
            row: Box::new(row.clone()),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(rx)
    }

    /// Enqueues a non-blocking FIFO upsert of a local smart-order parent row without waiting for
    /// the writer thread's commit reply (used for best-effort non-terminal checkpoints so `LocalSet`
    /// never blocks behind a write-locked SQLite writer while preserving strict FIFO ordering).
    ///
    /// # Errors
    ///
    /// Returns an error if the writer channel has shut down.
    pub fn enqueue_upsert_smart_order_parent(
        &self,
        row: &PersistedSmartOrderParent,
    ) -> anyhow::Result<()> {
        let _rx = self.enqueue_upsert_smart_order_parent_with_ack(row)?;
        Ok(())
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

    /// Non-blocking WAL read-only snapshot variant of [`Self::load_active_smart_order_parents`].
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn load_active_smart_order_parents_readonly(
        &self,
    ) -> anyhow::Result<Vec<PersistedSmartOrderParent>> {
        match self.open_readonly_snapshot_conn()? {
            Some(conn) => query_load_active_smart_order_parents(&conn, self.inner.account_id),
            None => self.load_active_smart_order_parents(),
        }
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

    /// Non-blocking WAL read-only snapshot variant of [`Self::load_smart_order_parents`].
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn load_smart_order_parents_readonly(
        &self,
        limit: usize,
    ) -> anyhow::Result<Vec<PersistedSmartOrderParent>> {
        match self.open_readonly_snapshot_conn()? {
            Some(conn) => query_load_smart_order_parents(&conn, self.inner.account_id, limit),
            None => self.load_smart_order_parents(limit),
        }
    }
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

pub(super) fn query_load_active_smart_order_parents(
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

pub(super) fn query_load_smart_order_parents(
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
