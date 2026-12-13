use std::sync::{atomic::Ordering, mpsc};

use nautilus_model::{enums::OrderSide, identifiers::AccountId};
use rusqlite::{Connection, params};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use smart_orders::{SmartOrderAlgoState, SmartOrderKind, SmartOrderParent, SmartOrderStatus};
use velo_command::protocol::CommandError;

use super::{VeloIntentDatabase, writer::DbCommand};

/// Internal algorithm state stored in `smart_order_parents.state_json`.
///
/// Ownership metadata (`owner_strategy_id`, `owner_epoch`, `run_epoch`) and top-level parent
/// columns live strictly in first-class SQLite columns and are committed atomically in the same
/// transaction; `state_json` holds ONLY internal algorithm execution state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PersistedSmartOrderAlgoPayload {
    size_increment: Decimal,
    price_increment: Decimal,
    slice_index: u32,
    active_child_id: Option<String>,
    active_child_qty: Decimal,
    active_child_price: Option<Decimal>,
    active_child_filled_qty: Decimal,
    awaiting_cancel_confirm: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cancel_target_status: Option<SmartOrderStatus>,
    algo: SmartOrderAlgoState,
    last_error: Option<String>,
}

/// Maps a [`SmartOrderParent`] to its SQLite [`PersistedSmartOrderParent`] row, storing ownership
/// fields in first-class columns and ONLY internal algorithm state in `state_json`.
///
/// # Errors
///
/// Returns an error if serializing the internal algorithm state payload into JSON fails.
pub fn parent_to_persisted(
    parent: &SmartOrderParent,
) -> Result<PersistedSmartOrderParent, CommandError> {
    let payload = PersistedSmartOrderAlgoPayload {
        size_increment: parent.size_increment,
        price_increment: parent.price_increment,
        slice_index: parent.slice_index,
        active_child_id: parent.active_child_id.clone(),
        active_child_qty: parent.active_child_qty,
        active_child_price: parent.active_child_price,
        active_child_filled_qty: parent.active_child_filled_qty,
        awaiting_cancel_confirm: parent.awaiting_cancel_confirm,
        cancel_target_status: parent.cancel_target_status,
        algo: parent.algo.clone(),
        last_error: parent.last_error.clone(),
    };
    let state_json = serde_json::to_string(&payload)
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
        owner_strategy_id: parent.owner_strategy_id.clone(),
        owner_epoch: parent.owner_epoch,
        run_epoch: parent.run_epoch,
        seed: parent.seed,
        state_json,
        created_at_ms: parent.created_at_ms,
        updated_at_ms: parent.updated_at_ms,
    })
}

fn parse_kind(raw: &str) -> Result<SmartOrderKind, CommandError> {
    SmartOrderKind::parse(raw).ok_or_else(|| {
        CommandError::new(
            "algo_recovery_failed",
            format!("invalid smart_order_parents.kind {raw:?}"),
        )
    })
}

fn parse_status(raw: &str) -> Result<SmartOrderStatus, CommandError> {
    SmartOrderStatus::parse(raw).ok_or_else(|| {
        CommandError::new(
            "algo_recovery_failed",
            format!("invalid smart_order_parents.status {raw:?}"),
        )
    })
}

fn parse_side(raw: &str) -> Result<OrderSide, CommandError> {
    match raw.to_ascii_uppercase().as_str() {
        "BUY" => Ok(OrderSide::Buy),
        "SELL" => Ok(OrderSide::Sell),
        _ => Err(CommandError::new(
            "algo_recovery_failed",
            format!("invalid smart_order_parents.side {raw:?}"),
        )),
    }
}

/// Reconstructs a [`SmartOrderParent`] strictly from first-class SQLite columns and the internal
/// algorithm state stored in `row.state_json`.
///
/// # Errors
///
/// Returns a [`CommandError`] if any persisted column or `state_json` is invalid.
pub fn persisted_to_parent(
    row: &PersistedSmartOrderParent,
) -> Result<SmartOrderParent, CommandError> {
    let payload: PersistedSmartOrderAlgoPayload =
        serde_json::from_str(&row.state_json).map_err(|e| {
            CommandError::new(
                "algo_recovery_failed",
                format!(
                    "failed to decode internal algorithm state_json for smart order {}: {e}",
                    row.parent_id
                ),
            )
        })?;
    let total_qty = Decimal::from_str_exact(&row.total_qty).map_err(|e| {
        CommandError::new(
            "algo_recovery_failed",
            format!(
                "invalid smart_order_parents.total_qty for {}: {e}",
                row.parent_id
            ),
        )
    })?;
    let filled_qty = Decimal::from_str_exact(&row.filled_qty).map_err(|e| {
        CommandError::new(
            "algo_recovery_failed",
            format!(
                "invalid smart_order_parents.filled_qty for {}: {e}",
                row.parent_id
            ),
        )
    })?;
    let remaining_qty = Decimal::from_str_exact(&row.remaining_qty).map_err(|e| {
        CommandError::new(
            "algo_recovery_failed",
            format!(
                "invalid smart_order_parents.remaining_qty for {}: {e}",
                row.parent_id
            ),
        )
    })?;
    let price_bound = row
        .price_bound
        .as_deref()
        .map(Decimal::from_str_exact)
        .transpose()
        .map_err(|e| {
            CommandError::new(
                "algo_recovery_failed",
                format!(
                    "invalid smart_order_parents.price_bound for {}: {e}",
                    row.parent_id
                ),
            )
        })?;

    Ok(SmartOrderParent {
        parent_id: row.parent_id.clone(),
        kind: parse_kind(&row.kind)?,
        account_id: row.account_id.clone(),
        instrument_id: row.instrument_id.clone(),
        side: parse_side(&row.side)?,
        reduce_only: row.reduce_only,
        total_qty,
        filled_qty,
        remaining_qty,
        size_increment: payload.size_increment,
        price_increment: payload.price_increment,
        slice_index: payload.slice_index,
        deadline_ms: row.deadline_ms,
        price_bound,
        owner_epoch: row.owner_epoch,
        run_epoch: row.run_epoch,
        seed: row.seed,
        owner_strategy_id: row.owner_strategy_id.clone(),
        status: parse_status(&row.status)?,
        active_child_id: payload.active_child_id,
        active_child_qty: payload.active_child_qty,
        active_child_price: payload.active_child_price,
        active_child_filled_qty: payload.active_child_filled_qty,
        awaiting_cancel_confirm: payload.awaiting_cancel_confirm,
        cancel_target_status: payload.cancel_target_status,
        algo: payload.algo,
        created_at_ms: row.created_at_ms,
        updated_at_ms: row.updated_at_ms,
        last_error: payload.last_error,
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
    pub owner_strategy_id: Option<String>,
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
    let owner_strategy_id: Option<String> = row.get(12)?;
    let owner_epoch: i64 = row.get(13)?;
    let run_epoch: i64 = row.get(14)?;
    let seed: i64 = row.get(15)?;
    let created_at_ms: i64 = row.get(17)?;
    let updated_at_ms: i64 = row.get(18)?;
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
        owner_strategy_id,
        owner_epoch: u64::try_from(owner_epoch).unwrap_or(1),
        run_epoch: u64::try_from(run_epoch).unwrap_or(1),
        seed: seed as u64,
        state_json: row.get(16)?,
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
                owner_strategy_id, owner_epoch, run_epoch, seed, state_json,
                created_at_ms, updated_at_ms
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
                owner_strategy_id, owner_epoch, run_epoch, seed, state_json,
                created_at_ms, updated_at_ms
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
