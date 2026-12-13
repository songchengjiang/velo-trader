use std::sync::{atomic::Ordering, mpsc};

use nautilus_model::identifiers::AccountId;
use rusqlite::{Connection, OptionalExtension, params};

use super::{NukeTaskState, VeloIntentDatabase, writer::DbCommand};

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

impl VeloIntentDatabase {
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

    /// Non-blocking WAL read-only snapshot variant of [`Self::load_latest_nuke_task`].
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails or the stored state string is invalid.
    pub fn load_latest_nuke_task_readonly(&self) -> anyhow::Result<Option<PersistedNukeTask>> {
        match self.open_readonly_snapshot_conn()? {
            Some(conn) => query_load_latest_nuke_task(&conn, self.inner.account_id),
            None => self.load_latest_nuke_task(),
        }
    }
}

pub(super) fn query_load_latest_nuke_task(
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

pub(super) fn query_load_active_nuke_task(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Option<PersistedNukeTask>> {
    let latest = query_load_latest_nuke_task(conn, account_id)?;
    Ok(latest.filter(|task| task.state.is_in_progress()))
}
