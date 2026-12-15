use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
    mpsc::{self, SyncSender},
};

use ahash::AHashMap;
use nautilus_model::{
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId},
    orders::{Order, OrderAny},
};
use rusqlite::{Connection, TransactionBehavior, params};
use velo_venues::IntentPersistenceWriter;

use super::{
    AccountRiskSettings, DbHealthState, NativeOrderAttempt, PersistedNukeTask,
    PersistedOrderIntent, PersistedSmartOrderParent, RiskLimitUpdate,
    fence::{CheckpointNotifier, OrderListEntries, run_final_checkpoint},
    repo_intents::{
        insert_order_intent_row, query_known_native_venue_order_ids, query_load_index_order_client,
        query_load_order, query_load_orders, query_load_risk_settings, query_order_intent_by_cloid,
        query_order_intents, query_pending_native_attempts,
    },
    repo_nuke::{query_load_active_nuke_task, query_load_latest_nuke_task},
    repo_smart_orders::{query_load_active_smart_order_parents, query_load_smart_order_parents},
};

const MAX_WRITE_BATCH_OPS: usize = 64;

pub(super) enum DbCommand {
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
    /// Per-row FIFO-ordered synchronous `DELETE` transaction whose own SQLite commit result is
    /// delivered directly over its private `reply` channel (never via shared `pending_async_error`).
    DeleteOrderCommitted {
        seq: u64,
        client_order_id: ClientOrderId,
        reply: SyncSender<Result<bool, rusqlite::Error>>,
    },
    FlushAllIntents {
        seq: u64,
        reply: SyncSender<anyhow::Result<()>>,
    },
    // Synchronous low-frequency mutations & barriers (run strictly after all prior queued writes)
    SyncBarrier {
        reply: SyncSender<anyhow::Result<()>>,
    },
    ConfigureRiskLimits {
        seq: u64,
        update: RiskLimitUpdate,
        reply: SyncSender<anyhow::Result<AccountRiskSettings>>,
    },
    SaveRiskSettings {
        seq: u64,
        settings: AccountRiskSettings,
        reply: SyncSender<anyhow::Result<()>>,
    },
    ClearRiskLimits {
        seq: u64,
        max_adverse_price_bps: Option<u32>,
        max_spread_bps: Option<u32>,
        reply: SyncSender<anyhow::Result<AccountRiskSettings>>,
    },
    SetRiskPaused {
        seq: u64,
        paused: bool,
        reply: SyncSender<anyhow::Result<(AccountRiskSettings, u64)>>,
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
    SetRestoredReconcile {
        required: bool,
        current: Box<dyn FnOnce() -> bool + Send>,
        reply: SyncSender<anyhow::Result<bool>>,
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

pub(super) struct WriterState {
    pub(super) committed_write_count: Arc<AtomicU64>,
    pub(super) checkpoint_notifier: Option<Arc<CheckpointNotifier>>,
    pub(super) health: Arc<DbHealthState>,
}

pub(super) fn run_writer_loop(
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
    let mut risk_pause_commit_seq: u64 = 0;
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
                        &mut risk_pause_commit_seq,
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

pub(super) fn commit_async_batch(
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
    risk_pause_commit_seq: &mut u64,
    health: &DbHealthState,
) {
    match cmd {
        DbCommand::DeleteOrderCommitted {
            seq,
            client_order_id,
            reply,
        } => {
            let res: Result<bool, rusqlite::Error> = (|| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let affected = tx.execute(
                    "DELETE FROM order_intents WHERE account_id = ?1 AND client_order_id = ?2",
                    params![account_id.as_str(), client_order_id.as_str()],
                )?;
                tx.commit()?;
                Ok(affected > 0)
            })();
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
        DbCommand::ConfigureRiskLimits { seq, update, reply } => {
            let res: anyhow::Result<AccountRiskSettings> = (|| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "INSERT INTO account_risk_settings (
                        account_id, max_order_notional, max_market_exposure,
                        max_account_exposure, max_adverse_price_bps, max_spread_bps, paused
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)
                     ON CONFLICT(account_id) DO UPDATE SET
                        max_order_notional = COALESCE(excluded.max_order_notional, account_risk_settings.max_order_notional),
                        max_market_exposure = COALESCE(excluded.max_market_exposure, account_risk_settings.max_market_exposure),
                        max_account_exposure = COALESCE(excluded.max_account_exposure, account_risk_settings.max_account_exposure),
                        max_adverse_price_bps = COALESCE(excluded.max_adverse_price_bps, account_risk_settings.max_adverse_price_bps),
                        max_spread_bps = COALESCE(excluded.max_spread_bps, account_risk_settings.max_spread_bps)",
                    params![
                        account_id.as_str(),
                        update
                            .max_order_notional
                            .map(|d| d.normalize().to_string()),
                        update
                            .max_market_exposure
                            .map(|d| d.normalize().to_string()),
                        update
                            .max_account_exposure
                            .map(|d| d.normalize().to_string()),
                        update.max_adverse_price_bps.map(|v| v.to_string()),
                        update.max_spread_bps.map(|v| v.to_string()),
                    ],
                )?;
                let updated = query_load_risk_settings(&tx, account_id)?;
                tx.commit()?;
                Ok(updated)
            })();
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
        DbCommand::SaveRiskSettings {
            seq,
            settings,
            reply,
        } => {
            let res: anyhow::Result<()> = (|| {
                settings.validate().map_err(anyhow::Error::msg)?;
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "INSERT INTO account_risk_settings (
                        account_id, max_order_notional, max_market_exposure,
                        max_account_exposure, max_adverse_price_bps, max_spread_bps, paused
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(account_id) DO UPDATE SET
                        max_order_notional = excluded.max_order_notional,
                        max_market_exposure = excluded.max_market_exposure,
                        max_account_exposure = excluded.max_account_exposure,
                        max_adverse_price_bps = excluded.max_adverse_price_bps,
                        max_spread_bps = excluded.max_spread_bps,
                        paused = excluded.paused",
                    params![
                        account_id.as_str(),
                        settings
                            .max_order_notional
                            .map(|d| d.normalize().to_string()),
                        settings
                            .max_market_exposure
                            .map(|d| d.normalize().to_string()),
                        settings
                            .max_account_exposure
                            .map(|d| d.normalize().to_string()),
                        settings.max_adverse_price_bps.map(|v| v.to_string()),
                        settings.max_spread_bps.map(|v| v.to_string()),
                        i64::from(settings.paused),
                    ],
                )?;
                tx.commit()?;
                Ok(())
            })();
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
        DbCommand::ClearRiskLimits {
            seq,
            max_adverse_price_bps,
            max_spread_bps,
            reply,
        } => {
            let res: anyhow::Result<AccountRiskSettings> = (|| {
                AccountRiskSettings {
                    max_adverse_price_bps,
                    max_spread_bps,
                    ..AccountRiskSettings::default()
                }
                .validate()
                .map_err(anyhow::Error::msg)?;
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "INSERT INTO account_risk_settings (
                        account_id, max_order_notional, max_market_exposure,
                        max_account_exposure, max_adverse_price_bps, max_spread_bps, paused
                     )
                     VALUES (?1, NULL, NULL, NULL, ?2, ?3, 0)
                     ON CONFLICT(account_id) DO UPDATE SET
                        max_order_notional = NULL,
                        max_market_exposure = NULL,
                        max_account_exposure = NULL,
                        max_adverse_price_bps = COALESCE(excluded.max_adverse_price_bps, account_risk_settings.max_adverse_price_bps),
                        max_spread_bps = COALESCE(excluded.max_spread_bps, account_risk_settings.max_spread_bps)",
                    params![
                        account_id.as_str(),
                        max_adverse_price_bps.map(|v| v.to_string()),
                        max_spread_bps.map(|v| v.to_string()),
                    ],
                )?;
                let updated = query_load_risk_settings(&tx, account_id)?;
                tx.commit()?;
                Ok(updated)
            })();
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
        DbCommand::SetRiskPaused { seq, paused, reply } => {
            let res: anyhow::Result<(AccountRiskSettings, u64)> = (|| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "INSERT INTO account_risk_settings (
                        account_id, max_order_notional, max_market_exposure,
                        max_account_exposure, max_adverse_price_bps, max_spread_bps, paused
                     )
                     VALUES (?1, NULL, NULL, NULL, NULL, NULL, ?2)
                     ON CONFLICT(account_id) DO UPDATE SET
                        paused = excluded.paused",
                    params![account_id.as_str(), i64::from(paused)],
                )?;
                let updated = query_load_risk_settings(&tx, account_id)?;
                tx.commit()?;
                *risk_pause_commit_seq = risk_pause_commit_seq.saturating_add(1);
                Ok((updated, *risk_pause_commit_seq))
            })();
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
                     WHERE sequence = ?2 AND account_id = ?3 AND venue_order_id IS NULL",
                    params![reason, sequence, account_id.as_str()],
                )
                .map_err(anyhow::Error::from)
                .and_then(|updated| {
                    if updated == 1 {
                        Ok(())
                    } else {
                        anyhow::bail!(
                            "Expected 1 native_order_attempts row to update for sequence {sequence}, updated {updated}"
                        )
                    }
                });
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
        DbCommand::SetRestoredReconcile {
            required,
            current,
            reply,
        } => {
            let res = (|| -> anyhow::Result<bool> {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "UPDATE db_meta SET restored_requires_reconcile = ?1 WHERE id = 1",
                    [required],
                )?;
                if !current() {
                    // A stale snapshot is not a storage fault. Roll back without
                    // changing the health cache or advertising a durable clear.
                    tx.rollback()?;
                    return Ok(false);
                }
                tx.commit()?;
                Ok(true)
            })();
            match &res {
                Ok(true) => {
                    health.writable.store(true, Ordering::Release);
                    if let Some(n) = checkpoint_notifier {
                        n.note_commits(1);
                    }
                }
                Ok(false) => {}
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
                        owner_strategy_id, owner_epoch, run_epoch, seed, state_json,
                        created_at_ms, updated_at_ms
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19)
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
                        owner_strategy_id = excluded.owner_strategy_id,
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
                        row.owner_strategy_id,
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
