use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use rusqlite::{
    Connection, DatabaseName, OpenFlags, OptionalExtension, TransactionBehavior, params,
};
use tokio::sync::{Notify, RwLock};

#[cfg(test)]
use crate::strategy::latency_probe;

use super::{
    Journal, JournalError, OrderFact, OrderState, open_wal, parse_quantity, receipt_path,
    writer::Writer,
};

const MAX_PENDING_ACKS: usize = 256;
const ACK_BATCH_SIZE: usize = 32;

pub(super) struct AckBuffer {
    writer: Writer,
    reader: Mutex<AckReader>,
    pending_count: AtomicUsize,
    available: Notify,
    // Serialize staging with authoritative order transitions, without gating receipt fsync.
    order_gate: Arc<RwLock<()>>,
}

struct AckReader {
    connection: Connection,
    pending: VecDeque<Arc<PendingAck>>,
    sequence: i64,
}

struct PendingAck {
    sequence: i64,
    venue_order_id: String,
    cloid: Option<String>,
    state: Option<OrderState>,
    base_sequence: i64,
    payload: String,
}

enum StagedAck {
    Recorded { advanced: bool, queued: bool },
    Full(OrderFact),
}

pub(super) enum ReceiptLookup {
    Venue {
        oid: String,
        client_order_id: Option<String>,
    },
    Client(String),
}

#[derive(Default)]
pub(super) struct AcknowledgmentContext {
    pub(super) cloid: Option<String>,
    pub(super) state: Option<(i64, OrderState)>,
    pub(super) identity_conflict: bool,
}

impl AckBuffer {
    pub(super) fn open(path: &Path, account: &Arc<str>) -> Result<Self, JournalError> {
        let receipt_path = receipt_path(path);
        let receipts = open_wal(&receipt_path)?;
        receipts.execute_batch(
            "CREATE TABLE IF NOT EXISTS order_acknowledgments (
                 account TEXT NOT NULL,
                 venue_order_id TEXT NOT NULL,
                 cloid TEXT,
                 status TEXT,
                 terminal INTEGER,
                 filled_qty TEXT,
                 base_sequence INTEGER NOT NULL,
                 payload TEXT NOT NULL,
                 PRIMARY KEY (account, venue_order_id),
                 UNIQUE (account, cloid)
             );",
        )?;

        let reader = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let receipt_name = receipt_path
            .to_str()
            .ok_or(JournalError::Invalid("receipt path"))?;
        reader.execute("ATTACH DATABASE ?1 AS receipts", [receipt_name])?;
        if !reader.is_readonly(DatabaseName::Attached("receipts"))? {
            return Err(JournalError::Invalid("writable receipt reader attachment"));
        }
        reader.pragma_update(None, "temp_store", "MEMORY")?;
        reader.execute_batch(
            "CREATE TEMP TABLE ack_links (
                 sequence INTEGER NOT NULL,
                 account TEXT NOT NULL,
                 cloid TEXT NOT NULL,
                 venue_order_id TEXT NOT NULL,
                 PRIMARY KEY (account, cloid),
                 UNIQUE (account, venue_order_id)
             );
             CREATE TEMP TABLE ack_states (
                 sequence INTEGER PRIMARY KEY,
                 account TEXT NOT NULL,
                 venue_order_id TEXT NOT NULL,
                 base_sequence INTEGER NOT NULL,
                 status TEXT NOT NULL,
                 terminal INTEGER NOT NULL,
                 filled_qty TEXT
             );
             CREATE INDEX ack_states_latest ON ack_states (account, venue_order_id, sequence DESC);
             CREATE TEMP VIEW receipt_links AS
                 SELECT account, cloid, venue_order_id FROM ack_links
                 UNION ALL
                 SELECT r.account, r.cloid, r.venue_order_id FROM receipts.order_acknowledgments r
                 WHERE r.cloid IS NOT NULL AND NOT EXISTS (
                     SELECT 1 FROM ack_links a WHERE a.account = r.account AND a.cloid = r.cloid);
             CREATE TEMP VIEW valid_receipt_links AS
                 SELECT r.account, r.cloid, r.venue_order_id FROM receipt_links r
                 JOIN main.order_intents i USING (account, cloid)
                 WHERE (i.venue_order_id IS NULL OR i.venue_order_id = r.venue_order_id)
                 AND NOT EXISTS (SELECT 1 FROM main.order_intents other
                     WHERE other.account = r.account AND other.venue_order_id = r.venue_order_id
                     AND other.cloid <> r.cloid);
             CREATE TEMP VIEW linked_order_intents AS
                 SELECT account, cloid, client_order_id, venue_order_id FROM main.order_intents
                 WHERE venue_order_id IS NOT NULL
                 UNION ALL
                 SELECT r.account, r.cloid, i.client_order_id, r.venue_order_id FROM valid_receipt_links r
                 JOIN main.order_intents i USING (account, cloid) WHERE i.venue_order_id IS NULL;
             CREATE TEMP VIEW receipt_intents AS
                 SELECT i.rowid AS rowid, i.account, i.cloid, i.client_order_id, i.intent,
                        i.venue_order_id, i.rejection, (SELECT r.venue_order_id FROM valid_receipt_links r
                            WHERE r.account = i.account AND r.cloid = i.cloid) AS receipt_venue_order_id
                 FROM main.order_intents i;
             CREATE TEMP VIEW order_intents AS
                 SELECT rowid, account, cloid, client_order_id, intent,
                        COALESCE(venue_order_id, receipt_venue_order_id) AS venue_order_id,
                        CASE WHEN receipt_venue_order_id IS NULL THEN rejection END AS rejection
                 FROM receipt_intents;
             CREATE TEMP VIEW latest_receipts AS
                 SELECT a.account, a.venue_order_id, a.base_sequence, a.status, a.terminal, a.filled_qty
                 FROM ack_states a WHERE a.sequence = (SELECT max(b.sequence) FROM ack_states b
                     WHERE b.account = a.account AND b.venue_order_id = a.venue_order_id)
                 UNION ALL
                 SELECT r.account, r.venue_order_id, r.base_sequence, r.status, r.terminal, r.filled_qty
                 FROM receipts.order_acknowledgments r WHERE r.status IS NOT NULL AND NOT EXISTS (
                     SELECT 1 FROM ack_states a WHERE a.account = r.account
                     AND a.venue_order_id = r.venue_order_id);
             CREATE TEMP VIEW current_receipt_states AS
                 SELECT r.* FROM latest_receipts r WHERE r.base_sequence = COALESCE((
                     SELECT max(e.sequence) FROM main.order_events e
                     WHERE e.account = r.account AND e.venue_order_id = r.venue_order_id), 0);
             CREATE TEMP VIEW order_events AS
                 SELECT e.sequence, e.account, e.venue_order_id, e.venue_timestamp_ns,
                        e.status, e.terminal, e.filled_qty
                 FROM main.order_events e WHERE NOT EXISTS (
                     SELECT 1 FROM current_receipt_states r
                     WHERE r.account = e.account AND r.venue_order_id = e.venue_order_id)
                 UNION ALL
                 SELECT base_sequence, account, venue_order_id, NULL, status, terminal, filled_qty
                 FROM current_receipt_states;",
        )?;
        Ok(Self {
            writer: Writer::start("velo-receipts", receipts, Arc::clone(account))?,
            reader: Mutex::new(AckReader {
                connection: reader,
                pending: VecDeque::new(),
                sequence: 0,
            }),
            pending_count: AtomicUsize::new(0),
            available: Notify::new(),
            order_gate: Arc::default(),
        })
    }

    fn queued(&self) -> usize {
        self.pending_count.load(Ordering::Acquire)
    }

    fn flush_batch(&self, connection: &mut Connection, account: &str) -> Result<(), JournalError> {
        let batch = {
            let reader = self.reader.lock().map_err(|_| JournalError::Poisoned)?;
            reader
                .pending
                .iter()
                .take(ACK_BATCH_SIZE)
                .cloned()
                .collect::<Vec<_>>()
        };
        let Some(last) = batch.last() else {
            return Ok(());
        };
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut previous = transaction.prepare_cached(
                "SELECT base_sequence, status, filled_qty FROM order_acknowledgments
                 WHERE account = ?1 AND venue_order_id = ?2 AND status IS NOT NULL",
            )?;
            let mut insert = transaction.prepare_cached(
                "INSERT INTO order_acknowledgments
                     (account, venue_order_id, cloid, status, terminal, filled_qty, base_sequence, payload)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT (account, venue_order_id) DO UPDATE SET
                     cloid = COALESCE(order_acknowledgments.cloid, excluded.cloid),
                     status = COALESCE(excluded.status, order_acknowledgments.status),
                     terminal = COALESCE(excluded.terminal, order_acknowledgments.terminal),
                     filled_qty = CASE WHEN excluded.status IS NULL THEN order_acknowledgments.filled_qty
                                       ELSE excluded.filled_qty END,
                     base_sequence = CASE WHEN excluded.status IS NULL THEN order_acknowledgments.base_sequence
                                          ELSE excluded.base_sequence END,
                     payload = CASE WHEN excluded.status IS NULL AND order_acknowledgments.status IS NOT NULL
                                    THEN order_acknowledgments.payload ELSE excluded.payload END
                 WHERE excluded.cloid IS NULL OR order_acknowledgments.cloid IS NULL
                    OR excluded.cloid = order_acknowledgments.cloid",
            )?;
            for receipt in &batch {
                let mut state = receipt.state.as_ref();
                if let Some(incoming) = state
                    && let Some(stored) = previous
                        .query_row(params![account, receipt.venue_order_id], read_state_fields)
                        .optional()?
                {
                    let (sequence, stored) = decode_state(stored)?;
                    if receipt.base_sequence < sequence
                        || receipt.base_sequence == sequence && !incoming.advances(&stored)
                    {
                        state = None;
                    }
                }
                let changed = insert.execute(params![
                    account,
                    receipt.venue_order_id,
                    receipt.cloid,
                    state.map(|state| state.status.as_ref()),
                    state.map(|state| state.status.is_closed()),
                    state
                        .and_then(|state| state.filled_qty)
                        .map(|qty| qty.to_string()),
                    receipt.base_sequence,
                    receipt.payload,
                ])?;
                if changed == 0 {
                    return Err(JournalError::Invalid("acknowledgment identity"));
                }
            }
        }
        #[cfg(test)]
        let started = latency_probe::now();
        let commit = transaction.commit();
        #[cfg(test)]
        latency_probe::elapsed("sqlite_ack_batch_commit", started);
        commit?;

        // The read overlay remains available through the sidecar commit and cleanup.
        let mut reader = self.reader.lock().map_err(|_| JournalError::Poisoned)?;
        reader.remove_committed(last.sequence)?;
        self.pending_count
            .store(reader.pending.len(), Ordering::Release);
        Ok(())
    }
}

type StateFields = (i64, String, Option<String>);

fn read_state_fields(row: &rusqlite::Row<'_>) -> rusqlite::Result<StateFields> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

fn decode_state(
    (base_sequence, status, filled_qty): StateFields,
) -> Result<(i64, OrderState), JournalError> {
    let status = status
        .parse()
        .map_err(|_| JournalError::Invalid("stored receipt status"))?;
    let filled_qty = filled_qty.as_deref().map(parse_quantity).transpose()?;
    Ok((
        base_sequence,
        OrderState {
            status,
            venue_timestamp: None,
            filled_qty,
        },
    ))
}

impl AckReader {
    fn stage(&mut self, fact: OrderFact, account: &str) -> Result<StagedAck, JournalError> {
        if self.pending.len() == MAX_PENDING_ACKS {
            return Ok(StagedAck::Full(fact));
        }
        let transaction = self.connection.transaction()?;
        fact.check_ack_identity(&transaction, account)?;
        if let Some(instrument) = &fact.instrument_id
            && transaction.query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM linked_order_intents i JOIN account_risk_reservations r USING (account, cloid)
                     WHERE i.account = ?1 AND i.venue_order_id = ?2 AND r.instrument <> ?4
                     UNION ALL
                     SELECT 1 FROM main.order_intents i JOIN account_risk_reservations r USING (account, cloid)
                     WHERE i.account = ?1 AND (i.cloid = ?3 COLLATE NOCASE OR i.client_order_id = ?3)
                     AND r.instrument <> ?4
                 )",
                params![account, fact.venue_order_id, fact.client_order_id, instrument],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Ok(StagedAck::Recorded {
                advanced: false,
                queued: false,
            });
        }
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(JournalError::Invalid("acknowledgment sequence"))?;
        let cloid: Option<String> = transaction
            .query_row(
                "INSERT INTO ack_links (sequence, account, cloid, venue_order_id)
                 SELECT ?4, ?1, i.cloid, ?2 FROM (
                     SELECT cloid FROM main.order_intents WHERE account = ?1
                     AND cloid = ?3 COLLATE NOCASE AND venue_order_id IS NULL
                     UNION
                     SELECT cloid FROM main.order_intents WHERE account = ?1
                     AND client_order_id = ?3 AND venue_order_id IS NULL
                 ) i WHERE NOT EXISTS (SELECT 1 FROM linked_order_intents l
                                       WHERE l.account = ?1 AND l.venue_order_id = ?2)
                 AND NOT EXISTS (SELECT 1 FROM valid_receipt_links r
                                 WHERE r.account = ?1 AND r.cloid = i.cloid)
                 RETURNING cloid",
                params![account, fact.venue_order_id, fact.client_order_id, sequence],
                |row| row.get(0),
            )
            .optional()?;
        let state = fact.advanced_state(&transaction, account)?;
        let base_sequence = if let Some(state) = &state {
            // Receipt and main event sequences are independent. The receipt stays current
            // until a later authoritative event advances the primary stream for this order.
            let base_sequence = transaction.query_row(
                "SELECT COALESCE(max(sequence), 0) FROM main.order_events
                 WHERE account = ?1 AND venue_order_id = ?2",
                params![account, fact.venue_order_id],
                |row| row.get::<_, i64>(0),
            )?;
            transaction.execute(
                "INSERT INTO ack_states (sequence, account, venue_order_id, base_sequence,
                                         status, terminal, filled_qty)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    sequence,
                    account,
                    fact.venue_order_id,
                    base_sequence,
                    state.status.as_ref(),
                    state.status.is_closed(),
                    state.filled_qty.map(|qty| qty.to_string())
                ],
            )?;
            base_sequence
        } else {
            0
        };
        transaction.commit()?;
        let advanced = state.is_some();
        let queued = cloid.is_some() || advanced;
        if queued {
            self.sequence = sequence;
            self.pending.push_back(Arc::new(PendingAck {
                sequence,
                venue_order_id: fact.venue_order_id,
                cloid,
                state,
                base_sequence,
                payload: fact.payload,
            }));
        }
        Ok(StagedAck::Recorded { advanced, queued })
    }

    fn remove_committed(&mut self, sequence: i64) -> Result<(), JournalError> {
        let transaction = self.connection.transaction()?;
        transaction.execute("DELETE FROM ack_links WHERE sequence <= ?1", [sequence])?;
        transaction.execute("DELETE FROM ack_states WHERE sequence <= ?1", [sequence])?;
        transaction.commit()?;
        while self
            .pending
            .front()
            .is_some_and(|ack| ack.sequence <= sequence)
        {
            self.pending.pop_front();
        }
        Ok(())
    }
}

impl ReceiptLookup {
    fn read(
        self,
        connection: &Connection,
        account: &str,
    ) -> Result<AcknowledgmentContext, JournalError> {
        match self {
            Self::Client(cloid) => {
                let cloid = connection
                    .query_row(
                        "SELECT cloid FROM valid_receipt_links WHERE account = ?1 AND cloid = ?2",
                        params![account, cloid],
                        |row| row.get(0),
                    )
                    .optional()?;
                Ok(AcknowledgmentContext {
                    cloid,
                    ..AcknowledgmentContext::default()
                })
            }
            Self::Venue {
                oid,
                client_order_id,
            } => {
                let identity_conflict = if let Some(client_order_id) = client_order_id {
                    connection.query_row(
                        "SELECT EXISTS (SELECT 1 FROM valid_receipt_links r
                         JOIN main.order_intents i USING (account, cloid)
                         WHERE r.account = ?1 AND r.venue_order_id <> ?2
                         AND (i.cloid = ?3 COLLATE NOCASE OR i.client_order_id = ?3))",
                        params![account, oid, client_order_id],
                        |row| row.get(0),
                    )?
                } else {
                    false
                };
                if identity_conflict {
                    return Ok(AcknowledgmentContext {
                        identity_conflict: true,
                        ..AcknowledgmentContext::default()
                    });
                }
                let cloid = connection.query_row(
                    "SELECT cloid FROM valid_receipt_links WHERE account = ?1 AND venue_order_id = ?2",
                    params![account, oid], |row| row.get(0),
                ).optional()?;
                let state = connection
                    .query_row(
                        "SELECT base_sequence, status, filled_qty FROM current_receipt_states
                     WHERE account = ?1 AND venue_order_id = ?2",
                        params![account, oid],
                        read_state_fields,
                    )
                    .optional()?
                    .map(decode_state)
                    .transpose()?;
                Ok(AcknowledgmentContext {
                    cloid,
                    state,
                    identity_conflict,
                })
            }
        }
    }
}

impl Journal {
    pub(crate) fn queued_acks(&self) -> usize {
        self.acknowledgments.queued()
    }

    pub(crate) async fn wait_for_acks(&self) {
        while self.queued_acks() == 0 {
            self.acknowledgments.available.notified().await;
        }
    }

    pub(crate) async fn flush_acks(&self) -> Result<(), JournalError> {
        if self.queued_acks() == 0 {
            return Ok(());
        }
        let buffer = Arc::clone(&self.acknowledgments);
        self.acknowledgments
            .writer
            .run(move |connection, account| buffer.flush_batch(connection, account))
            .await
    }

    pub(super) async fn stage_ack(&self, mut fact: OrderFact) -> Result<bool, JournalError> {
        loop {
            let gate = Arc::clone(&self.acknowledgments.order_gate)
                .read_owned()
                .await;
            let buffer = Arc::clone(&self.acknowledgments);
            let account = Arc::clone(&self.account);
            let staged = tokio::task::spawn_blocking(move || {
                let _gate = gate;
                let mut reader = buffer.reader.lock().map_err(|_| JournalError::Poisoned)?;
                let result = reader.stage(fact, &account)?;
                buffer
                    .pending_count
                    .store(reader.pending.len(), Ordering::Release);
                if matches!(result, StagedAck::Recorded { queued: true, .. }) {
                    buffer.available.notify_one();
                }
                Ok::<_, JournalError>(result)
            })
            .await??;
            match staged {
                StagedAck::Recorded { advanced, .. } => return Ok(advanced),
                StagedAck::Full(overflow) => {
                    self.flush_acks().await?;
                    fact = overflow;
                }
            }
        }
    }

    pub(super) async fn run_ack_read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        let gate = Arc::clone(&self.acknowledgments.order_gate)
            .read_owned()
            .await;
        let buffer = Arc::clone(&self.acknowledgments);
        let account = Arc::clone(&self.account);
        tokio::task::spawn_blocking(move || {
            let _gate = gate;
            let mut reader = buffer.reader.lock().map_err(|_| JournalError::Poisoned)?;
            let transaction = reader.connection.transaction()?;
            let result = read(&transaction, &account)?;
            transaction.commit()?;
            Ok(result)
        })
        .await?
    }

    pub(super) async fn write_authoritative_order_fact<T: Send + 'static>(
        &self,
        lookup: ReceiptLookup,
        write: impl FnOnce(&Connection, &str, AcknowledgmentContext) -> Result<T, JournalError>
        + Send
        + 'static,
    ) -> Result<T, JournalError> {
        let gate = Arc::clone(&self.acknowledgments.order_gate)
            .write_owned()
            .await;
        let buffer = Arc::clone(&self.acknowledgments);
        let account = Arc::clone(&self.account);
        let (gate, receipt) = tokio::task::spawn_blocking(move || {
            let mut reader = buffer.reader.lock().map_err(|_| JournalError::Poisoned)?;
            let transaction = reader.connection.transaction()?;
            let receipt = lookup.read(&transaction, &account)?;
            transaction.commit()?;
            Ok::<_, JournalError>((gate, receipt))
        })
        .await??;
        self.run(move |connection, account| {
            let _gate = gate;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let result = write(&transaction, account, receipt)?;
            transaction.commit()?;
            Ok(result)
        })
        .await
    }
}
