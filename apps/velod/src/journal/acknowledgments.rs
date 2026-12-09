use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use tokio::sync::RwLock;

#[cfg(test)]
use crate::strategy::latency_probe;

use super::{Journal, JournalError, OrderFact, order_matches_instrument};

const MAX_PENDING_ACKS: usize = 256;

pub(super) struct AckBuffer {
    reader: Mutex<AckReader>,
    pending_count: AtomicUsize,
    // An authoritative order write must follow earlier acknowledgments. The acknowledgment-only
    // writer shares this gate with readers and does not hold the reader mutex while committing.
    order_gate: Arc<RwLock<()>>,
}

struct AckReader {
    connection: Connection,
    pending: VecDeque<(i64, Arc<OrderFact>)>,
    sequence: i64,
}

enum StagedAck {
    Recorded { advanced: bool },
    Full(OrderFact),
}

impl AckBuffer {
    pub(super) fn open(path: &Path) -> Result<Self, JournalError> {
        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        connection.pragma_update(None, "temp_store", "MEMORY")?;
        connection.execute_batch(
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
                 venue_timestamp_ns INTEGER,
                 status TEXT NOT NULL,
                 terminal INTEGER NOT NULL,
                 filled_qty TEXT
             );
             CREATE INDEX ack_states_latest ON ack_states (account, venue_order_id, sequence DESC);
             CREATE TEMP VIEW order_intents AS
                 SELECT i.rowid AS rowid, i.account, i.cloid, i.client_order_id, i.intent,
                        i.venue_order_id, i.rejection
                 FROM main.order_intents i
                 WHERE NOT EXISTS (SELECT 1 FROM ack_links a
                                   WHERE a.account = i.account AND a.cloid = i.cloid)
                 UNION ALL
                 SELECT i.rowid, i.account, i.cloid, i.client_order_id, i.intent,
                        a.venue_order_id, NULL
                 FROM ack_links a JOIN main.order_intents i USING (account, cloid);
             CREATE TEMP VIEW order_events AS
                 SELECT e.sequence, e.account, e.venue_order_id, e.venue_timestamp_ns,
                        e.status, e.terminal, e.filled_qty
                 FROM main.order_events e
                 WHERE NOT EXISTS (SELECT 1 FROM ack_states a
                                   WHERE a.account = e.account AND a.venue_order_id = e.venue_order_id)
                 UNION ALL
                 SELECT sequence, account, venue_order_id, venue_timestamp_ns, status,
                        terminal, filled_qty
                 FROM ack_states;",
        )?;
        Ok(Self {
            reader: Mutex::new(AckReader {
                connection,
                pending: VecDeque::new(),
                sequence: 0,
            }),
            pending_count: AtomicUsize::new(0),
            order_gate: Arc::default(),
        })
    }
}

impl AckReader {
    fn stage(&mut self, fact: OrderFact, account: &str) -> Result<StagedAck, JournalError> {
        if self.pending.len() == MAX_PENDING_ACKS {
            return Ok(StagedAck::Full(fact));
        }
        let transaction = self.connection.transaction()?;
        fact.check_ack_identity(&transaction, account)?;
        if !order_matches_instrument(
            &transaction,
            account,
            &fact.venue_order_id,
            fact.client_order_id.as_deref(),
            fact.instrument_id.as_deref(),
        )? {
            return Ok(StagedAck::Recorded { advanced: false });
        }
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(JournalError::Invalid("acknowledgment sequence"))?;
        let linked = transaction.execute(
            "INSERT INTO ack_links (sequence, account, cloid, venue_order_id)
             SELECT ?4, account, cloid, ?2 FROM order_intents
             WHERE account = ?1 AND (cloid = ?3 COLLATE NOCASE OR client_order_id = ?3)
             AND venue_order_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM order_intents i
                              WHERE i.account = ?1 AND i.venue_order_id = ?2)",
            params![account, fact.venue_order_id, fact.client_order_id, sequence],
        )? > 0;
        let state = fact.advanced_state(&transaction, account)?;
        if let Some(state) = &state {
            transaction.execute(
                "INSERT INTO ack_states (sequence, account, venue_order_id, venue_timestamp_ns,
                                         status, terminal, filled_qty)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    sequence,
                    account,
                    fact.venue_order_id,
                    state.venue_timestamp,
                    state.status.as_ref(),
                    state.status.is_closed(),
                    state.filled_qty.map(|qty| qty.to_string()),
                ],
            )?;
        }
        transaction.commit()?;
        if linked || state.is_some() {
            self.sequence = sequence;
            self.pending.push_back((sequence, Arc::new(fact)));
        }
        Ok(StagedAck::Recorded {
            advanced: state.is_some(),
        })
    }

    fn remove_committed(&mut self, sequence: i64) -> Result<(), JournalError> {
        let transaction = self.connection.transaction()?;
        transaction.execute("DELETE FROM ack_links WHERE sequence <= ?1", [sequence])?;
        transaction.execute("DELETE FROM ack_states WHERE sequence <= ?1", [sequence])?;
        transaction.commit()?;
        while self.pending.front().is_some_and(|(id, _)| *id <= sequence) {
            self.pending.pop_front();
        }
        Ok(())
    }
}

impl Journal {
    pub(crate) fn queued_acks(&self) -> usize {
        self.acknowledgments.pending_count.load(Ordering::Acquire)
    }

    pub(crate) async fn flush_acks(&self) -> Result<(), JournalError> {
        if self.queued_acks() == 0 {
            return Ok(());
        }
        let gate = Arc::clone(&self.acknowledgments.order_gate)
            .read_owned()
            .await;
        self.write_acknowledged(gate, true, |_, _| Ok(())).await
    }

    pub(super) async fn stage_ack(&self, fact: OrderFact) -> Result<bool, JournalError> {
        let gate = Arc::clone(&self.acknowledgments.order_gate)
            .read_owned()
            .await;
        let journal = self.clone();
        let staged = tokio::task::spawn_blocking(move || {
            let _gate = gate;
            let buffer = &journal.acknowledgments;
            let mut reader = buffer.reader.lock().map_err(|_| JournalError::Poisoned)?;
            let result = reader.stage(fact, &journal.account)?;
            buffer
                .pending_count
                .store(reader.pending.len(), Ordering::Release);
            Ok::<_, JournalError>(result)
        })
        .await??;
        match staged {
            StagedAck::Recorded { advanced } => Ok(advanced),
            StagedAck::Full(fact) => self.record_fact(fact).await,
        }
    }

    pub(super) async fn run_ack_read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        let gate = Arc::clone(&self.acknowledgments.order_gate)
            .read_owned()
            .await;
        let journal = self.clone();
        tokio::task::spawn_blocking(move || {
            let _gate = gate;
            let mut reader = journal
                .acknowledgments
                .reader
                .lock()
                .map_err(|_| JournalError::Poisoned)?;
            let transaction = reader.connection.transaction()?;
            let result = read(&transaction, &journal.account)?;
            transaction.commit()?;
            Ok(result)
        })
        .await?
    }

    pub(super) async fn write_authoritative_order_fact<T: Send + 'static>(
        &self,
        write: impl FnOnce(&Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        let gate = Arc::clone(&self.acknowledgments.order_gate)
            .write_owned()
            .await;
        self.write_acknowledged(gate, false, write).await
    }

    async fn write_acknowledged<T: Send + 'static>(
        &self,
        gate: impl Send + 'static,
        ack_only: bool,
        write: impl FnOnce(&Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        let buffer = Arc::clone(&self.acknowledgments);
        self.run(move |connection, account| {
            let _gate = gate;
            let batch = {
                let reader = buffer.reader.lock().map_err(|_| JournalError::Poisoned)?;
                reader.pending.iter().cloned().collect::<Vec<_>>()
            };
            if ack_only && batch.is_empty() {
                return write(connection, account);
            }
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for (_, fact) in &batch {
                fact.persist(&transaction, account)?;
            }
            let result = write(&transaction, account)?;
            #[cfg(test)]
            let started = (!batch.is_empty()).then(latency_probe::now).flatten();
            let commit = transaction.commit();
            #[cfg(test)]
            latency_probe::elapsed("sqlite_ack_batch_commit", started);
            commit?;

            if let Some((sequence, _)) = batch.last() {
                let mut reader = buffer.reader.lock().map_err(|_| JournalError::Poisoned)?;
                reader.remove_committed(*sequence)?;
                buffer
                    .pending_count
                    .store(reader.pending.len(), Ordering::Release);
            }
            Ok(result)
        })
        .await
    }
}
