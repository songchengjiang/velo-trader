use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use engine_dylib::hyperliquid::HyperliquidOrderStatus;
use nautilus_model::{
    enums::{OrderStatus, OrderType},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use rust_decimal::Decimal;
use serde_json::Value;
use velo_command::{
    dsl::{Action, compile},
    protocol::{PendingOrder, PendingOrders},
};

mod observations;
mod risk;
mod writer;

use observations::Observations;
pub(crate) use risk::{RiskAdmissionError, RiskLimits, RiskOrderIntent, RiskSnapshot};

const SCHEMA_VERSION: i64 = 5;
const UNCONFIRMED_LIST_LIMIT: usize = 50;

#[derive(Debug, thiserror::Error)]
pub(crate) enum JournalError {
    #[error("SQLite order journal: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("order journal worker: {0}")]
    Worker(#[from] tokio::task::JoinError),
    #[error("could not start the order journal writer: {0}")]
    WriterStart(#[source] std::io::Error),
    #[error("order journal writer stopped")]
    WriterStopped,
    #[error(transparent)]
    Batch(Arc<JournalError>),
    #[error("order journal decoding: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported order journal schema version {0}")]
    Schema(i64),
    #[error("order journal requires SQLite WAL mode")]
    WalUnavailable,
    #[error("order journal connection lock is poisoned")]
    Poisoned,
    #[error("could not inspect the legacy receipt file: {0}")]
    LegacyReceipts(#[source] std::io::Error),
    #[error("invalid order journal {0}")]
    Invalid(&'static str),
}

#[derive(Clone)]
pub(crate) struct Journal {
    writer: writer::Writer,
    account: Arc<str>,
    reader: Arc<Mutex<Connection>>,
    memory: Arc<Mutex<Observations>>,
    risk_recovery_cursors: Arc<Mutex<HashMap<String, i64>>>,
}

pub(crate) enum NativeOutcome {
    Accepted(u64),
    Rejected,
}

struct OrderFact {
    venue_order_id: String,
    client_order_id: Option<String>,
    instrument_id: Option<String>,
    state: OrderState,
}

#[derive(Clone)]
pub(crate) struct StrategyOrderOwner {
    pub strategy_id: StrategyId,
    pub client_order_id: ClientOrderId,
    pub order_type: OrderType,
    pub reduce_only: bool,
}

#[derive(Clone)]
struct OrderState {
    status: OrderStatus,
    venue_timestamp: Option<i64>,
    filled_qty: Option<Decimal>,
}

impl Journal {
    pub(crate) fn open(path: &Path, account: &str) -> Result<Self, JournalError> {
        let mut connection = open_wal(path)?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version = transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        match version {
            0 => {
                transaction.execute_batch(
                    "CREATE TABLE order_intents (
                        account TEXT NOT NULL,
                        cloid TEXT NOT NULL,
                        client_order_id TEXT NOT NULL,
                        intent TEXT NOT NULL,
                        venue_order_id TEXT,
                        rejection TEXT,
                        PRIMARY KEY (account, cloid),
                        UNIQUE (account, client_order_id),
                        UNIQUE (account, venue_order_id)
                    );
                    CREATE TABLE order_events (
                        sequence INTEGER PRIMARY KEY,
                        account TEXT NOT NULL,
                        venue_order_id TEXT NOT NULL,
                        venue_timestamp_ns INTEGER,
                        status TEXT NOT NULL,
                        terminal INTEGER NOT NULL,
                        filled_qty TEXT,
                        payload TEXT NOT NULL
                    );
                    CREATE INDEX order_events_latest
                        ON order_events (account, venue_order_id, sequence DESC);
                    CREATE TABLE fills (
                        account TEXT NOT NULL,
                        instrument_id TEXT NOT NULL,
                        trade_id TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        PRIMARY KEY (account, instrument_id, trade_id)
                    );",
                )?;
            }
            1..=SCHEMA_VERSION => {}
            other => return Err(JournalError::Schema(other)),
        }
        if version < 2 {
            transaction.execute_batch(
                "CREATE TABLE native_order_attempts (
                    sequence INTEGER PRIMARY KEY,
                    account TEXT NOT NULL,
                    instrument TEXT NOT NULL,
                    intent TEXT NOT NULL,
                    venue_order_id TEXT,
                    rejection TEXT
                );
                CREATE INDEX native_order_attempts_pending
                ON native_order_attempts(account, sequence)
                WHERE venue_order_id IS NULL AND rejection IS NULL;",
            )?;
        }
        if version < 3 {
            risk::migrate(&transaction)?;
        }
        if version < 4 {
            transaction.execute(
                "ALTER TABLE account_risk_reservations ADD COLUMN order_type TEXT",
                [],
            )?;
        }
        if version < 5 {
            migrate_recovery(&transaction, path, version)?;
            transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        transaction.execute_batch(
            "CREATE INDEX IF NOT EXISTS order_intents_cloid_case
             ON order_intents (account, cloid COLLATE NOCASE);",
        )?;
        transaction.commit()?;

        let memory = Arc::new(Mutex::new(Observations::load(&connection, account)?));
        let account = Arc::from(account);
        let reader = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        reader.busy_timeout(Duration::from_secs(2))?;
        Ok(Self {
            writer: writer::Writer::start(
                "velo-orders",
                connection,
                Arc::clone(&account),
                Arc::clone(&memory),
            )?,
            account,
            reader: Arc::new(Mutex::new(reader)),
            memory,
            risk_recovery_cursors: Arc::default(),
        })
    }

    #[cfg(test)]
    pub(crate) async fn record_intent(
        &self,
        cloid: &str,
        client_order_id: &str,
        intent: &str,
    ) -> Result<(), JournalError> {
        self.record_intents(&[(cloid, client_order_id)], intent)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn record_intents(
        &self,
        identities: &[(&str, &str)],
        intent: &str,
    ) -> Result<(), JournalError> {
        let identities = identities
            .iter()
            .map(|(cloid, client_order_id)| (cloid.to_string(), client_order_id.to_string()))
            .collect::<Vec<_>>();
        let intent = intent.to_owned();
        let memory = Arc::clone(&self.memory);
        self.run(move |connection, account| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            insert_intents(
                &transaction,
                account,
                identities.iter().map(|(cloid, client_order_id)| {
                    (cloid.as_str(), client_order_id.as_str(), intent.as_str())
                }),
            )?;
            transaction.commit()?;
            let mut memory = memory.lock().map_err(|_| JournalError::Poisoned)?;
            for (cloid, client) in identities {
                memory.track(cloid, client, None, None, None)?;
            }
            Ok(())
        })
        .await
    }

    pub(crate) fn record_order(
        &self,
        report: &OrderStatusReport,
        ack: bool,
    ) -> Result<(bool, Option<StrategyOrderOwner>), JournalError> {
        let venue_timestamp = (!ack)
            .then(|| timestamp(report.ts_last.as_u64()))
            .transpose()?;
        self.with_memory(|memory| {
            memory.order(OrderFact::from_report(report, venue_timestamp), ack)
        })
    }

    pub(crate) fn record_recovery(
        &self,
        cloid: &str,
        instrument: InstrumentId,
        entry: &Value,
    ) -> Result<bool, JournalError> {
        let order = &entry["order"];
        if order["cloid"]
            .as_str()
            .is_some_and(|returned| !returned.eq_ignore_ascii_case(cloid))
        {
            return Err(JournalError::Invalid("recovery CLOID"));
        }
        let oid = order["oid"]
            .as_u64()
            .ok_or(JournalError::Invalid("recovery order ID"))?;
        let status_time = entry["statusTimestamp"]
            .as_u64()
            .filter(|time| *time > 0)
            .or_else(|| order["timestamp"].as_u64())
            .and_then(|time| time.checked_mul(1_000_000))
            .ok_or(JournalError::Invalid("recovery timestamp"))?;
        let venue_status: HyperliquidOrderStatus = serde_json::from_value(entry["status"].clone())?;
        let mut status = OrderStatus::from(venue_status);
        let filled_qty = match (order["origSz"].as_str(), order["sz"].as_str()) {
            (Some(original), Some(remaining)) => {
                let original = parse_quantity(original)?.abs();
                let remaining = parse_quantity(remaining)?.abs();
                let filled = original - remaining;
                if filled < Decimal::ZERO {
                    return Err(JournalError::Invalid("recovery filled quantity"));
                }
                // Hyperliquid can use "filled" when an IOC remainder was canceled.
                if entry["status"] == "scheduledCancel" {
                    status = OrderStatus::Accepted;
                }
                if status == OrderStatus::Filled && remaining > Decimal::ZERO {
                    status = OrderStatus::Canceled;
                }
                Some(filled)
            }
            _ => None,
        };

        self.with_memory(|memory| {
            let (advanced, _) = memory.order(
                OrderFact {
                    venue_order_id: oid.to_string(),
                    client_order_id: Some(cloid.to_owned()),
                    instrument_id: Some(instrument.to_string()),
                    state: OrderState {
                        status,
                        venue_timestamp: Some(timestamp(status_time)?),
                        filled_qty,
                    },
                },
                true,
            )?;
            Ok(advanced)
        })
    }

    pub(crate) async fn record_rejection(&self, cloid: &str) -> Result<bool, JournalError> {
        if self.with_memory(|memory| Ok(memory.is_linked(cloid)))? {
            return Ok(false);
        }
        let cloid = cloid.to_owned();
        let memory = Arc::clone(&self.memory);
        self.run(move |connection, account| {
            let changed = connection.execute(
                "UPDATE order_intents SET retired_at = -1 WHERE account = ?1
                 AND cloid = ?2 AND retired_at = 0",
                params![account, cloid],
            )?;
            memory
                .lock()
                .map_err(|_| JournalError::Poisoned)?
                .retired(vec![cloid]);
            Ok(changed != 0)
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn record_native_attempt(
        &self,
        instrument: String,
        intent: String,
    ) -> Result<i64, JournalError> {
        self.run(move |connection, account| {
            connection.execute(
                "INSERT INTO native_order_attempts (account, instrument, intent) VALUES (?1, ?2, ?3)",
                params![account, instrument, intent],
            )?;
            Ok(connection.last_insert_rowid())
        })
        .await
    }

    pub(crate) async fn record_native_outcome(
        &self,
        sequence: i64,
        outcome: NativeOutcome,
    ) -> Result<(), JournalError> {
        self.run(move |connection, account| {
            let (venue_order_id, rejection) = match outcome {
                NativeOutcome::Accepted(id) => (Some(id.to_string()), false),
                NativeOutcome::Rejected => (None, true),
            };
            connection.execute(
                "UPDATE native_order_attempts SET venue_order_id = ?3,
                    retired = CASE WHEN ?4 THEN 1 ELSE retired END
                 WHERE account = ?1 AND sequence = ?2 AND venue_order_id IS NULL AND retired = 0",
                params![account, sequence, venue_order_id, rejection],
            )?;
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn pending(&self) -> Result<Vec<String>, JournalError> {
        Ok(self
            .recovery_orders()
            .await?
            .into_iter()
            .map(|order| order.cloid)
            .collect())
    }

    pub(crate) async fn unconfirmed_orders(&self) -> Result<PendingOrders, JournalError> {
        self.pending_orders().await.map(|(orders, _)| orders)
    }

    pub(crate) async fn recovery_orders(&self) -> Result<Vec<RecoveryOrder>, JournalError> {
        self.read(|connection, account| {
            let mut statement = connection.prepare(
                "SELECT i.cloid, COALESCE(i.venue_order_id, i.legacy_venue_order_id), r.instrument, r.reduce_only
                 FROM order_intents i LEFT JOIN account_risk_reservations r USING (account, cloid)
                 WHERE i.account = ?1 AND i.retired_at = 0 ORDER BY i.rowid",
            )?;
            Ok(statement
                .query_map([account], |row| {
                    Ok(RecoveryOrder {
                        cloid: row.get(0)?,
                        venue_order_id: row.get(1)?,
                        instrument: row.get(2)?,
                        reduce_only: row.get(3)?,
                    })
                })?
                .collect::<Result<_, _>>()?)
        })
        .await
    }

    pub(crate) async fn recovery_native(&self) -> Result<Vec<RecoveryNative>, JournalError> {
        self.read(|connection, account| {
            let mut statement = connection.prepare(
                "SELECT sequence, instrument, intent, venue_order_id FROM native_order_attempts
                 WHERE account = ?1 AND retired = 0 ORDER BY sequence",
            )?;
            Ok(statement
                .query_map([account], |row| {
                    Ok(RecoveryNative {
                        sequence: row.get(0)?,
                        instrument: row.get(1)?,
                        intent: row.get(2)?,
                        venue_order_id: row.get(3)?,
                    })
                })?
                .collect::<Result<_, _>>()?)
        })
        .await
    }

    async fn pending_orders(&self) -> Result<(PendingOrders, u32), JournalError> {
        let (regular_known, native_unknown) =
            self.with_memory(|memory| Ok((memory.linked_cloids(), memory.unknown_native.clone())))?;
        self.read(move |connection, account| {
            let mut statement = connection.prepare(
                "SELECT request_id, cloid, instrument, intent, native, sequence, venue_order_id FROM (
                    SELECT 0 AS native, i.rowid AS sequence, i.client_order_id AS request_id,
                        i.cloid, r.instrument, i.intent, NULL AS venue_order_id
                    FROM order_intents i LEFT JOIN account_risk_reservations r USING (account, cloid)
                    WHERE i.account = ?1 AND i.retired_at = 0
                    UNION ALL
                    SELECT 1, sequence, 'native-' || sequence, NULL, instrument, intent, venue_order_id
                    FROM native_order_attempts WHERE account = ?1 AND retired = 0
                ) ORDER BY native DESC, sequence",
            )?;
            let mut rows = statement.query([account])?;
            let mut total = 0_u32;
            let mut native = 0_u32;
            let mut orders = Vec::new();
            while let Some(row) = rows.next()? {
                let cloid: Option<String> = row.get(1)?;
                if row.get::<_, bool>(4)? {
                    if row.get::<_, Option<String>>(6)?.is_some()
                        && !native_unknown.contains(&row.get::<_, i64>(5)?) {
                        continue;
                    }
                    native = native.saturating_add(1);
                } else if cloid.as_ref().is_some_and(|cloid| regular_known.contains(cloid)) {
                    continue;
                }
                total = total.saturating_add(1);
                if orders.len() < UNCONFIRMED_LIST_LIMIT {
                    let intent: String = row.get(3)?;
                    orders.push(PendingOrder {
                        request_id: row.get(0)?,
                        cloid,
                        instrument: row.get(2)?,
                        intent: intent.chars().take(200).collect(),
                    });
                }
            }
            Ok((PendingOrders { total, orders }, native))
        }).await
    }

    pub(crate) async fn unconfirmed_counts(&self) -> Result<(u32, u32), JournalError> {
        let (pending, native) = self.pending_orders().await?;
        Ok((pending.total.saturating_sub(native), native))
    }

    pub(crate) fn mark_native_pending(
        &self,
        sequence: i64,
        pending: bool,
    ) -> Result<(), JournalError> {
        self.with_memory(|memory| {
            if pending {
                memory.unknown_native.insert(sequence);
            } else {
                memory.unknown_native.remove(&sequence);
            }
            Ok(())
        })
    }

    pub(crate) fn observed_order_id(&self, cloid: &str) -> Result<Option<String>, JournalError> {
        self.with_memory(|memory| Ok(memory.venue_id(cloid)))
    }

    pub(crate) fn mark_order_verified(
        &self,
        cloid: &str,
        verified: bool,
    ) -> Result<(), JournalError> {
        self.with_memory(|memory| {
            memory.mark_verified(cloid, verified);
            Ok(())
        })
    }

    pub(crate) fn terminal_candidates(&self) -> Result<Vec<(String, String)>, JournalError> {
        self.with_memory(|memory| Ok(memory.terminal_candidates()))
    }

    // The epoch protects an exposure snapshot taken just before a concurrent checkpoint.
    pub(crate) async fn retirement_epoch(&self) -> Result<i64, JournalError> {
        self.read(current_epoch).await
    }

    pub(crate) async fn retire(
        &self,
        cloids: Vec<String>,
        native: Vec<i64>,
    ) -> Result<usize, JournalError> {
        if cloids.is_empty() && native.is_empty() {
            return Ok(0);
        }
        let memory = Arc::clone(&self.memory);
        self.run(move |connection, account| {
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let epoch = current_epoch(&transaction, account)?
                .checked_add(1).ok_or(JournalError::Invalid("retirement epoch"))?;
            let mut changed = 0;
            for cloid in &cloids {
                changed += transaction.execute(
                    "UPDATE order_intents SET retired_at = ?3 WHERE account = ?1
                     AND cloid = ?2 AND retired_at = 0",
                    params![account, cloid, epoch],
                )?;
            }
            for sequence in native {
                changed += transaction.execute(
                    "UPDATE native_order_attempts SET retired = 1 WHERE account = ?1 AND sequence = ?2",
                    params![account, sequence],
                )?;
            }
            transaction.commit()?;
            memory.lock().map_err(|_| JournalError::Poisoned)?.retired(cloids);
            Ok(changed)
        }).await
    }

    pub(crate) async fn full_position_protection_cloids(
        &self,
    ) -> Result<HashSet<String>, JournalError> {
        self.read(|connection, account| {
            let mut statement = connection.prepare(
                "SELECT cloid, intent FROM order_intents
                 WHERE account = ?1 AND retired_at = 0
                 AND (ltrim(intent, char(9, 10, 11, 12, 13, 32)) LIKE 'protect%'
                      OR intent LIKE 'strategy %: protect%')",
            )?;
            let rows = statement.query_map([account], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut cloids = HashSet::new();
            for row in rows {
                let (cloid, intent) = row?;
                if compile(intent_expression(&intent)).is_ok_and(|command| {
                    matches!(command.action, Action::Protect { amount: None, .. })
                }) {
                    cloids.insert(cloid);
                }
            }
            Ok(cloids)
        })
        .await
    }

    pub(crate) fn record_fill(
        &self,
        report: &FillReport,
    ) -> Result<(bool, Option<StrategyOrderOwner>), JournalError> {
        self.with_memory(|memory| memory.fill(report))
    }

    pub(crate) fn strategy_order_owner(
        &self,
        instrument: InstrumentId,
        client: Option<ClientOrderId>,
        venue: Option<VenueOrderId>,
    ) -> Result<Option<StrategyOrderOwner>, JournalError> {
        self.with_memory(|memory| {
            Ok(memory.owner(
                &instrument.to_string(),
                client.as_ref().map(ClientOrderId::as_str),
                venue.as_ref().map(VenueOrderId::as_str),
            ))
        })
    }

    fn with_memory<T>(
        &self,
        operation: impl FnOnce(&mut Observations) -> Result<T, JournalError>,
    ) -> Result<T, JournalError> {
        let mut memory = self.memory.lock().map_err(|_| JournalError::Poisoned)?;
        operation(&mut memory)
    }

    async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        let reader = Arc::clone(&self.reader);
        let account = Arc::clone(&self.account);
        tokio::task::spawn_blocking(move || {
            let connection = reader.lock().map_err(|_| JournalError::Poisoned)?;
            read(&connection, &account)
        })
        .await?
    }

    async fn run<T: Send + 'static>(
        &self,
        run: impl FnOnce(&mut Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        self.writer.run(run).await
    }
}

pub(crate) struct RecoveryOrder {
    pub cloid: String,
    pub venue_order_id: Option<String>,
    pub instrument: Option<String>,
    pub reduce_only: Option<bool>,
}

pub(crate) struct RecoveryNative {
    pub sequence: i64,
    pub instrument: String,
    pub intent: String,
    pub venue_order_id: Option<String>,
}

fn current_epoch(connection: &Connection, account: &str) -> Result<i64, JournalError> {
    Ok(connection.query_row(
        "SELECT max(COALESCE(max(retired_at), 0), 0) FROM order_intents WHERE account = ?1",
        [account],
        |row| row.get(0),
    )?)
}

fn migrate_recovery(
    connection: &Connection,
    path: &Path,
    version: i64,
) -> Result<(), JournalError> {
    connection.execute_batch(
        "ALTER TABLE order_intents ADD COLUMN retired_at INTEGER NOT NULL DEFAULT 0;
         ALTER TABLE order_intents ADD COLUMN legacy_venue_order_id TEXT;
         ALTER TABLE native_order_attempts ADD COLUMN retired INTEGER NOT NULL DEFAULT 0;
         CREATE INDEX order_intents_recovery ON order_intents (account, retired_at);
         CREATE INDEX native_order_attempts_recovery ON native_order_attempts (account, sequence)
             WHERE retired = 0;",
    )?;
    if version == 0 {
        return Ok(());
    }
    // The former receipt file is read once for legacy identifiers and terminal evidence.
    // Open it read-only and keep its contents, along with the original main tables.
    let sidecar = receipt_path(path);
    if sidecar
        .try_exists()
        .map_err(|error| JournalError::LegacyReceipts(error))?
    {
        let receipts = Connection::open_with_flags(sidecar, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut rows = receipts.prepare(
            "SELECT account, cloid, venue_order_id, terminal, base_sequence
             FROM order_acknowledgments WHERE cloid IS NOT NULL",
        )?;
        let mut rows = rows.query([])?;
        while let Some(row) = rows.next()? {
            connection.execute(
                "UPDATE order_intents SET legacy_venue_order_id = ?3,
                    retired_at = CASE WHEN ?4 IS TRUE AND ?5 = COALESCE((
                        SELECT max(sequence) FROM order_events WHERE account = ?1 AND venue_order_id = ?3
                    ), 0) THEN 1 ELSE 0 END
                 WHERE account = ?1 AND cloid = ?2 AND venue_order_id IS NULL
                 AND NOT EXISTS (SELECT 1 FROM order_intents WHERE account = ?1 AND venue_order_id = ?3)",
                params![row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                        row.get::<_, Option<bool>>(3)?, row.get::<_, i64>(4)?],
            )?;
        }
    }
    connection.execute_batch(
        "UPDATE order_intents AS i SET retired_at = 1
         WHERE (i.rejection IS NOT NULL AND i.legacy_venue_order_id IS NULL)
            OR COALESCE((SELECT e.terminal AND e.status != 'TRIGGERED'
                  FROM order_events e WHERE e.account = i.account
                  AND e.venue_order_id = COALESCE(i.venue_order_id, i.legacy_venue_order_id)
                  ORDER BY e.sequence DESC LIMIT 1), 0);
         UPDATE native_order_attempts SET retired = 1 WHERE rejection IS NOT NULL;",
    )?;
    Ok(())
}

pub(crate) fn receipt_path(journal_path: &Path) -> std::path::PathBuf {
    let mut path = journal_path.as_os_str().to_os_string();
    path.push("-receipts");
    path.into()
}

fn open_wal(path: &Path) -> Result<Connection, JournalError> {
    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(2))?;
    let mode: String = connection.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(JournalError::WalUnavailable);
    }
    connection.pragma_update(None, "synchronous", "FULL")?;
    Ok(connection)
}

impl OrderFact {
    fn from_report(report: &OrderStatusReport, venue_timestamp: Option<i64>) -> Self {
        Self {
            venue_order_id: report.venue_order_id.to_string(),
            client_order_id: report.client_order_id.map(|id| id.to_string()),
            instrument_id: Some(report.instrument_id.to_string()),
            state: OrderState {
                status: report.order_status,
                venue_timestamp,
                filled_qty: Some(report.filled_qty.as_decimal()),
            },
        }
    }

    fn advance_from(&self, previous: Option<&OrderState>) -> Option<OrderState> {
        let mut state = self.state.clone();
        if let Some(previous) = previous {
            state.filled_qty = state.filled_qty.or(previous.filled_qty);
            if !state.advances(previous) {
                return None;
            }
        }
        Some(state)
    }
}

pub(crate) fn intent_expression(intent: &str) -> &str {
    intent
        .strip_prefix("strategy ")
        .and_then(|attributed| attributed.split_once(": "))
        .map_or(intent, |(_, expression)| expression)
}

fn insert_intents<'a>(
    connection: &Connection,
    account: &str,
    intents: impl IntoIterator<Item = (&'a str, &'a str, &'a str)>,
) -> rusqlite::Result<()> {
    let mut insert = connection.prepare(
        "INSERT INTO order_intents (account, cloid, client_order_id, intent)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (cloid, client_order_id, intent) in intents {
        insert.execute(params![account, cloid, client_order_id, intent])?;
    }
    Ok(())
}

impl OrderState {
    fn advances(&self, previous: &Self) -> bool {
        if (previous.status.is_closed() && !self.status.is_closed())
            || (self.status != OrderStatus::Voided && self.filled_qty < previous.filled_qty)
        {
            return false;
        }
        match (self.venue_timestamp, previous.venue_timestamp) {
            (Some(incoming), Some(stored)) if incoming != stored => return incoming > stored,
            (Some(_), None) => return true,
            (None, Some(_)) => return self.status.is_closed() && !previous.status.is_closed(),
            _ => {}
        }

        // More than one transition can share the same millisecond venue timestamp.
        fn precedence(status: OrderStatus) -> u8 {
            match status {
                OrderStatus::Voided => 5,
                OrderStatus::Filled => 4,
                status if status.is_closed() => 3,
                OrderStatus::PartiallyFilled => 2,
                OrderStatus::Triggered => 1,
                _ => 0,
            }
        }

        let incoming = precedence(self.status);
        let stored = precedence(previous.status);
        incoming > stored || (incoming == stored && self.filled_qty > previous.filled_qty)
    }
}

fn parse_quantity(value: &str) -> Result<Decimal, JournalError> {
    value
        .parse()
        .map_err(|_| JournalError::Invalid("order quantity"))
}

fn timestamp(nanos: u64) -> Result<i64, JournalError> {
    i64::try_from(nanos).map_err(|_| JournalError::Invalid("order timestamp"))
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide, OrderType, TimeInForce},
        identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
        types::{Price, Quantity},
    };
    use serde_json::json;

    use super::*;

    const ACCOUNT: &str = "account-one";
    const CLOID: &str = "0x00112233445566778899aabbccddeeff";
    const CLIENT_ID: &str = "our-client-order-id";
    const INSTRUMENT: &str = "BTC-USD-PERP.HYPERLIQUID";

    #[tokio::test]
    async fn grouped_order_intents_are_recorded_together() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("journal.sqlite3"), ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 20$")
            .await
            .unwrap();
        let stop = ("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "protection-stop");
        let take = ("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "protection-take");
        assert!(
            journal
                .record_intents(&[stop, (CLOID, CLIENT_ID)], "protect")
                .await
                .is_err()
        );
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);
        journal
            .record_intents(&[stop, take], "\tprotect 0.01 sl 49000 tp 51000")
            .await
            .unwrap();
        assert_eq!(journal.pending().await.unwrap(), [CLOID, stop.0, take.0]);
        assert!(
            journal
                .full_position_protection_cloids()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn full_position_protection_recovers_only_unrejected_no_size_intents_for_the_account() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        let mut expected = HashSet::new();
        for (index, (intent, is_full)) in [
            ("\tprotect sl 49000 tp 51000", true),
            ("protect tp 10% sl 5%", true),
            ("protect stop 49000 take 51000", true),
            ("protect 0.01 sl 49000 tp 51000", false),
            ("protect 25% sl 5% tp 10%", false),
            ("protect 100% sl 5% tp 10%", false),
            ("buy 100$ sl 5% tp 10%", false),
            ("protect", false),
            ("protection sl 49000 tp 51000", false),
        ]
        .into_iter()
        .enumerate()
        {
            let cloid = format!("0x{index:032x}");
            journal
                .record_intent(&cloid, &format!("protection-{index}"), intent)
                .await
                .unwrap();
            if is_full {
                expected.insert(cloid);
            }
        }

        journal
            .record_intent(CLOID, CLIENT_ID, "protect sl 49000 tp 51000")
            .await
            .unwrap();
        journal.record_rejection(CLOID).await.unwrap();
        let other = Journal::open(&path, "other-account").unwrap();
        other
            .record_intent(CLOID, CLIENT_ID, "protect sl 49000 tp 51000")
            .await
            .unwrap();
        assert_eq!(
            other.full_position_protection_cloids().await.unwrap(),
            [CLOID.to_owned()].into()
        );
        drop(other);
        drop(journal);

        let journal = Journal::open(&path, ACCOUNT).unwrap();
        assert_eq!(
            journal.full_position_protection_cloids().await.unwrap(),
            expected
        );
    }

    #[tokio::test]
    async fn restart_keeps_unknown_intents_pending_for_lookup() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 20$")
            .await
            .unwrap();
        drop(journal);

        let journal = Journal::open(&path, ACCOUNT).unwrap();
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);
        assert!(
            journal
                .record_intent(CLOID, CLIENT_ID, "buy 20$")
                .await
                .is_err()
        );
        let other = Journal::open(&path, "other-account").unwrap();
        assert!(other.pending().await.unwrap().is_empty());
        other
            .record_intent(CLOID, CLIENT_ID, "sell 20$")
            .await
            .unwrap();

        let entry = json!({
            "order": {"oid": u64::MAX, "cloid": CLOID, "origSz": "0.002", "sz": "0.001"},
            "status": "filled",
            "statusTimestamp": 4,
        });
        assert!(
            journal
                .record_recovery(CLOID, InstrumentId::from(INSTRUMENT), &entry)
                .unwrap()
        );
        assert!(
            !journal
                .record_recovery(CLOID, InstrumentId::from(INSTRUMENT), &entry)
                .unwrap()
        );
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);
        assert_eq!(
            journal.terminal_candidates().unwrap(),
            [(CLOID.to_owned(), u64::MAX.to_string())]
        );
        assert_eq!(other.pending().await.unwrap(), [CLOID]);
        assert_eq!(journal.retire(vec![CLOID.into()], vec![]).await.unwrap(), 1);
        drop(journal);

        let journal = Journal::open(&path, ACCOUNT).unwrap();
        assert!(journal.pending().await.unwrap().is_empty());
        assert_no_execution_rows(&path);
    }

    #[tokio::test]
    async fn migration_preserves_unknowns_and_lists_native_attempts_without_a_cloid() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 20$")
            .await
            .unwrap();
        drop(journal);
        let old_connection = Connection::open(&path).unwrap();
        old_connection
            .execute_batch(
                "DROP TABLE native_order_attempts;
                 DROP TABLE account_risk_reservations;
                 DROP TABLE account_risk_settings;
                 DROP INDEX order_intents_recovery;
                 ALTER TABLE order_intents DROP COLUMN retired_at;
                 ALTER TABLE order_intents DROP COLUMN legacy_venue_order_id;
                 PRAGMA user_version = 1;",
            )
            .unwrap();
        drop(old_connection);

        let journal = Journal::open(&path, ACCOUNT).unwrap();
        let other = Journal::open(&path, "other-account").unwrap();
        let native = journal
            .record_native_attempt(INSTRUMENT.into(), "twap buy 100$ over 5".into())
            .await
            .unwrap();
        let rejected = journal
            .record_native_attempt(INSTRUMENT.into(), "trailing sell 0.01 by 1%".into())
            .await
            .unwrap();
        journal
            .record_native_outcome(rejected, NativeOutcome::Rejected)
            .await
            .unwrap();
        assert_eq!(other.unconfirmed_counts().await.unwrap(), (0, 0));
        drop(journal);

        let journal = Journal::open(&path, ACCOUNT).unwrap();
        let snapshot = journal.unconfirmed_orders().await.unwrap();
        assert_eq!(snapshot.total, 2);
        assert_eq!(snapshot.orders[0].request_id, format!("native-{native}"));
        assert_eq!(snapshot.orders[0].instrument.as_deref(), Some(INSTRUMENT));
        assert_eq!(snapshot.orders[0].cloid, None);
        assert_eq!(snapshot.orders[1].request_id, CLIENT_ID);
        assert_eq!(snapshot.orders[1].cloid.as_deref(), Some(CLOID));
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);
        journal
            .record_recovery(
                CLOID,
                InstrumentId::from(INSTRUMENT),
                &rest_order("open", "0.002", 2),
            )
            .unwrap();
        assert_eq!(journal.unconfirmed_counts().await.unwrap(), (0, 1));
        journal
            .record_native_outcome(native, NativeOutcome::Accepted(u64::MAX))
            .await
            .unwrap();
        assert_eq!(journal.unconfirmed_orders().await.unwrap().total, 0);
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);
    }

    #[tokio::test]
    async fn schema_four_keeps_legacy_intents_limits_and_receipts() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal.set_risk_paused(true).await.unwrap();
        journal
            .configure_risk_limits(RiskLimits {
                max_order_notional: Some(200.into()),
                max_market_exposure: Some(300.into()),
            })
            .await
            .unwrap();
        let terminal = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let resting = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        journal
            .record_intents(
                &[
                    (CLOID, CLIENT_ID),
                    (terminal, "terminal"),
                    (resting, "resting"),
                ],
                "buy 20$",
            )
            .await
            .unwrap();
        drop(journal);

        let disk = Connection::open(&path).unwrap();
        disk.execute_batch(
            "DROP INDEX order_intents_recovery;
            DROP INDEX native_order_attempts_recovery;
            ALTER TABLE order_intents DROP COLUMN retired_at;
            ALTER TABLE order_intents DROP COLUMN legacy_venue_order_id;
            ALTER TABLE native_order_attempts DROP COLUMN retired;
            PRAGMA user_version = 4;",
        )
        .unwrap();
        let sidecar = Connection::open(receipt_path(&path)).unwrap();
        sidecar.execute_batch("CREATE TABLE order_acknowledgments (
            account TEXT, cloid TEXT, venue_order_id TEXT, terminal INTEGER, base_sequence INTEGER);").unwrap();
        for (cloid, oid, closed) in [(terminal, "10", true), (resting, "11", false)] {
            sidecar
                .execute(
                    "INSERT INTO order_acknowledgments VALUES (?1, ?2, ?3, ?4, 0)",
                    params![ACCOUNT, cloid, oid, closed],
                )
                .unwrap();
        }

        let migrated = Journal::open(&path, ACCOUNT).unwrap();
        assert_eq!(migrated.pending().await.unwrap(), [CLOID, resting]);
        assert_eq!(
            migrated.observed_order_id(resting).unwrap().as_deref(),
            Some("11")
        );
        assert_eq!(
            migrated.risk_settings().await.unwrap(),
            (
                true,
                RiskLimits {
                    max_order_notional: Some(200.into()),
                    max_market_exposure: Some(300.into()),
                }
            )
        );
        assert_eq!(
            disk.query_row("SELECT count(*) FROM order_intents", [], |row| row
                .get::<_, u32>(0))
                .unwrap(),
            3
        );
        assert_eq!(
            sidecar
                .query_row("SELECT count(*) FROM order_acknowledgments", [], |row| row
                    .get::<_, u32>(
                    0
                ))
                .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn order_updates_and_acknowledgments_are_monotonic_in_memory() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 20$")
            .await
            .unwrap();

        let ack = submit_ack();
        assert!(journal.record_order(&ack, true).unwrap().0);
        assert!(!journal.record_order(&ack, true).unwrap().0);
        assert_eq!(journal.unconfirmed_counts().await.unwrap(), (0, 0));
        let record = |status, remaining, ms| {
            journal
                .record_recovery(
                    CLOID,
                    InstrumentId::from(INSTRUMENT),
                    &rest_order(status, remaining, ms),
                )
                .unwrap()
        };
        assert!(record("open", "0.002", 2));
        assert!(!record("open", "0.002", 2));
        assert!(!journal.record_order(&ack, true).unwrap().0);
        assert!(record("open", "0.001", 2));
        assert!(!record("open", "0.002", 2));
        assert!(record("filled", "0.000", 3));
        assert!(!record("canceled", "0.000", 1));
        assert!(!record("open", "0.000", 4));
        assert!(!journal.record_rejection(CLOID).await.unwrap());
        assert_no_execution_rows(&path);

        let reopened = Journal::open(&path, ACCOUNT).unwrap();
        assert_eq!(reopened.unconfirmed_counts().await.unwrap(), (1, 0));
        assert_eq!(reopened.pending().await.unwrap(), [CLOID]);
    }

    #[tokio::test]
    async fn strategy_owner_and_fill_dedupe_are_process_local() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal
            .admit_risk(
                INSTRUMENT.into(),
                vec![RiskOrderIntent {
                    cloid: CLOID.into(),
                    client_order_id: CLIENT_ID.into(),
                    intent: "strategy strategy-001: sell 0.002".into(),
                    reduce_only: true,
                    order_type: OrderType::StopMarket,
                    notional: None,
                }],
                None,
            )
            .await
            .unwrap();

        let mut ack = submit_ack();
        ack.client_order_id = Some(ClientOrderId::new(CLOID.to_ascii_uppercase()));
        ack.instrument_id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        assert!(journal.record_order(&ack, true).is_err());
        ack.instrument_id = InstrumentId::from(INSTRUMENT);
        let (advanced, owner) = journal.record_order(&ack, true).unwrap();
        assert!(advanced);
        let owner = owner.unwrap();
        assert_eq!(owner.strategy_id.as_str(), "strategy-001");
        assert_eq!(owner.client_order_id.as_str(), CLIENT_ID);
        assert_eq!(owner.order_type, OrderType::StopMarket);
        assert!(owner.reduce_only);

        let mut fill = fill_report(INSTRUMENT);
        fill.venue_order_id = VenueOrderId::new("456");
        assert!(!journal.record_fill(&fill).unwrap().0);
        let mut update = submit_ack();
        update.venue_order_id = VenueOrderId::new("456");
        assert!(!journal.record_order(&update, false).unwrap().0);
        fill.venue_order_id = ack.venue_order_id;
        fill.client_order_id = None;
        let (inserted, owner) = journal.record_fill(&fill).unwrap();
        assert!(inserted);
        assert_eq!(owner.unwrap().client_order_id.as_str(), CLIENT_ID);
        assert!(!journal.record_fill(&fill).unwrap().0);
        assert_no_execution_rows(&path);

        let reopened = Journal::open(&path, ACCOUNT).unwrap();
        assert!(reopened.record_order(&ack, true).unwrap().1.is_none());
        let (inserted, owner) = reopened.record_fill(&fill).unwrap();
        assert!(inserted);
        assert!(owner.is_none());
        assert!(!reopened.record_fill(&fill).unwrap().0);
    }

    fn assert_no_execution_rows(path: &Path) {
        let reader = Connection::open(path).unwrap();
        let counts: (u32, u32, u32) = reader
            .query_row(
                "SELECT (SELECT count(*) FROM order_events), (SELECT count(*) FROM fills),
                    (SELECT count(*) FROM order_intents WHERE venue_order_id IS NOT NULL)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(counts, (0, 0, 0));
        assert!(!receipt_path(path).exists());
    }

    fn rest_order(status: &str, remaining: &str, millis: u64) -> Value {
        json!({
            "order": {"oid": 123, "origSz": "0.002", "sz": remaining},
            "status": status,
            "statusTimestamp": millis,
        })
    }

    fn submit_ack() -> OrderStatusReport {
        OrderStatusReport::new(
            AccountId::new_checked("HYPERLIQUID-001").unwrap(),
            InstrumentId::from(INSTRUMENT),
            Some(ClientOrderId::from(CLIENT_ID)),
            VenueOrderId::new("123"),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Accepted,
            Quantity::from("0.002"),
            Quantity::from("0.000"),
            1_000_000.into(),
            100_000_000.into(),
            5_000_000.into(),
            None,
        )
    }

    fn fill_report(instrument: &str) -> FillReport {
        FillReport::new(
            AccountId::new_checked("HYPERLIQUID-001").unwrap(),
            InstrumentId::from(instrument),
            VenueOrderId::new("123"),
            TradeId::new("45"),
            OrderSide::Buy,
            Quantity::from("0.002"),
            Price::from("50000.0"),
            "0.22044500 USDC".parse().unwrap(),
            LiquiditySide::Maker,
            Some(ClientOrderId::from(CLIENT_ID)),
            None,
            4_000_000.into(),
            5_000_000.into(),
            None,
        )
    }
}
