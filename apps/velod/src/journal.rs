use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use engine_dylib::hyperliquid::HyperliquidOrderStatus;
use nautilus_model::{
    enums::{OrderStatus, OrderType},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use rust_decimal::Decimal;
use serde_json::Value;
use velo_command::{
    dsl::{Action, compile},
    protocol::{PendingOrder, PendingOrders},
};

mod acknowledgments;
mod risk;
mod writer;

use acknowledgments::{AcknowledgmentContext, ReceiptLookup};
pub(crate) use risk::{RiskAdmissionError, RiskLimits, RiskOrderIntent, RiskSnapshot};

const SCHEMA_VERSION: i64 = 4;
const UNCONFIRMED_LIST_LIMIT: u32 = 50;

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
    #[error("order journal serialization: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported order journal schema version {0}")]
    Schema(i64),
    #[error("order journal requires SQLite WAL mode")]
    WalUnavailable,
    #[error("order journal connection lock is poisoned")]
    Poisoned,
    #[error("invalid order journal {0}")]
    Invalid(&'static str),
}

#[derive(Clone)]
pub(crate) struct Journal {
    writer: writer::Writer,
    account: Arc<str>,
    acknowledgments: Arc<acknowledgments::AckBuffer>,
    risk_recovery_cursors: Arc<Mutex<HashMap<String, i64>>>,
}

pub(crate) enum NativeOutcome {
    Accepted(u64),
    Rejected(&'static str),
}

struct OrderFact {
    venue_order_id: String,
    client_order_id: Option<String>,
    instrument_id: Option<String>,
    state: OrderState,
    payload: String,
}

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
            1 | 2 | 3 | SCHEMA_VERSION => {}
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
        if version < SCHEMA_VERSION {
            transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        transaction.execute_batch(
            "CREATE INDEX IF NOT EXISTS order_intents_cloid_case
             ON order_intents (account, cloid COLLATE NOCASE);",
        )?;
        transaction.commit()?;

        let account = Arc::from(account);
        let acknowledgments = Arc::new(acknowledgments::AckBuffer::open(path, &account)?);
        Ok(Self {
            writer: writer::Writer::start("velo-orders", connection, Arc::clone(&account))?,
            account,
            acknowledgments,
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
            Ok(())
        })
        .await
    }

    pub(crate) async fn record_ack(
        &self,
        report: &OrderStatusReport,
    ) -> Result<bool, JournalError> {
        // The adapter stamps submission acknowledgements with the local clock.
        self.stage_ack(OrderFact::from_report(report, None)?).await
    }

    pub(crate) async fn record_order_update(
        &self,
        report: &OrderStatusReport,
    ) -> Result<bool, JournalError> {
        let venue_timestamp = Some(timestamp(report.ts_last.as_u64())?);
        self.record_fact(OrderFact::from_report(report, venue_timestamp)?)
            .await
    }

    pub(crate) async fn record_recovery(
        &self,
        cloid: &str,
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
                if status == OrderStatus::Filled && remaining > Decimal::ZERO {
                    status = OrderStatus::Canceled;
                }
                Some(filled)
            }
            _ => None,
        };

        self.record_fact(OrderFact {
            venue_order_id: oid.to_string(),
            client_order_id: Some(cloid.to_owned()),
            instrument_id: None,
            state: OrderState {
                status,
                venue_timestamp: Some(timestamp(status_time)?),
                filled_qty,
            },
            payload: serde_json::to_string(entry)?,
        })
        .await
    }

    pub(crate) async fn record_rejection(
        &self,
        cloid: &str,
        code: &str,
    ) -> Result<bool, JournalError> {
        let cloid = cloid.to_owned();
        let code = code.to_owned();
        self.write_authoritative_order_fact(
            ReceiptLookup::Client(cloid.clone()),
            move |connection, account, receipt| {
                if receipt.cloid.is_some() {
                    return Ok(false);
                }
                let changed = connection.execute(
                    "UPDATE order_intents SET rejection = ?3
                     WHERE account = ?1 AND cloid = ?2 AND venue_order_id IS NULL AND rejection IS NULL",
                    params![account, cloid, code],
                )?;
                Ok(changed != 0)
            },
        )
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
                NativeOutcome::Accepted(id) => (Some(id.to_string()), None),
                NativeOutcome::Rejected(code) => (None, Some(code)),
            };
            connection.execute(
                "UPDATE native_order_attempts SET venue_order_id = ?3, rejection = ?4
                 WHERE account = ?1 AND sequence = ?2 AND venue_order_id IS NULL AND rejection IS NULL",
                params![account, sequence, venue_order_id, rejection],
            )?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn unconfirmed_counts(&self) -> Result<(u32, u32), JournalError> {
        self.run_ack_read(|connection, account| Ok(count_unconfirmed(connection, account)?))
            .await
    }

    pub(crate) async fn unconfirmed_orders(&self) -> Result<PendingOrders, JournalError> {
        self.run_ack_read(|connection, account| {
            let (regular, native) = count_unconfirmed(connection, account)?;
            let orders = {
                let mut statement = connection.prepare(
                    "SELECT request_id, cloid, instrument, intent FROM (
                        SELECT 0 AS native, rowid AS sequence, client_order_id AS request_id,
                            cloid, NULL AS instrument, intent
                        FROM order_intents WHERE account = ?1 AND venue_order_id IS NULL AND rejection IS NULL
                        UNION ALL
                        SELECT 1, sequence, 'native-' || sequence, NULL, instrument, intent
                        FROM native_order_attempts WHERE account = ?1 AND venue_order_id IS NULL AND rejection IS NULL
                    ) ORDER BY native DESC, sequence LIMIT ?2",
                )?;
                statement
                    .query_map(params![account, UNCONFIRMED_LIST_LIMIT], |row| {
                        let intent: String = row.get(3)?;
                        Ok(PendingOrder {
                            request_id: row.get(0)?,
                            cloid: row.get(1)?,
                            instrument: row.get(2)?,
                            intent: intent.chars().take(200).collect(),
                        })
                    })?
                    .collect::<Result<_, _>>()?
            };
            Ok(PendingOrders {
                total: regular.saturating_add(native),
                orders,
            })
        })
        .await
    }

    pub(crate) async fn pending(&self) -> Result<Vec<String>, JournalError> {
        self.run_ack_read(|connection, account| {
            let mut statement = connection.prepare(
                "SELECT intent.cloid FROM order_intents AS intent
                 WHERE intent.account = ?1 AND intent.rejection IS NULL AND COALESCE((
                    SELECT event.terminal FROM order_events AS event
                    WHERE event.account = intent.account AND event.venue_order_id = intent.venue_order_id
                    ORDER BY event.sequence DESC LIMIT 1
                 ), 0) = 0 ORDER BY intent.cloid",
            )?;
            Ok(statement
                .query_map([account], |row| row.get(0))?
                .collect::<Result<_, _>>()?)
        })
        .await
    }

    pub(crate) async fn full_position_protection_cloids(
        &self,
    ) -> Result<HashSet<String>, JournalError> {
        self.run_ack_read(|connection, account| {
            let mut statement = connection.prepare(
                "SELECT cloid, intent FROM order_intents
                 WHERE account = ?1 AND rejection IS NULL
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

    pub(crate) async fn record_fill(&self, report: &FillReport) -> Result<bool, JournalError> {
        let trade_id = report.trade_id.to_string();
        let instrument_id = report.instrument_id.to_string();
        let venue_order_id = report.venue_order_id.to_string();
        let client_order_id = report.client_order_id.map(|id| id.to_string());
        let payload = serde_json::to_string(report)?;
        self.write_authoritative_order_fact(
            ReceiptLookup::Venue {
                oid: venue_order_id.clone(),
                client_order_id: client_order_id.clone(),
            },
            move |connection, account, receipt| {
                if receipt.identity_conflict
                    || !link_order(
                        connection,
                        account,
                        &venue_order_id,
                        client_order_id.as_deref(),
                        receipt.cloid.as_deref(),
                        Some(&instrument_id),
                    )?
                {
                    return Ok(false);
                }
                let inserted = connection.execute(
                    "INSERT INTO fills (account, instrument_id, trade_id, payload) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT (account, instrument_id, trade_id) DO NOTHING",
                    params![account, instrument_id, trade_id, payload],
                )?;
                Ok(inserted > 0)
            },
        )
        .await
    }

    pub(crate) async fn strategy_order_owner(
        &self,
        instrument_id: InstrumentId,
        client_order_id: Option<ClientOrderId>,
        venue_order_id: Option<VenueOrderId>,
    ) -> Result<Option<StrategyOrderOwner>, JournalError> {
        self.run_ack_read(move |connection, account| {
            let row = connection
                .query_row(
                    "SELECT i.intent, i.client_order_id, r.order_type, r.reduce_only
                     FROM order_intents i JOIN account_risk_reservations r
                         ON r.account = i.account AND r.cloid = i.cloid
                     WHERE i.account = ?1 AND r.instrument = ?2 AND r.order_type IS NOT NULL
                       AND i.intent LIKE 'strategy %: %'
                       AND NOT EXISTS (SELECT 1 FROM order_intents other
                           WHERE other.account = i.account AND other.venue_order_id = ?4
                             AND other.cloid <> i.cloid)
                       AND ((?3 IS NOT NULL AND (i.client_order_id = ?3 OR i.cloid = ?3 COLLATE NOCASE)
                             AND (?4 IS NULL OR i.venue_order_id IS NULL OR i.venue_order_id = ?4))
                         OR (?3 IS NULL AND i.venue_order_id = ?4))",
                    params![
                        account,
                        instrument_id.to_string(),
                        client_order_id.map(|id| id.to_string()),
                        venue_order_id.map(|id| id.to_string()),
                    ],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?,
                              row.get::<_, String>(2)?, row.get::<_, bool>(3)?)),
                )
                .optional()?;
            row.map(|(intent, client_order_id, order_type, reduce_only)| {
                let strategy_id = intent
                    .strip_prefix("strategy ")
                    .and_then(|intent| intent.split_once(": "))
                    .and_then(|(id, _)| StrategyId::new_checked(id).ok())
                    .ok_or(JournalError::Invalid("strategy ID"))?;
                Ok(StrategyOrderOwner {
                    strategy_id,
                    client_order_id: ClientOrderId::new_checked(client_order_id)
                        .map_err(|_| JournalError::Invalid("client order ID"))?,
                    order_type: order_type.parse()
                        .map_err(|_| JournalError::Invalid("order type"))?,
                    reduce_only,
                })
            })
            .transpose()
        })
        .await
    }

    async fn record_fact(&self, fact: OrderFact) -> Result<bool, JournalError> {
        self.write_authoritative_order_fact(
            ReceiptLookup::Venue {
                oid: fact.venue_order_id.clone(),
                client_order_id: fact.client_order_id.clone(),
            },
            move |connection, account, receipt| fact.persist(connection, account, receipt),
        )
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        run: impl FnOnce(&mut Connection, &str) -> Result<T, JournalError> + Send + 'static,
    ) -> Result<T, JournalError> {
        self.writer.run(run).await
    }
}

pub(crate) fn receipt_path(journal_path: &Path) -> PathBuf {
    let mut path = journal_path.as_os_str().to_os_string();
    path.push("-receipts");
    PathBuf::from(path)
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
    fn from_report(
        report: &OrderStatusReport,
        venue_timestamp: Option<i64>,
    ) -> Result<Self, JournalError> {
        Ok(Self {
            venue_order_id: report.venue_order_id.to_string(),
            client_order_id: report.client_order_id.map(|id| id.to_string()),
            instrument_id: Some(report.instrument_id.to_string()),
            state: OrderState {
                status: report.order_status,
                venue_timestamp,
                filled_qty: Some(report.filled_qty.as_decimal()),
            },
            payload: serde_json::to_string(report)?,
        })
    }

    fn advanced_state(
        &self,
        connection: &Connection,
        account: &str,
    ) -> Result<Option<OrderState>, JournalError> {
        let previous = latest_order_state(connection, account, &self.venue_order_id)?;
        Ok(self.advance_from(previous.map(|(_, state)| state)))
    }

    fn advance_from(&self, previous: Option<OrderState>) -> Option<OrderState> {
        let mut state = self.state.clone();
        if let Some(previous) = previous {
            state.filled_qty = state.filled_qty.or(previous.filled_qty);
            if !state.advances(&previous) {
                return None;
            }
        }
        Some(state)
    }

    fn persist(
        &self,
        connection: &Connection,
        account: &str,
        receipt: AcknowledgmentContext,
    ) -> Result<bool, JournalError> {
        if receipt.identity_conflict
            || !link_order(
                connection,
                account,
                &self.venue_order_id,
                self.client_order_id.as_deref(),
                receipt.cloid.as_deref(),
                self.instrument_id.as_deref(),
            )?
        {
            return Ok(false);
        }
        let previous = latest_order_state(connection, account, &self.venue_order_id)?;
        let base_sequence = previous.as_ref().map_or(0, |(sequence, _)| *sequence);
        let previous = match receipt.state {
            Some((observed_sequence, state)) if observed_sequence == base_sequence => Some(state),
            _ => previous.map(|(_, state)| state),
        };
        let Some(state) = self.advance_from(previous) else {
            return Ok(false);
        };
        connection.execute(
            "INSERT INTO order_events
                (account, venue_order_id, venue_timestamp_ns, status, terminal, filled_qty, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                account,
                self.venue_order_id,
                state.venue_timestamp,
                state.status.as_ref(),
                state.status.is_closed(),
                state.filled_qty.map(|qty| qty.to_string()),
                self.payload,
            ],
        )?;
        Ok(true)
    }

    fn check_ack_identity(
        &self,
        connection: &Connection,
        account: &str,
    ) -> Result<(), JournalError> {
        let Some(client_order_id) = &self.client_order_id else {
            return Ok(());
        };
        let conflict = connection.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM linked_order_intents
                 WHERE account = ?1 AND venue_order_id = ?2
                 AND NOT (cloid = ?3 COLLATE NOCASE OR client_order_id = ?3)
                 UNION ALL
                 SELECT 1 FROM main.order_intents i JOIN linked_order_intents l USING (account, cloid)
                 WHERE i.account = ?1 AND l.venue_order_id <> ?2
                 AND (i.cloid = ?3 COLLATE NOCASE OR i.client_order_id = ?3)
             )",
            params![account, self.venue_order_id, client_order_id],
            |row| row.get::<_, bool>(0),
        )?;
        if conflict {
            return Err(JournalError::Invalid("acknowledgment identity"));
        }
        Ok(())
    }
}

fn latest_order_state(
    connection: &Connection,
    account: &str,
    venue_order_id: &str,
) -> Result<Option<(i64, OrderState)>, JournalError> {
    connection
        .query_row(
            "SELECT sequence, status, venue_timestamp_ns, filled_qty FROM order_events
             WHERE account = ?1 AND venue_order_id = ?2 ORDER BY sequence DESC LIMIT 1",
            params![account, venue_order_id],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?
        .map(|(sequence, status, venue_timestamp, filled_qty)| {
            Ok((
                sequence,
                OrderState {
                    status: status
                        .parse()
                        .map_err(|_| JournalError::Invalid("stored order status"))?,
                    venue_timestamp,
                    filled_qty: filled_qty.as_deref().map(parse_quantity).transpose()?,
                },
            ))
        })
        .transpose()
}

fn intent_expression(intent: &str) -> &str {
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

fn count_unconfirmed(connection: &Connection, account: &str) -> rusqlite::Result<(u32, u32)> {
    connection.query_row(
        "SELECT
            (SELECT count(*) FROM order_intents WHERE account = ?1 AND venue_order_id IS NULL AND rejection IS NULL),
            (SELECT count(*) FROM native_order_attempts WHERE account = ?1 AND venue_order_id IS NULL AND rejection IS NULL)",
        [account],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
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

fn link_order(
    connection: &Connection,
    account: &str,
    venue_order_id: &str,
    client_order_id: Option<&str>,
    receipt_cloid: Option<&str>,
    instrument_id: Option<&str>,
) -> rusqlite::Result<bool> {
    if let (Some(client_order_id), Some(cloid)) = (client_order_id, receipt_cloid)
        && !client_order_id.eq_ignore_ascii_case(cloid)
        && !connection.query_row(
            "SELECT EXISTS (SELECT 1 FROM order_intents
                            WHERE account = ?1 AND cloid = ?2 AND client_order_id = ?3)",
            params![account, cloid, client_order_id],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Ok(false);
    }
    let client_order_id = receipt_cloid.or(client_order_id);
    if !order_matches_instrument(
        connection,
        account,
        venue_order_id,
        client_order_id,
        instrument_id,
    )? {
        return Ok(false);
    }
    connection.execute(
        "UPDATE order_intents SET venue_order_id = ?2, rejection = NULL
         WHERE account = ?1 AND (cloid = ?3 COLLATE NOCASE OR client_order_id = ?3)
         AND venue_order_id IS NULL
         AND NOT EXISTS (SELECT 1 FROM order_intents i
                          WHERE i.account = ?1 AND i.venue_order_id = ?2)",
        params![account, venue_order_id, client_order_id],
    )?;
    Ok(true)
}

fn order_matches_instrument(
    connection: &Connection,
    account: &str,
    venue_order_id: &str,
    client_order_id: Option<&str>,
    instrument_id: Option<&str>,
) -> rusqlite::Result<bool> {
    if let Some(instrument_id) = instrument_id
        && connection.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM order_intents i JOIN account_risk_reservations r
                     ON r.account = i.account AND r.cloid = i.cloid
                 WHERE i.account = ?1 AND r.instrument <> ?4
                   AND (i.venue_order_id = ?2 OR i.cloid = ?3 COLLATE NOCASE OR i.client_order_id = ?3)
             )",
            params![account, venue_order_id, client_order_id, instrument_id],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Ok(false);
    }
    Ok(true)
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
        journal
            .record_rejection(CLOID, "venue_rejected")
            .await
            .unwrap();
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
        assert!(journal.record_recovery(CLOID, &entry).await.unwrap());
        assert!(!journal.record_recovery(CLOID, &entry).await.unwrap());
        assert!(journal.pending().await.unwrap().is_empty());
        assert_eq!(other.pending().await.unwrap(), [CLOID]);
        drop(journal);

        let journal = Journal::open(&path, ACCOUNT).unwrap();
        assert!(journal.pending().await.unwrap().is_empty());
        let (status, payload): (String, String) = journal
            .run(|connection, account| {
                Ok(connection.query_row(
                    "SELECT status, payload FROM order_events WHERE account = ?1",
                    [account],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(status, "CANCELED");
        assert_eq!(serde_json::from_str::<Value>(&payload).unwrap(), entry);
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
            .record_native_outcome(rejected, NativeOutcome::Rejected("trailing_stop_rejected"))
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
            .record_recovery(CLOID, &rest_order("open", "0.002", 2))
            .await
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
    async fn order_updates_link_duplicates_and_stale_events_without_regressing() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("journal.sqlite3"), ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 20$")
            .await
            .unwrap();
        journal
            .record_rejection(CLOID, "venue_rejected")
            .await
            .unwrap();
        assert!(journal.pending().await.unwrap().is_empty());

        let open = rest_order("open", "0.002", 2);
        assert!(journal.record_recovery(CLOID, &open).await.unwrap());
        assert!(!journal.record_recovery(CLOID, &open).await.unwrap());
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);
        journal
            .record_rejection(CLOID, "venue_rejected")
            .await
            .unwrap();
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);

        let partial = rest_order("open", "0.001", 2);
        assert!(journal.record_recovery(CLOID, &partial).await.unwrap());
        assert!(!journal.record_recovery(CLOID, &open).await.unwrap());
        let terminal = rest_order("filled", "0.000", 2);
        assert!(journal.record_recovery(CLOID, &terminal).await.unwrap());
        let stale = rest_order("canceled", "0.000", 1);
        assert!(!journal.record_recovery(CLOID, &stale).await.unwrap());
        let reopened = rest_order("open", "0.000", 3);
        assert!(!journal.record_recovery(CLOID, &reopened).await.unwrap());
        assert!(journal.pending().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn buffered_ack_is_visible_locally_until_batch_commit() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 0.002")
            .await
            .unwrap();
        let ack = submit_ack();
        assert!(journal.record_ack(&ack).await.unwrap());
        assert!(!journal.record_ack(&ack).await.unwrap());
        assert_eq!(journal.queued_acks(), 1);
        let unconfirmed = journal.unconfirmed_orders().await.unwrap();
        assert_eq!(unconfirmed.total, 0);
        assert!(unconfirmed.orders.is_empty());
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);

        let reopened = Journal::open(&path, ACCOUNT).unwrap();
        assert_eq!(reopened.unconfirmed_counts().await.unwrap(), (1, 0));
        journal.flush_acks().await.unwrap();
        assert_eq!(journal.queued_acks(), 0);
        assert_eq!(reopened.unconfirmed_counts().await.unwrap(), (0, 0));
        assert_eq!(reopened.pending().await.unwrap(), [CLOID]);
    }

    #[tokio::test]
    async fn a_late_receipt_flush_preserves_the_later_order_state() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let earlier = Journal::open(&path, ACCOUNT).unwrap();
        let later = Journal::open(&path, ACCOUNT).unwrap();
        earlier
            .record_intent(CLOID, CLIENT_ID, "buy 0.002")
            .await
            .unwrap();
        assert!(earlier.record_ack(&submit_ack()).await.unwrap());

        let mut filled = submit_ack();
        filled.order_status = OrderStatus::Filled;
        filled.filled_qty = Quantity::from("0.002");
        assert!(later.record_ack(&filled).await.unwrap());
        later.flush_acks().await.unwrap();
        earlier.flush_acks().await.unwrap();

        assert_eq!(earlier.unconfirmed_counts().await.unwrap(), (0, 0));
        assert!(earlier.pending().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_durable_receipt_links_an_unattributed_fill_after_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 0.002")
            .await
            .unwrap();
        assert!(journal.record_ack(&submit_ack()).await.unwrap());
        journal.flush_acks().await.unwrap();
        drop(journal);

        let stored_oid =
            |connection: &Connection| {
                connection.query_row(
                "SELECT venue_order_id FROM order_intents WHERE account = ?1 AND cloid = ?2",
                params![ACCOUNT, CLOID],
                |row| row.get::<_, Option<String>>(0),
            ).unwrap()
            };
        let primary = Connection::open(&path).unwrap();
        assert_eq!(stored_oid(&primary), None);
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        assert!(
            !journal
                .record_rejection(CLOID, "order_rejected")
                .await
                .unwrap()
        );
        let mut fill = fill_report(INSTRUMENT);
        fill.client_order_id = None;
        assert!(journal.record_fill(&fill).await.unwrap());
        assert_eq!(stored_oid(&primary).as_deref(), Some("123"));
    }

    #[tokio::test]
    async fn an_acknowledged_client_id_cannot_be_relinked_by_authoritative_updates() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 0.002")
            .await
            .unwrap();
        assert!(journal.record_ack(&submit_ack()).await.unwrap());
        journal.flush_acks().await.unwrap();

        let mut fill = fill_report(INSTRUMENT);
        fill.venue_order_id = VenueOrderId::new("456");
        assert!(!journal.record_fill(&fill).await.unwrap());
        let mut update = submit_ack();
        update.venue_order_id = VenueOrderId::new("456");
        assert!(!journal.record_order_update(&update).await.unwrap());

        let reader = Connection::open(&path).unwrap();
        let oid: Option<String> = reader
            .query_row(
                "SELECT venue_order_id FROM order_intents WHERE account = ?1 AND cloid = ?2",
                params![ACCOUNT, CLOID],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(oid, None);
        assert!(journal.record_fill(&fill_report(INSTRUMENT)).await.unwrap());
    }

    #[tokio::test]
    async fn venue_status_supersedes_later_local_ack_timestamp() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("journal.sqlite3"), ACCOUNT).unwrap();
        journal
            .record_intent(CLOID, CLIENT_ID, "buy 20$")
            .await
            .unwrap();

        let ack = submit_ack();
        journal.record_ack(&ack).await.unwrap();
        assert_eq!(journal.pending().await.unwrap(), [CLOID]);

        let accepted = rest_order("open", "0.002", 2);
        assert!(journal.record_recovery(CLOID, &accepted).await.unwrap());
        assert!(!journal.record_recovery(CLOID, &accepted).await.unwrap());
        journal.record_ack(&ack).await.unwrap();
        assert!(!journal.record_recovery(CLOID, &accepted).await.unwrap());

        let canceled = rest_order("canceled", "0.002", 3);
        assert!(journal.record_recovery(CLOID, &canceled).await.unwrap());
        journal.record_ack(&ack).await.unwrap();
        assert!(journal.pending().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn fill_dedupe_survives_reopen_and_respects_account_and_instrument() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, ACCOUNT).unwrap();
        let fill = fill_report(INSTRUMENT);
        assert!(journal.record_fill(&fill).await.unwrap());
        drop(journal);

        let journal = Journal::open(&path, ACCOUNT).unwrap();
        assert!(!journal.record_fill(&fill_report(INSTRUMENT)).await.unwrap());
        assert!(
            journal
                .record_fill(&fill_report("ETH-USD-PERP.HYPERLIQUID"))
                .await
                .unwrap()
        );
        let other = Journal::open(&path, "other-account").unwrap();
        assert!(other.record_fill(&fill).await.unwrap());
        let payload: String = journal
            .run(|connection, account| {
                Ok(connection.query_row(
                    "SELECT payload FROM fills WHERE account = ?1 AND instrument_id = ?2",
                    [account, INSTRUMENT],
                    |row| row.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&payload).unwrap(),
            serde_json::to_value(&fill).unwrap()
        );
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
