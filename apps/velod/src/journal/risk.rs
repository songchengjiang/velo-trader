use std::{collections::HashSet, sync::Arc};

use nautilus_model::enums::OrderStatus;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use rust_decimal::Decimal;
use velo_command::dsl::{Action, compile};

use super::{Journal, JournalError, insert_intents, intent_expression};
#[cfg(test)]
use crate::strategy::latency_probe;

const RISK_RECOVERY_LIMIT: usize = 10;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RiskLimits {
    pub(crate) max_order_notional: Option<Decimal>,
    pub(crate) max_market_exposure: Option<Decimal>,
}

impl RiskLimits {
    pub(crate) fn check_order_notional(
        self,
        notional: Option<Decimal>,
    ) -> Result<(), RiskAdmissionError> {
        if let Some(limit) = self.max_order_notional {
            let notional = notional.ok_or(RiskAdmissionError::PriceUnbounded)?;
            if notional > limit {
                return Err(RiskAdmissionError::OrderLimit { notional, limit });
            }
        }
        Ok(())
    }
}

pub(crate) struct RiskOrderIntent {
    pub(crate) cloid: String,
    pub(crate) client_order_id: String,
    pub(crate) intent: String,
    pub(crate) reduce_only: bool,
    pub(crate) order_type: nautilus_model::enums::OrderType,
    pub(crate) notional: Option<Decimal>,
}

pub(crate) struct RiskSnapshot {
    pub(crate) baseline: Decimal,
    pub(crate) active_cloids: Vec<String>,
    pub(crate) terminal_cloids: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum RiskAdmissionError {
    #[error("account opening orders are paused")]
    Paused,
    #[error("the exchange does not expose a reliable price bound for this opening order")]
    PriceUnbounded,
    #[error("order notional {notional} exceeds the configured limit {limit}")]
    OrderLimit { notional: Decimal, limit: Decimal },
    #[error(
        "market exposure {observed} + reserved {reserved} + new {proposed} exceeds the configured limit {limit}"
    )]
    MarketLimit {
        observed: Decimal,
        reserved: Decimal,
        proposed: Decimal,
        limit: Decimal,
    },
    #[error(transparent)]
    Unavailable(#[from] JournalError),
}

pub(super) fn migrate(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE TABLE account_risk_settings (
            account TEXT PRIMARY KEY NOT NULL,
            paused INTEGER NOT NULL DEFAULT 0,
            max_order_notional TEXT,
            max_market_exposure TEXT
        );
        CREATE TABLE account_risk_reservations (
            account TEXT NOT NULL,
            instrument TEXT NOT NULL,
            cloid TEXT NOT NULL,
            reduce_only INTEGER NOT NULL,
            notional TEXT,
            PRIMARY KEY (account, cloid)
        );
        CREATE INDEX account_risk_reservations_market
            ON account_risk_reservations (account, instrument) WHERE reduce_only = 0;
        ALTER TABLE native_order_attempts ADD COLUMN risk_reduce_only INTEGER;",
    )
}

impl Journal {
    pub(crate) async fn risk_settings(&self) -> Result<(bool, RiskLimits), JournalError> {
        self.run_ack_read(risk_settings).await
    }

    pub(crate) async fn configure_risk_limits(
        &self,
        limits: RiskLimits,
    ) -> Result<(), JournalError> {
        self.run(move |connection, account| {
            validate_amount(limits.max_order_notional)?;
            validate_amount(limits.max_market_exposure)?;
            connection.execute(
                "INSERT INTO account_risk_settings (account, max_order_notional, max_market_exposure)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT (account) DO UPDATE SET
                    max_order_notional = COALESCE(excluded.max_order_notional, max_order_notional),
                    max_market_exposure = COALESCE(excluded.max_market_exposure, max_market_exposure)",
                params![
                    account,
                    limits.max_order_notional.map(|amount| amount.to_string()),
                    limits.max_market_exposure.map(|amount| amount.to_string()),
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn set_risk_paused(&self, paused: bool) -> Result<(), JournalError> {
        self.run(move |connection, account| {
            connection.execute(
                "INSERT INTO account_risk_settings (account, paused) VALUES (?1, ?2)
                 ON CONFLICT (account) DO UPDATE SET paused = excluded.paused",
                params![account, paused],
            )?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn clear_risk_limits(&self) -> Result<(), JournalError> {
        self.run(|connection, account| {
            connection.execute(
                "UPDATE account_risk_settings SET max_order_notional = NULL, max_market_exposure = NULL WHERE account = ?1",
                [account],
            )?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn risk_terminal_cloids(
        &self,
        instrument: &str,
    ) -> Result<Vec<String>, JournalError> {
        let instrument = instrument.to_owned();
        self.run_ack_read(move |connection, account| {
            // Only venue lookups provide the authoritative timestamp used for release.
            let mut statement = connection.prepare(
                "SELECT reservation.cloid FROM account_risk_reservations AS reservation
                 JOIN order_intents AS intent USING (account, cloid)
                 WHERE reservation.account = ?1 AND reservation.instrument = ?2 AND reservation.reduce_only = 0 AND (
                    SELECT event.terminal AND event.venue_timestamp_ns IS NOT NULL AND event.status != ?3
                    FROM order_events AS event
                    WHERE event.account = intent.account AND event.venue_order_id = intent.venue_order_id
                    ORDER BY event.sequence DESC LIMIT 1
                 ) = 1 ORDER BY reservation.cloid",
            )?;
            Ok(statement
                .query_map(params![account, instrument, OrderStatus::Triggered.as_ref()], |row| row.get(0))?
                .collect::<Result<_, _>>()?)
        })
        .await
    }

    pub(crate) async fn risk_unobserved_cloids(
        &self,
        instrument: &str,
        active_cloids: &[String],
    ) -> Result<Vec<String>, JournalError> {
        let instrument = instrument.to_owned();
        let active_cloids: HashSet<_> = active_cloids.iter().cloned().collect();
        let cursors = Arc::clone(&self.risk_recovery_cursors);
        self.run_ack_read(move |connection, account| {
            let mut cursors = cursors.lock().map_err(|_| JournalError::Poisoned)?;
            let previous = cursors.get(&instrument).copied().unwrap_or_default();
            // Rotate past missing CLOIDs so they cannot starve newer reservations.
            let mut statement = connection.prepare(
                "SELECT reservation.rowid, reservation.cloid
                 FROM account_risk_reservations AS reservation JOIN order_intents AS intent USING (account, cloid)
                 WHERE reservation.account = ?1 AND reservation.instrument = ?2
                 AND reservation.reduce_only = 0 AND intent.rejection IS NULL AND COALESCE((
                    SELECT event.terminal AND event.venue_timestamp_ns IS NOT NULL AND event.status != ?3
                    FROM order_events AS event
                    WHERE event.account = intent.account AND event.venue_order_id = intent.venue_order_id
                    ORDER BY event.sequence DESC LIMIT 1
                 ), 0) = 0 ORDER BY reservation.rowid <= ?4, reservation.rowid",
            )?;
            let mut rows = statement.query(params![account, instrument, OrderStatus::Triggered.as_ref(), previous])?;
            let mut cloids = Vec::new();
            let mut last = previous;
            while let Some(row) = rows.next()? {
                let cloid = row.get::<_, String>(1)?;
                if active_cloids.contains(&cloid) {
                    continue;
                }
                cloids.push(cloid);
                last = row.get(0)?;
                if cloids.len() == RISK_RECOVERY_LIMIT {
                    break;
                }
            }
            if !cloids.is_empty() {
                cursors.insert(instrument, last);
            }
            Ok(cloids)
        })
        .await
    }

    pub(crate) async fn admit_risk(
        &self,
        instrument: String,
        intents: Vec<RiskOrderIntent>,
        snapshot: Option<RiskSnapshot>,
    ) -> Result<(), RiskAdmissionError> {
        self.run(move |connection, account| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let (paused, limits) = risk_settings(&transaction, account)?;
            let openings = || intents.iter().filter(|intent| !intent.reduce_only);
            let increases_exposure = openings().next().is_some();
            if paused && increases_exposure {
                return Ok(Err(RiskAdmissionError::Paused));
            }
            if instrument.is_empty() || intents.is_empty() {
                return Err(JournalError::Invalid("risk admission"));
            }
            for intent in openings() {
                validate_amount(intent.notional)?;
                if let Err(error) = limits.check_order_notional(intent.notional) {
                    return Ok(Err(error));
                }
            }
            if let Some(limit) = limits.max_market_exposure.filter(|_| increases_exposure) {
                let snapshot =
                    snapshot.ok_or(JournalError::Invalid("missing risk exposure snapshot"))?;
                if snapshot.baseline < Decimal::ZERO {
                    return Err(JournalError::Invalid("risk exposure snapshot"));
                }
                let observed = snapshot.baseline;
                let reserved = reserved_exposure(&transaction, account, &instrument, snapshot)?;
                let proposed = openings().try_fold(Decimal::ZERO, |total, intent| {
                    add_exposure(total, known_notional(intent.notional)?)
                })?;
                if add_exposure(add_exposure(observed, reserved)?, proposed)? > limit {
                    return Ok(Err(RiskAdmissionError::MarketLimit {
                        observed,
                        reserved,
                        proposed,
                        limit,
                    }));
                }
            }
            insert_intents(
                &transaction,
                account,
                intents.iter().map(|intent| {
                    (
                        intent.cloid.as_str(),
                        intent.client_order_id.as_str(),
                        intent.intent.as_str(),
                    )
                }),
            )?;
            {
                let mut insert = transaction.prepare(
                    "INSERT INTO account_risk_reservations
                         (account, instrument, cloid, reduce_only, notional, order_type)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )?;
                for intent in intents {
                    insert.execute(params![
                        account,
                        instrument,
                        intent.cloid,
                        intent.reduce_only,
                        intent.notional.map(|amount| amount.to_string()),
                        intent.order_type.as_ref(),
                    ])?;
                }
            }
            #[cfg(test)]
            let started = latency_probe::now();
            let commit = transaction.commit();
            #[cfg(test)]
            latency_probe::elapsed("sqlite_intent_commit", started);
            commit?;
            Ok(Ok(()))
        })
        .await?
    }

    pub(crate) async fn admit_native_risk(
        &self,
        instrument: String,
        intent: String,
        reduce_only: bool,
    ) -> Result<i64, RiskAdmissionError> {
        self.run(move |connection, account| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !reduce_only {
                let (paused, limits) = risk_settings(&transaction, account)?;
                if paused {
                    return Ok(Err(RiskAdmissionError::Paused));
                }
                if limits.max_market_exposure.is_some() || limits.max_order_notional.is_some() {
                    return Ok(Err(RiskAdmissionError::PriceUnbounded));
                }
            }
            transaction.execute(
                "INSERT INTO native_order_attempts (account, instrument, intent, risk_reduce_only)
                 VALUES (?1, ?2, ?3, ?4)",
                params![account, instrument, intent, reduce_only],
            )?;
            let sequence = transaction.last_insert_rowid();
            transaction.commit()?;
            Ok(Ok(sequence))
        })
        .await?
    }
}

fn risk_settings(
    connection: &Connection,
    account: &str,
) -> Result<(bool, RiskLimits), JournalError> {
    let stored = connection
        .query_row(
            "SELECT paused, max_order_notional, max_market_exposure FROM account_risk_settings
             WHERE account = ?1",
            [account],
            |row| {
                Ok((
                    row.get::<_, bool>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((paused, max_order_notional, max_market_exposure)) = stored else {
        return Ok((false, RiskLimits::default()));
    };
    Ok((
        paused,
        RiskLimits {
            max_order_notional: parse_amount(max_order_notional)?,
            max_market_exposure: parse_amount(max_market_exposure)?,
        },
    ))
}

fn reserved_exposure(
    connection: &Connection,
    account: &str,
    instrument: &str,
    snapshot: RiskSnapshot,
) -> Result<Decimal, JournalError> {
    require_valued_history(connection, account, instrument)?;
    let covered: HashSet<_> = snapshot
        .active_cloids
        .into_iter()
        .chain(snapshot.terminal_cloids)
        .collect();
    let mut statement = connection.prepare(
        "SELECT reservation.cloid, reservation.notional
         FROM account_risk_reservations AS reservation JOIN order_intents AS intent USING (account, cloid)
         WHERE reservation.account = ?1 AND reservation.instrument = ?2
         AND reservation.reduce_only = 0 AND intent.rejection IS NULL",
    )?;
    let mut rows = statement.query(params![account, instrument])?;
    let mut total = Decimal::ZERO;
    while let Some(row) = rows.next()? {
        let cloid: String = row.get(0)?;
        if covered.contains(&cloid) {
            continue;
        }
        total = add_exposure(total, known_notional(parse_amount(row.get(1)?)?)?)?;
    }
    Ok(total)
}

fn require_valued_history(
    connection: &Connection,
    account: &str,
    instrument: &str,
) -> Result<(), JournalError> {
    // Old regular intents lack the market and exact order size. Only a venue ID or rejection
    // can resolve them. An old native intent has a market, and can be scoped to that market.
    let mut statement = connection.prepare(
        "SELECT intent.intent FROM order_intents AS intent
         WHERE intent.account = ?1 AND intent.venue_order_id IS NULL AND intent.rejection IS NULL
         AND NOT EXISTS (
            SELECT 1 FROM account_risk_reservations AS reservation
            WHERE reservation.account = intent.account AND reservation.cloid = intent.cloid
         )
         UNION ALL
         SELECT intent FROM native_order_attempts
         WHERE account = ?1 AND instrument = ?2 AND venue_order_id IS NULL AND rejection IS NULL
         AND risk_reduce_only IS NOT 1",
    )?;
    let mut rows = statement.query(params![account, instrument])?;
    while let Some(row) = rows.next()? {
        let intent: String = row.get(0)?;
        if !compile(intent_expression(&intent)).is_ok_and(|command| {
            command.reduce_only
                || matches!(
                    command.action,
                    Action::Close { .. } | Action::CloseAll | Action::Protect { .. }
                )
        }) {
            return Err(JournalError::Invalid(
                "unvalued legacy opening order pending reconciliation",
            ));
        }
    }
    Ok(())
}

fn parse_amount(value: Option<String>) -> Result<Option<Decimal>, JournalError> {
    let amount = value
        .map(|value| Decimal::from_str_exact(&value))
        .transpose()
        .map_err(|_| JournalError::Invalid("stored risk notional"))?;
    validate_amount(amount)?;
    Ok(amount)
}

fn validate_amount(amount: Option<Decimal>) -> Result<(), JournalError> {
    if amount.is_some_and(|amount| amount <= Decimal::ZERO) {
        return Err(JournalError::Invalid("nonpositive risk notional"));
    }
    Ok(())
}

fn known_notional(amount: Option<Decimal>) -> Result<Decimal, JournalError> {
    amount.ok_or(JournalError::Invalid(
        "missing risk notional for an opening order",
    ))
}

fn add_exposure(left: Decimal, right: Decimal) -> Result<Decimal, JournalError> {
    left.checked_add(right)
        .ok_or(JournalError::Invalid("risk notional total"))
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
        reports::OrderStatusReport,
        types::Quantity,
    };
    use serde_json::json;

    use super::*;

    const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
    const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";

    #[tokio::test]
    async fn pause_and_limits_are_account_scoped_and_survive_restart() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, "account").unwrap();
        let other = Journal::open(&path, "other").unwrap();
        journal
            .configure_risk_limits(RiskLimits {
                max_order_notional: Some(50.into()),
                ..RiskLimits::default()
            })
            .await
            .unwrap();
        journal.set_risk_paused(true).await.unwrap();
        journal
            .configure_risk_limits(RiskLimits {
                max_market_exposure: Some(100.into()),
                ..RiskLimits::default()
            })
            .await
            .unwrap();
        assert_eq!(
            other.risk_settings().await.unwrap(),
            (false, RiskLimits::default())
        );
        drop(journal);

        let journal = Journal::open(&path, "account").unwrap();
        let limits = RiskLimits {
            max_order_notional: Some(50.into()),
            max_market_exposure: Some(100.into()),
        };
        assert_eq!(journal.risk_settings().await.unwrap(), (true, limits));
        assert!(matches!(
            journal
                .admit_risk(BTC.into(), vec![order(1, 1)], None)
                .await,
            Err(RiskAdmissionError::Paused)
        ));
        assert!(matches!(
            journal
                .admit_native_risk(BTC.into(), "twap buy 20$ over 5".into(), false)
                .await,
            Err(RiskAdmissionError::Paused)
        ));
        let mut closing = order(1, 1);
        closing.reduce_only = true;
        closing.notional = None;
        journal
            .admit_risk(BTC.into(), vec![closing], None)
            .await
            .unwrap();
        journal
            .admit_native_risk(BTC.into(), "twap sell 20$ over 5".into(), true)
            .await
            .unwrap();
        journal.set_risk_paused(false).await.unwrap();
        assert_eq!(journal.risk_settings().await.unwrap(), (false, limits));
        assert!(matches!(
            journal
                .admit_native_risk(BTC.into(), "twap buy 20$ over 5".into(), false)
                .await,
            Err(RiskAdmissionError::PriceUnbounded)
        ));
        assert!(matches!(
            journal
                .admit_risk(BTC.into(), vec![order(2, 51)], Some(snapshot(0)))
                .await,
            Err(RiskAdmissionError::OrderLimit { .. })
        ));
        journal
            .admit_risk(BTC.into(), vec![order(2, 50)], Some(snapshot(0)))
            .await
            .unwrap();
        journal.set_risk_paused(true).await.unwrap();
        journal.clear_risk_limits().await.unwrap();
        assert_eq!(
            journal.risk_settings().await.unwrap(),
            (true, RiskLimits::default())
        );
    }

    #[tokio::test]
    async fn concurrent_admissions_share_unconfirmed_reservations_across_restarts() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.sqlite3");
        let journal = Journal::open(&path, "account").unwrap();
        let concurrent = Journal::open(&path, "account").unwrap();
        journal
            .configure_risk_limits(market_limit(100))
            .await
            .unwrap();

        let (first, second) = tokio::join!(
            journal.admit_risk(BTC.into(), vec![order(1, 60)], Some(snapshot(0))),
            concurrent.admit_risk(BTC.into(), vec![order(2, 60)], Some(snapshot(0))),
        );
        let losing_order = match (first, second) {
            (Ok(()), Err(RiskAdmissionError::MarketLimit { .. })) => 2,
            (Err(RiskAdmissionError::MarketLimit { .. }), Ok(())) => 1,
            results => panic!("expected exactly one successful admission, got {results:?}"),
        };
        assert_eq!(journal.unconfirmed_counts().await.unwrap(), (1, 0));
        drop(concurrent);
        drop(journal);

        let journal = Journal::open(&path, "account").unwrap();
        assert!(matches!(
            journal.admit_risk(BTC.into(), vec![order(losing_order, 41)], Some(snapshot(0))).await,
            Err(RiskAdmissionError::MarketLimit { reserved, .. }) if reserved == Decimal::from(60)
        ));
        journal
            .admit_risk(BTC.into(), vec![order(losing_order, 40)], Some(snapshot(0)))
            .await
            .unwrap();
        journal
            .admit_risk(ETH.into(), vec![order(3, 100)], Some(snapshot(0)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn bounded_recovery_rotates_through_unresolved_cloids_for_each_market() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("journal.sqlite3"), "account").unwrap();
        let limit = u32::try_from(RISK_RECOVERY_LIMIT).unwrap();
        let orders = (1..=limit + 1).map(|id| order(id, 1)).collect();
        journal.admit_risk(BTC.into(), orders, None).await.unwrap();
        journal
            .admit_risk(ETH.into(), vec![order(limit + 2, 1)], None)
            .await
            .unwrap();

        let first = journal.risk_unobserved_cloids(BTC, &[]).await.unwrap();
        assert_eq!(first.len(), RISK_RECOVERY_LIMIT);
        let other_market = journal.risk_unobserved_cloids(ETH, &[]).await.unwrap();
        assert_eq!(other_market, [order(limit + 2, 1).cloid]);

        let visible = vec![order(1, 1).cloid];
        let second = journal
            .clone()
            .risk_unobserved_cloids(BTC, &visible)
            .await
            .unwrap();
        assert_eq!(second.len(), RISK_RECOVERY_LIMIT);
        assert_eq!(second[0], order(limit + 1, 1).cloid);
        assert!(!second.contains(&visible[0]));
    }

    #[tokio::test]
    async fn reservations_are_covered_only_by_exact_visibility_or_prior_recovery() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("journal.sqlite3"), "account").unwrap();
        journal
            .configure_risk_limits(market_limit(100))
            .await
            .unwrap();
        let opening = order(1, 40);
        let cloid = opening.cloid.clone();
        let client_id = opening.client_order_id.clone();
        journal
            .admit_risk(BTC.into(), vec![opening], Some(snapshot(0)))
            .await
            .unwrap();
        assert_eq!(
            journal
                .risk_unobserved_cloids(BTC, &[order(2, 1).cloid])
                .await
                .unwrap(),
            [cloid.clone()]
        );

        let ack = OrderStatusReport::new(
            AccountId::new_checked("HYPERLIQUID-001").unwrap(),
            InstrumentId::from(BTC),
            Some(ClientOrderId::from(client_id.as_str())),
            VenueOrderId::new("123"),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Filled,
            Quantity::from("0.001"),
            Quantity::from("0.001"),
            1_000_000.into(),
            2_000_000.into(),
            3_000_000.into(),
            None,
        );
        journal.record_ack(&ack).await.unwrap();
        assert!(journal.risk_terminal_cloids(BTC).await.unwrap().is_empty());
        assert_eq!(
            journal.risk_unobserved_cloids(BTC, &[]).await.unwrap(),
            [cloid.clone()]
        );
        assert!(
            journal
                .risk_unobserved_cloids(BTC, std::slice::from_ref(&cloid))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            journal
                .admit_risk(BTC.into(), vec![order(2, 61)], Some(snapshot(0)))
                .await,
            Err(RiskAdmissionError::MarketLimit { .. })
        ));

        let mut visible = snapshot(40);
        visible.active_cloids.push(cloid.clone());
        let second = order(2, 60);
        let second_cloid = second.cloid.clone();
        journal
            .admit_risk(BTC.into(), vec![second], Some(visible))
            .await
            .unwrap();
        journal
            .record_rejection(&second_cloid, "venue_rejected")
            .await
            .unwrap();

        let recovery = json!({
            "order": {"oid": 123, "cloid": cloid, "origSz": "0.001", "sz": "0.000"},
            "status": "filled",
            "statusTimestamp": 4,
        });
        assert!(journal.record_recovery(&cloid, &recovery).await.unwrap());
        let terminal_cloids = journal.risk_terminal_cloids(BTC).await.unwrap();
        assert_eq!(terminal_cloids, [cloid]);
        let mut fresh = snapshot(35);
        fresh.terminal_cloids = terminal_cloids;
        journal
            .admit_risk(BTC.into(), vec![order(3, 65)], Some(fresh))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_unvalued_legacy_opening_blocks_until_definitively_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("journal.sqlite3"), "account").unwrap();
        journal
            .record_intent("close", "another-close", "close 0.1")
            .await
            .unwrap();
        journal
            .record_intent("legacy", "legacy-open", "buy 20$")
            .await
            .unwrap();
        journal
            .configure_risk_limits(market_limit(100))
            .await
            .unwrap();
        assert!(matches!(
            journal
                .admit_risk(BTC.into(), vec![order(1, 100)], Some(snapshot(0)))
                .await,
            Err(RiskAdmissionError::Unavailable(JournalError::Invalid(
                "unvalued legacy opening order pending reconciliation"
            )))
        ));
        journal
            .record_rejection("legacy", "venue_rejected")
            .await
            .unwrap();
        journal
            .admit_risk(BTC.into(), vec![order(1, 100)], Some(snapshot(0)))
            .await
            .unwrap();
        let cloid = order(1, 100).cloid;
        journal
            .record_rejection(&cloid, "venue_rejected")
            .await
            .unwrap();
        journal
            .admit_risk(BTC.into(), vec![order(2, 100)], Some(snapshot(0)))
            .await
            .unwrap();
    }

    fn order(id: u32, notional: u32) -> RiskOrderIntent {
        RiskOrderIntent {
            cloid: format!("0x{id:032x}"),
            client_order_id: format!("test-{id}"),
            intent: "buy 20$".into(),
            reduce_only: false,
            order_type: nautilus_model::enums::OrderType::Market,
            notional: Some(notional.into()),
        }
    }

    fn market_limit(limit: u32) -> RiskLimits {
        RiskLimits {
            max_market_exposure: Some(limit.into()),
            ..RiskLimits::default()
        }
    }

    fn snapshot(baseline: u32) -> RiskSnapshot {
        RiskSnapshot {
            baseline: baseline.into(),
            active_cloids: Vec::new(),
            terminal_cloids: Vec::new(),
        }
    }
}
