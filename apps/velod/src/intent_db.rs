//! Minimal pre-submission intent persistence implementing Nautilus [`CacheDatabaseAdapter`].
//!
//! Architecture Decision D4 & Production Invariant #2:
//! - Only `add_order` (pre-submission intent), `delete_order` (terminal cleanup), and
//!   `load_orders` / `load_index_order_client` touch SQLite `order_intents`.
//! - All hot-path updates (`update_order`, `add_account`, `update_account`, `add_position`,
//!   `update_position`, `add_quote`, `add_trade`, `add_bar`, `add_order_book`, `update_strategy`,
//!   snapshots, heartbeats) are pure in-memory No-ops (ZERO disk writes on hot path).
//! - Partitioned by `account_id` across 3 minimal WAL tables:
//!   1. `order_intents`
//!   2. `account_risk_settings`
//!   3. `native_order_attempts`

use std::{
    fmt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use ahash::AHashMap;
use async_trait::async_trait;
use bytes::Bytes;
use nautilus_common::cache::{
    CacheConfig,
    database::{CacheDatabaseAdapter, CacheDatabaseFactory, CacheMap},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    accounts::AccountAny,
    data::{
        Bar, CustomData, DataType, FundingRateUpdate, InstrumentClose, QuoteTick, TradeTick,
    },
    events::{OrderEventAny, OrderSnapshot, position::snapshot::PositionSnapshot},
    identifiers::{
        AccountId, ActorId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId,
        TraderId, VenueOrderId,
    },
    instruments::{InstrumentAny, SyntheticInstrument},
    orderbook::OrderBook,
    orders::{Order, OrderAny},
    position::Position,
    types::{Currency, Money},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use rust_decimal::Decimal;
use ustr::Ustr;
use velo_venues::derive_cloid_hex;

/// Persisted account-level risk limits and pause flag (`account_risk_settings`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountRiskSettings {
    pub paused: bool,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
}

/// Persisted native venue extension attempt (`native_order_attempts`), e.g. native TWAP.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeOrderAttempt {
    pub sequence: i64,
    pub account_id: String,
    pub instrument_id: String,
    pub intent: String,
    pub venue_order_id: Option<String>,
    pub rejection: Option<String>,
}

/// Persisted pre-submission order intent summary row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedOrderIntent {
    pub client_order_id: ClientOrderId,
    pub cloid: String,
    pub instrument_id: InstrumentId,
    pub side: String,
    pub qty: String,
    pub price: Option<String>,
    pub order_type: String,
    pub reduce_only: bool,
    pub account_id: AccountId,
    pub client_id: Option<ClientId>,
}

/// SQLite WAL-backed minimal intent database implementing [`CacheDatabaseAdapter`].
#[derive(Clone)]
pub struct VeloIntentDatabase {
    path: PathBuf,
    account_id: AccountId,
    conn: Arc<Mutex<Connection>>,
    write_count: Arc<AtomicU64>,
}

impl fmt::Debug for VeloIntentDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VeloIntentDatabase")
            .field("path", &self.path)
            .field("account_id", &self.account_id)
            .field("write_count", &self.write_count.load(Ordering::Relaxed))
            .finish()
    }
}

impl VeloIntentDatabase {
    /// Opens or creates the SQLite WAL database at `path`, scoped to `account_id`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database cannot be opened, WAL mode cannot be enabled, or
    /// schema creation fails.
    pub fn open(path: &Path, account_id: AccountId) -> anyhow::Result<Self> {
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            let updated: String =
                conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
            if !updated.eq_ignore_ascii_case("wal") && path.to_string_lossy() != ":memory:" {
                anyhow::bail!("SQLite WAL mode is required for VeloIntentDatabase, got {updated}");
            }
        }
        conn.pragma_update(None, "synchronous", "NORMAL")?;

        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS order_intents (
                account_id TEXT NOT NULL,
                client_order_id TEXT NOT NULL,
                cloid TEXT NOT NULL,
                instrument_id TEXT NOT NULL,
                side TEXT NOT NULL,
                qty TEXT NOT NULL,
                price TEXT,
                order_type TEXT NOT NULL,
                reduce_only INTEGER NOT NULL,
                client_id TEXT,
                order_json TEXT NOT NULL,
                PRIMARY KEY (account_id, client_order_id)
            );
            CREATE INDEX IF NOT EXISTS idx_order_intents_account_cloid
                ON order_intents (account_id, cloid COLLATE NOCASE);
            CREATE TABLE IF NOT EXISTS account_risk_settings (
                account_id TEXT PRIMARY KEY,
                max_order_notional TEXT,
                max_market_exposure TEXT,
                paused INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS native_order_attempts (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id TEXT NOT NULL,
                instrument_id TEXT NOT NULL,
                intent TEXT NOT NULL,
                venue_order_id TEXT,
                rejection TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_native_attempts_pending
                ON native_order_attempts (account_id, sequence)
                WHERE venue_order_id IS NULL AND rejection IS NULL;",
        )?;
        // Transparently backfill any legacy rows whose cloid used an older derivation
        // so restart reconciliation by cloid stays 100% consistent with the wire adapter.
        let mut stale_rows: Vec<(String, String)> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT client_order_id, cloid FROM order_intents WHERE account_id = ?1",
            )?;
            let rows = stmt.query_map(params![account_id.as_str()], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (cid, existing_cloid) = row?;
                let canonical = derive_cloid_hex(ClientOrderId::from(cid.as_str()));
                if !existing_cloid.eq_ignore_ascii_case(&canonical) {
                    stale_rows.push((cid, canonical));
                }
            }
        }
        if !stale_rows.is_empty() {
            let mut update = tx.prepare(
                "UPDATE order_intents SET cloid = ?1 WHERE account_id = ?2 AND client_order_id = ?3",
            )?;
            for (cid, canonical) in stale_rows {
                update.execute(params![canonical, account_id.as_str(), cid])?;
            }
        }
        tx.commit()?;

        Ok(Self {
            path: path.to_path_buf(),
            account_id,
            conn: Arc::new(Mutex::new(conn)),
            write_count: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Returns the account identifier partitioning this database view.
    #[must_use]
    pub const fn account_id(&self) -> AccountId {
        self.account_id
    }

    /// Returns the total number of SQLite write operations executed through this handle.
    ///
    /// Used in automated tests to prove hot-path updates perform zero disk writes.
    #[must_use]
    pub fn write_count(&self) -> u64 {
        self.write_count.load(Ordering::Acquire)
    }

    /// Lists persisted pre-submission order intents for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn list_order_intents(&self) -> anyhow::Result<Vec<PersistedOrderIntent>> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only, client_id
             FROM order_intents
             WHERE account_id = ?1
             ORDER BY rowid ASC",
        )?;
        let rows = stmt.query_map(params![self.account_id.as_str()], |row| {
            let cid: String = row.get(0)?;
            let cloid: String = row.get(1)?;
            let inst: String = row.get(2)?;
            let side: String = row.get(3)?;
            let qty: String = row.get(4)?;
            let price: Option<String> = row.get(5)?;
            let order_type: String = row.get(6)?;
            let reduce_only: i64 = row.get(7)?;
            let client_id: Option<String> = row.get(8)?;
            Ok(PersistedOrderIntent {
                client_order_id: ClientOrderId::from(cid.as_str()),
                cloid,
                instrument_id: InstrumentId::from(inst.as_str()),
                side,
                qty,
                price,
                order_type,
                reduce_only: reduce_only != 0,
                account_id: self.account_id,
                client_id: client_id.map(|c| ClientId::from(c.as_str())),
            })
        })?;
        let mut intents = Vec::new();
        for row in rows {
            intents.push(row?);
        }
        Ok(intents)
    }

    /// Looks up a persisted pre-submission order intent by its 128-bit hex `cloid` (case-insensitive).
    ///
    /// Uses `idx_order_intents_account_cloid` for crash-recovery reconciliation.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn find_order_intent_by_cloid(
        &self,
        cloid: &str,
    ) -> anyhow::Result<Option<PersistedOrderIntent>> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.query_row(
            "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only, client_id
             FROM order_intents
             WHERE account_id = ?1 AND cloid = ?2 COLLATE NOCASE",
            params![self.account_id.as_str(), cloid],
            |row| {
                let cid: String = row.get(0)?;
                let cloid: String = row.get(1)?;
                let inst: String = row.get(2)?;
                let side: String = row.get(3)?;
                let qty: String = row.get(4)?;
                let price: Option<String> = row.get(5)?;
                let order_type: String = row.get(6)?;
                let reduce_only: i64 = row.get(7)?;
                let client_id: Option<String> = row.get(8)?;
                Ok(PersistedOrderIntent {
                    client_order_id: ClientOrderId::from(cid.as_str()),
                    cloid,
                    instrument_id: InstrumentId::from(inst.as_str()),
                    side,
                    qty,
                    price,
                    order_type,
                    reduce_only: reduce_only != 0,
                    account_id: self.account_id,
                    client_id: client_id.map(|c| ClientId::from(c.as_str())),
                })
            },
        )
        .optional()
        .map_err(anyhow::Error::from)
    }

    /// Loads persisted risk limits and pause flag for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite read or decimal parsing fails.
    pub fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        let row: Option<(Option<String>, Option<String>, i64)> = conn
            .query_row(
                "SELECT max_order_notional, max_market_exposure, paused
                 FROM account_risk_settings
                 WHERE account_id = ?1",
                params![self.account_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        match row {
            Some((max_order, max_market, paused)) => Ok(AccountRiskSettings {
                paused: paused != 0,
                max_order_notional: max_order
                    .as_deref()
                    .map(Decimal::from_str_exact)
                    .transpose()?,
                max_market_exposure: max_market
                    .as_deref()
                    .map(Decimal::from_str_exact)
                    .transpose()?,
            }),
            None => Ok(AccountRiskSettings::default()),
        }
    }

    /// Updates persisted `max_order_notional` and/or `max_market_exposure` for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn configure_risk_limits(
        &self,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<AccountRiskSettings> {
        let mut current = self.load_risk_settings()?;
        if let Some(limit) = max_order_notional {
            current.max_order_notional = Some(limit);
        }
        if let Some(limit) = max_market_exposure {
            current.max_market_exposure = Some(limit);
        }
        self.save_risk_settings(&current)?;
        Ok(current)
    }

    /// Clears stored notional limits while preserving the `paused` flag.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings> {
        let mut current = self.load_risk_settings()?;
        current.max_order_notional = None;
        current.max_market_exposure = None;
        self.save_risk_settings(&current)?;
        Ok(current)
    }

    /// Persists the `paused` flag (`halt` / `resume`) for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings> {
        let mut current = self.load_risk_settings()?;
        current.paused = paused;
        self.save_risk_settings(&current)?;
        Ok(current)
    }

    fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.execute(
            "INSERT INTO account_risk_settings (account_id, max_order_notional, max_market_exposure, paused)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(account_id) DO UPDATE SET
                max_order_notional = excluded.max_order_notional,
                max_market_exposure = excluded.max_market_exposure,
                paused = excluded.paused",
            params![
                self.account_id.as_str(),
                settings.max_order_notional.map(|d| d.normalize().to_string()),
                settings.max_market_exposure.map(|d| d.normalize().to_string()),
                i64::from(settings.paused),
            ],
        )?;
        self.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Records a pre-submission native venue action (e.g. TWAP) for crash recovery.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite insert fails.
    pub fn record_native_attempt(
        &self,
        instrument_id: InstrumentId,
        intent: &str,
    ) -> anyhow::Result<i64> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.execute(
            "INSERT INTO native_order_attempts (account_id, instrument_id, intent)
             VALUES (?1, ?2, ?3)",
            params![self.account_id.as_str(), instrument_id.to_string(), intent],
        )?;
        self.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(conn.last_insert_rowid())
    }

    /// Resolves a native order attempt with its confirmed venue order/TWAP ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite update fails.
    pub fn resolve_native_accepted(&self, sequence: i64, venue_order_id: &str) -> anyhow::Result<()> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.execute(
            "UPDATE native_order_attempts
             SET venue_order_id = ?1
             WHERE sequence = ?2 AND account_id = ?3",
            params![venue_order_id, sequence, self.account_id.as_str()],
        )?;
        self.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Resolves a native order attempt as rejected (or terminal/deleted).
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite update fails.
    pub fn resolve_native_rejected(&self, sequence: i64, reason: &str) -> anyhow::Result<()> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.execute(
            "UPDATE native_order_attempts
             SET rejection = ?1
             WHERE sequence = ?2 AND account_id = ?3",
            params![reason, sequence, self.account_id.as_str()],
        )?;
        self.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Returns native attempts that have neither a confirmed `venue_order_id` nor a `rejection`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn pending_native_attempts(&self) -> anyhow::Result<Vec<NativeOrderAttempt>> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT sequence, account_id, instrument_id, intent, venue_order_id, rejection
             FROM native_order_attempts
             WHERE account_id = ?1 AND venue_order_id IS NULL AND rejection IS NULL
             ORDER BY sequence ASC",
        )?;
        let rows = stmt.query_map(params![self.account_id.as_str()], |row| {
            Ok(NativeOrderAttempt {
                sequence: row.get(0)?,
                account_id: row.get(1)?,
                instrument_id: row.get(2)?,
                intent: row.get(3)?,
                venue_order_id: row.get(4)?,
                rejection: row.get(5)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Deletes a single persisted order intent by client order ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite delete fails.
    pub fn remove_order_intent(&self, client_order_id: &ClientOrderId) -> anyhow::Result<()> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.execute(
            "DELETE FROM order_intents WHERE account_id = ?1 AND client_order_id = ?2",
            params![self.account_id.as_str(), client_order_id.as_str()],
        )?;
        self.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn load_orders_sync(&self) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT client_order_id, order_json FROM order_intents WHERE account_id = ?1",
        )?;
        let rows = stmt.query_map(params![self.account_id.as_str()], |row| {
            let cid: String = row.get(0)?;
            let json: String = row.get(1)?;
            Ok((cid, json))
        })?;
        let mut map = AHashMap::new();
        for row in rows {
            let (cid, json) = row?;
            let mut order: OrderAny = serde_json::from_str(&json)?;
            // Pre-submission intents are persisted once in `Initialized` state (zero hot-path
            // disk writes on `update_order`). On restart reload, hydrate `Initialized -> Submitted`
            // with this account's `AccountId` so Nautilus startup reconciliation can transition the
            // order to `Accepted` / `Filled` / `Canceled` / `Rejected` via `cloid` matching.
            if order.status() == nautilus_model::enums::OrderStatus::Initialized {
                let submitted = nautilus_model::events::OrderSubmitted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    order.instrument_id(),
                    order.client_order_id(),
                    self.account_id,
                    UUID4::new(),
                    order.init_event().ts_event,
                    order.ts_last(),
                );
                let _ = order.apply(OrderEventAny::Submitted(submitted));
            }
            map.insert(ClientOrderId::from(cid.as_str()), order);
        }
        Ok(map)
    }
}

/// Deterministic 128-bit hex CLOID derived from a `ClientOrderId`, delegating to the
/// canonical venue derivation (`Cloid::from_client_order_id`).
#[must_use]
pub fn deterministic_cloid_hex(client_order_id: ClientOrderId) -> String {
    derive_cloid_hex(client_order_id)
}

#[async_trait]
impl CacheDatabaseAdapter for VeloIntentDatabase {
    fn close(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn flush(&mut self) -> anyhow::Result<()> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.execute(
            "DELETE FROM order_intents WHERE account_id = ?1",
            params![self.account_id.as_str()],
        )?;
        self.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    async fn load_all(&self) -> anyhow::Result<CacheMap> {
        Ok(CacheMap {
            orders: self.load_orders_sync()?,
            ..CacheMap::default()
        })
    }

    fn load(&self) -> anyhow::Result<AHashMap<String, Bytes>> {
        Ok(AHashMap::new())
    }

    async fn load_currencies(&self) -> anyhow::Result<AHashMap<Ustr, Currency>> {
        Ok(AHashMap::new())
    }

    async fn load_instruments(&self) -> anyhow::Result<AHashMap<InstrumentId, InstrumentAny>> {
        Ok(AHashMap::new())
    }

    async fn load_instrument_closes(
        &self,
    ) -> anyhow::Result<AHashMap<InstrumentId, InstrumentClose>> {
        Ok(AHashMap::new())
    }

    async fn load_synthetics(
        &self,
    ) -> anyhow::Result<AHashMap<InstrumentId, SyntheticInstrument>> {
        Ok(AHashMap::new())
    }

    async fn load_accounts(&self) -> anyhow::Result<AHashMap<AccountId, AccountAny>> {
        Ok(AHashMap::new())
    }

    async fn load_orders(&self) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
        self.load_orders_sync()
    }

    async fn load_positions(&self) -> anyhow::Result<AHashMap<PositionId, Position>> {
        Ok(AHashMap::new())
    }

    fn load_index_order_position(&self) -> anyhow::Result<AHashMap<ClientOrderId, PositionId>> {
        Ok(AHashMap::new())
    }

    fn load_index_order_client(&self) -> anyhow::Result<AHashMap<ClientOrderId, ClientId>> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT client_order_id, client_id FROM order_intents
             WHERE account_id = ?1 AND client_id IS NOT NULL",
        )?;
        let rows = stmt.query_map(params![self.account_id.as_str()], |row| {
            let cid: String = row.get(0)?;
            let client_id: String = row.get(1)?;
            Ok((
                ClientOrderId::from(cid.as_str()),
                ClientId::from(client_id.as_str()),
            ))
        })?;
        let mut map = AHashMap::new();
        for row in rows {
            let (cid, client_id) = row?;
            map.insert(cid, client_id);
        }
        Ok(map)
    }

    async fn load_currency(&self, _code: &Ustr) -> anyhow::Result<Option<Currency>> {
        Ok(None)
    }

    async fn load_instrument(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<InstrumentAny>> {
        Ok(None)
    }

    async fn load_synthetic(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<SyntheticInstrument>> {
        Ok(None)
    }

    fn load_instrument_sync(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<InstrumentAny>> {
        Ok(None)
    }

    fn load_synthetic_sync(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<SyntheticInstrument>> {
        Ok(None)
    }

    async fn load_account(&self, _account_id: &AccountId) -> anyhow::Result<Option<AccountAny>> {
        Ok(None)
    }

    async fn load_order(
        &self,
        client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderAny>> {
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        let json: Option<String> = conn
            .query_row(
                "SELECT order_json FROM order_intents
                 WHERE account_id = ?1 AND client_order_id = ?2",
                params![self.account_id.as_str(), client_order_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        json.map(|raw| serde_json::from_str(&raw).map_err(anyhow::Error::from))
            .transpose()
    }

    async fn load_position(&self, _position_id: &PositionId) -> anyhow::Result<Option<Position>> {
        Ok(None)
    }

    fn load_actor(&self, _actor_id: &ActorId) -> anyhow::Result<AHashMap<String, Bytes>> {
        Ok(AHashMap::new())
    }

    fn load_strategy(&self, _strategy_id: &StrategyId) -> anyhow::Result<AHashMap<String, Bytes>> {
        Ok(AHashMap::new())
    }

    fn load_signals(&self, _name: &str) -> anyhow::Result<Vec<nautilus_common::signal::Signal>> {
        Ok(Vec::new())
    }

    fn load_custom_data(&self, _data_type: &DataType) -> anyhow::Result<Vec<CustomData>> {
        Ok(Vec::new())
    }

    fn load_order_snapshot(
        &self,
        _client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderSnapshot>> {
        Ok(None)
    }

    fn load_position_snapshot(
        &self,
        _position_id: &PositionId,
    ) -> anyhow::Result<Option<PositionSnapshot>> {
        Ok(None)
    }

    fn load_quotes(&self, _instrument_id: &InstrumentId) -> anyhow::Result<Vec<QuoteTick>> {
        Ok(Vec::new())
    }

    fn load_trades(&self, _instrument_id: &InstrumentId) -> anyhow::Result<Vec<TradeTick>> {
        Ok(Vec::new())
    }

    fn load_funding_rates(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Vec<FundingRateUpdate>> {
        Ok(Vec::new())
    }

    fn load_bars(&self, _instrument_id: &InstrumentId) -> anyhow::Result<Vec<Bar>> {
        Ok(Vec::new())
    }

    // --- Only add_order and delete_order persist to SQLite; everything else is hot-path No-op ---

    fn add_order(&self, order: &OrderAny, client_id: Option<ClientId>) -> anyhow::Result<()> {
        let client_order_id = order.client_order_id();
        let cloid = deterministic_cloid_hex(client_order_id);
        let price = order
            .price()
            .or_else(|| order.trigger_price())
            .map(|p| p.to_string());
        let order_json = serde_json::to_string(order)?;
        let conn = self.conn.lock().expect("intent_db lock poisoned");
        conn.execute(
            "INSERT OR REPLACE INTO order_intents (
                account_id, client_order_id, cloid, instrument_id, side, qty, price,
                order_type, reduce_only, client_id, order_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                self.account_id.as_str(),
                client_order_id.as_str(),
                cloid,
                order.instrument_id().to_string(),
                order.order_side().to_string(),
                order.quantity().to_string(),
                price,
                order.order_type().to_string(),
                i64::from(order.is_reduce_only()),
                client_id.map(|id| id.to_string()),
                order_json,
            ],
        )?;
        self.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn delete_order(&self, client_order_id: &ClientOrderId) -> anyhow::Result<()> {
        self.remove_order_intent(client_order_id)
    }

    // --- Hot-path zero disk write No-ops ---

    fn add(&self, _key: String, _value: Bytes) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_currency(&self, _currency: &Currency) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_instrument(&self, _instrument: &InstrumentAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_instrument_close(&self, _close: &InstrumentClose) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_synthetic(&self, _synthetic: &SyntheticInstrument) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_account(&self, _account: &AccountAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_order_snapshot(&self, _snapshot: &OrderSnapshot) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_position(&self, _position: &Position) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_position_snapshot(&self, _snapshot: &PositionSnapshot) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_order_book(&self, _order_book: &OrderBook) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_signal(&self, _signal: &nautilus_common::signal::Signal) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_custom_data(&self, _data: &CustomData) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_quote(&self, _quote: &QuoteTick) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_trade(&self, _trade: &TradeTick) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_funding_rate(&self, _funding_rate: &FundingRateUpdate) -> anyhow::Result<()> {
        Ok(())
    }

    fn add_bar(&self, _bar: &Bar) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_actor(&self, _actor_id: &ActorId) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_strategy(&self, _component_id: &StrategyId) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_position(&self, _position_id: &PositionId) -> anyhow::Result<()> {
        Ok(())
    }

    fn delete_account_event(&self, _account_id: &AccountId, _event_id: &str) -> anyhow::Result<()> {
        Ok(())
    }

    fn index_venue_order_id(
        &self,
        _client_order_id: ClientOrderId,
        _venue_order_id: VenueOrderId,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn index_order_position(
        &self,
        _client_order_id: ClientOrderId,
        _position_id: PositionId,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn index_order_clients(&self, _claims: &[(ClientOrderId, ClientId)]) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_actor(
        &self,
        _actor_id: &ActorId,
        _state: &AHashMap<String, Bytes>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_strategy(
        &self,
        _strategy_id: &StrategyId,
        _state: &AHashMap<String, Bytes>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_account(&self, _account: &AccountAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_order(&self, _order_event: &OrderEventAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_order_from_state(&self, _order: &OrderAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn update_position(&self, _position: &Position) -> anyhow::Result<()> {
        Ok(())
    }

    fn snapshot_order_state(&self, _order: &OrderAny) -> anyhow::Result<()> {
        Ok(())
    }

    fn snapshot_position_state(
        &self,
        _position: &Position,
        _ts_snapshot: UnixNanos,
        _unrealized_pnl: Option<Money>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn heartbeat(&self, _timestamp: UnixNanos) -> anyhow::Result<()> {
        Ok(())
    }
}

/// [`CacheDatabaseFactory`] injecting a shared [`VeloIntentDatabase`] into `LiveNode::prepare_cache()`.
#[derive(Clone, Debug)]
pub struct VeloIntentDatabaseFactory {
    db: VeloIntentDatabase,
}

impl VeloIntentDatabaseFactory {
    #[must_use]
    pub const fn new(db: VeloIntentDatabase) -> Self {
        Self { db }
    }
}

#[async_trait]
impl CacheDatabaseFactory for VeloIntentDatabaseFactory {
    async fn create(
        &self,
        _trader_id: TraderId,
        _instance_id: UUID4,
        _config: CacheConfig,
    ) -> anyhow::Result<Box<dyn CacheDatabaseAdapter>> {
        Ok(Box::new(self.db.clone()))
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{OrderSide, TimeInForce},
        orders::LimitOrder,
        types::{Price, Quantity},
    };
    use tempfile::TempDir;

    use super::*;

    fn sample_limit_order(cid: &str) -> OrderAny {
        OrderAny::Limit(LimitOrder::new(
            TraderId::from("TRADER-TEST"),
            StrategyId::from("STRAT-TEST"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            ClientOrderId::from(cid),
            OrderSide::Buy,
            Quantity::from("0.1000"),
            Price::from("50000.0"),
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
        ))
    }

    #[test]
    fn cloid_matches_canonical_hyperliquid_derivation_and_lookup_by_cloid() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("cloid.sqlite3");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

        let cid = ClientOrderId::from("VELO-LMT-CLOID-MATCH-1");
        let expected_cloid = velo_venues::Cloid::from_client_order_id(cid).to_hex();
        let order = sample_limit_order(cid.as_str());

        db.add_order(&order, None).unwrap();

        let intents = db.list_order_intents().unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].client_order_id, cid);
        assert_eq!(intents[0].cloid, expected_cloid);

        let by_cloid = db
            .find_order_intent_by_cloid(&expected_cloid.to_ascii_uppercase())
            .unwrap()
            .expect("intent should be indexed by cloid");
        assert_eq!(by_cloid.client_order_id, cid);
        assert_eq!(by_cloid.cloid, expected_cloid);
    }

    #[test]
    fn legacy_non_canonical_cloid_rows_are_backfilled_on_reopen() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("legacy-cloid.sqlite3");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

        let cid = ClientOrderId::from("VELO-LMT-LEGACY-1");
        let expected_cloid = velo_venues::Cloid::from_client_order_id(cid).to_hex();
        let order = sample_limit_order(cid.as_str());
        db.add_order(&order, None).unwrap();
        drop(db);

        // Simulate a legacy row whose cloid was derived with a different hash (e.g. SHA-256).
        let legacy_cloid = "0xdeadbeefdeadbeefdeadbeefdeadbeef";
        assert_ne!(legacy_cloid, expected_cloid);
        {
            let raw = Connection::open(&db_path).unwrap();
            raw.execute(
                "UPDATE order_intents SET cloid = ?1 WHERE account_id = ?2 AND client_order_id = ?3",
                params![legacy_cloid, account_id.as_str(), cid.as_str()],
            )
            .unwrap();
        }

        let reopened = VeloIntentDatabase::open(&db_path, account_id).unwrap();
        let intents = reopened.list_order_intents().unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].cloid, expected_cloid);
        assert!(reopened.find_order_intent_by_cloid(&expected_cloid).unwrap().is_some());
    }
}
