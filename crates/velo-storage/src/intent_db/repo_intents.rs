use std::sync::{atomic::Ordering, mpsc};

use ahash::AHashMap;
use async_trait::async_trait;
use bytes::Bytes;
use nautilus_common::cache::database::{CacheDatabaseAdapter, CacheMap};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    accounts::AccountAny,
    data::{Bar, CustomData, DataType, FundingRateUpdate, InstrumentClose, QuoteTick, TradeTick},
    enums::OrderStatus,
    events::{OrderEventAny, OrderSnapshot, OrderSubmitted, position::snapshot::PositionSnapshot},
    identifiers::{
        AccountId, ActorId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId,
        VenueOrderId,
    },
    instruments::{InstrumentAny, SyntheticInstrument},
    orderbook::OrderBook,
    orders::{Order, OrderAny},
    position::Position,
    types::{Currency, Money},
};
use rusqlite::{Connection, OptionalExtension, params};
use rust_decimal::Decimal;
use ustr::Ustr;
use velo_venues::derive_cloid_hex;

use super::{IntentDbError, VeloIntentDatabase, writer::DbCommand};

pub use velo_engine_core::{AccountRiskSettings, RiskLimitUpdate};

/// Persisted native venue extension attempt (`native_order_attempts`), e.g. native TWAP.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeOrderAttempt {
    pub sequence: i64,
    pub account_id: String,
    pub instrument_id: String,
    pub intent: String,
    pub venue_order_id: Option<String>,
    pub rejection: Option<String>,
    pub created_at_ms: Option<u64>,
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

impl VeloIntentDatabase {
    /// Lists persisted pre-submission order intents for this account (flushing prior writes first).
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn list_order_intents(&self) -> anyhow::Result<Vec<PersistedOrderIntent>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ListOrderIntents { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Reads the latest committed `order_intents` snapshot via a non-blocking SQLite WAL read-only
    /// connection so status inspection never stalls behind a lock-blocked FIFO writer.
    ///
    /// Falls back to [`Self::list_order_intents`] for `:memory:` databases.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn list_order_intents_readonly(&self) -> anyhow::Result<Vec<PersistedOrderIntent>> {
        match self.open_readonly_snapshot_conn()? {
            Some(conn) => query_order_intents(&conn, self.inner.account_id),
            None => self.list_order_intents(),
        }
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
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::FindOrderIntentByCloid {
            cloid: cloid.to_owned(),
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Loads persisted risk limits and pause flag for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite read or decimal parsing fails.
    pub fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadRiskSettings { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Atomically updates persisted risk limits and price-guard overrides for this account inside
    /// the FIFO writer thread without touching `paused` on conflict.
    ///
    /// # Errors
    ///
    /// Returns an error if validating or persisting the settings fails.
    pub fn configure_risk_limits(
        &self,
        update: RiskLimitUpdate,
    ) -> anyhow::Result<AccountRiskSettings> {
        AccountRiskSettings {
            paused: false,
            max_order_notional: update.max_order_notional,
            max_market_exposure: update.max_market_exposure,
            max_account_exposure: update.max_account_exposure,
            max_adverse_price_bps: update.max_adverse_price_bps,
            max_spread_bps: update.max_spread_bps,
        }
        .validate()
        .map_err(anyhow::Error::msg)?;
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ConfigureRiskLimits { seq, update, reply })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Durably persists a complete validated [`AccountRiskSettings`] snapshot for this account.
    ///
    /// # Errors
    ///
    /// Returns an error if validation fails or the SQLite write fails.
    pub fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()> {
        settings.validate().map_err(anyhow::Error::msg)?;
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::SaveRiskSettings {
            seq,
            settings: settings.clone(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Atomically clears stored notional and exposure limits inside the FIFO writer thread while
    /// preserving `paused` and price-guard overrides on conflict.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings> {
        self.clear_risk_limits_with_price_guard(None, None)
    }

    /// Atomically clears stored notional and exposure limits AND applies optional opening
    /// price-guard bps overrides inside a single FIFO SQLite transaction without touching `paused`.
    ///
    /// # Errors
    ///
    /// Returns an error if validation or the SQLite transaction fails (rolling back all changes).
    pub fn clear_risk_limits_with_price_guard(
        &self,
        max_adverse_price_bps: Option<u32>,
        max_spread_bps: Option<u32>,
    ) -> anyhow::Result<AccountRiskSettings> {
        AccountRiskSettings {
            max_adverse_price_bps,
            max_spread_bps,
            ..AccountRiskSettings::default()
        }
        .validate()
        .map_err(anyhow::Error::msg)?;
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ClearRiskLimits {
            seq,
            max_adverse_price_bps,
            max_spread_bps,
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Enqueues an atomic `paused` update (`halt` / `resume`) on the FIFO writer thread without
    /// blocking the caller, returning a one-shot receiver that resolves to `(updated_settings,
    /// commit_seq)` in strict FIFO commit order.
    ///
    /// # Errors
    ///
    /// Returns an error if the writer channel has shut down.
    pub fn enqueue_set_risk_paused_with_seq(
        &self,
        paused: bool,
    ) -> anyhow::Result<mpsc::Receiver<anyhow::Result<(AccountRiskSettings, u64)>>> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::SetRiskPaused { seq, paused, reply })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(rx)
    }

    /// Atomically persists the `paused` flag (`halt` / `resume`) inside the FIFO writer thread
    /// without touching limit columns on conflict, returning both updated settings and the
    /// strictly monotonic FIFO commit sequence.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn set_risk_paused_with_seq(
        &self,
        paused: bool,
    ) -> anyhow::Result<(AccountRiskSettings, u64)> {
        let rx = self.enqueue_set_risk_paused_with_seq(paused)?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Atomically persists the `paused` flag (`halt` / `resume`) inside the FIFO writer thread
    /// without touching limit columns on conflict.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite write fails.
    pub fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings> {
        self.set_risk_paused_with_seq(paused)
            .map(|(settings, _)| settings)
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
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::RecordNativeAttempt {
            seq,
            instrument_id,
            intent: intent.to_owned(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Resolves a native order attempt with its confirmed venue order/TWAP ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite update fails.
    pub fn resolve_native_accepted(
        &self,
        sequence: i64,
        venue_order_id: &str,
    ) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ResolveNativeAccepted {
            seq,
            sequence,
            venue_order_id: venue_order_id.to_owned(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Resolves a native order attempt as rejected (or terminal/deleted).
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite update fails.
    pub fn resolve_native_rejected(&self, sequence: i64, reason: &str) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::ResolveNativeRejected {
            seq,
            sequence,
            reason: reason.to_owned(),
            reply,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Returns native attempts that have neither a confirmed `venue_order_id` nor a `rejection`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn pending_native_attempts(&self) -> anyhow::Result<Vec<NativeOrderAttempt>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::PendingNativeAttempts { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }

    /// Non-blocking WAL read-only snapshot variant of [`Self::pending_native_attempts`].
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn pending_native_attempts_readonly(&self) -> anyhow::Result<Vec<NativeOrderAttempt>> {
        match self.open_readonly_snapshot_conn()? {
            Some(conn) => query_pending_native_attempts(&conn, self.inner.account_id),
            None => self.pending_native_attempts(),
        }
    }

    /// Returns all previously confirmed `venue_order_id`s from `native_order_attempts` so
    /// unknown-receipt TWAP correlation never falsely matches an already-claimed TWAP.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQLite query fails.
    pub fn known_native_venue_order_ids(
        &self,
    ) -> anyhow::Result<std::collections::HashSet<String>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::KnownNativeVenueOrderIds { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }
    /// Enqueues non-blocking deletion of a single persisted order intent by client order ID.
    ///
    /// Strictly ordered FIFO behind any preceding `add_order` for the same order.
    ///
    /// # Errors
    ///
    /// Returns an error if the background writer channel is closed.
    pub fn remove_order_intent(&self, client_order_id: &ClientOrderId) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        self.send_cmd(DbCommand::DeleteOrder {
            seq,
            client_order_id: *client_order_id,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Executes a single-row FIFO-ordered `DELETE FROM order_intents` transaction on the writer
    /// thread and returns THAT transaction's direct SQLite commit acknowledgement (`Ok(true)` if a
    /// row was deleted, `Ok(false)` if already absent).
    ///
    /// Unlike `remove_order_intent` + `flush_writes`, this never relies on the writer's shared
    /// `pending_async_error` slot, so concurrent `flush_writes()` barriers can never steal or mask
    /// this row's commit failure.
    ///
    /// # Errors
    ///
    /// Returns [`IntentDbError::WriterStopped`] if the writer stopped or [`IntentDbError::Sqlite`]
    /// if the SQLite delete transaction failed.
    pub fn remove_order_intent_committed(
        &self,
        client_order_id: &ClientOrderId,
    ) -> Result<bool, IntentDbError> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::DeleteOrderCommitted {
            seq,
            client_order_id: *client_order_id,
            reply,
        })
        .map_err(|_| IntentDbError::WriterStopped {
            context: "remove_order_intent_committed",
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        let res = rx.recv().map_err(|_| IntentDbError::WriterStopped {
            context: "remove_order_intent_committed",
        })?;
        res.map_err(|source| IntentDbError::Sqlite {
            context: format!("failed to delete order_intent {client_order_id}"),
            source,
        })
    }

    fn load_orders_sync(&self) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadOrders { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
    }
}

/// Deterministic 128-bit hex CLOID derived from a `ClientOrderId`, delegating to the
/// canonical venue derivation (`Cloid::from_client_order_id`).
#[must_use]
pub fn deterministic_cloid_hex(client_order_id: ClientOrderId) -> String {
    derive_cloid_hex(client_order_id)
}

pub(super) fn insert_order_intent_row(
    insert_stmt: &mut rusqlite::CachedStatement<'_>,
    account_id: AccountId,
    order: &OrderAny,
    client_id: Option<ClientId>,
) -> anyhow::Result<()> {
    let client_order_id = order.client_order_id();
    let cloid = deterministic_cloid_hex(client_order_id);
    let price = order
        .price()
        .or_else(|| order.trigger_price())
        .map(|p| p.to_string());
    let order_json = serde_json::to_string(order)?;
    insert_stmt.execute(params![
        account_id.as_str(),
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
    ])?;
    Ok(())
}

pub(super) fn query_order_intents(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Vec<PersistedOrderIntent>> {
    let mut stmt = conn.prepare_cached(
        "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only, client_id
         FROM order_intents
         WHERE account_id = ?1
         ORDER BY rowid ASC",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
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
            account_id,
            client_id: client_id.map(|c| ClientId::from(c.as_str())),
        })
    })?;
    let mut intents = Vec::new();
    for row in rows {
        intents.push(row?);
    }
    Ok(intents)
}

pub(super) fn query_order_intent_by_cloid(
    conn: &Connection,
    account_id: AccountId,
    cloid: &str,
) -> anyhow::Result<Option<PersistedOrderIntent>> {
    conn.query_row(
        "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only, client_id
         FROM order_intents
         WHERE account_id = ?1 AND cloid = ?2 COLLATE NOCASE",
        params![account_id.as_str(), cloid],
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
                account_id,
                client_id: client_id.map(|c| ClientId::from(c.as_str())),
            })
        },
    )
    .optional()
    .map_err(anyhow::Error::from)
}

fn hydrate_reloaded_order(mut order: OrderAny, account_id: AccountId) -> OrderAny {
    // Pre-submission intents are persisted once in `Initialized` state (zero hot-path
    // disk writes on `update_order`). On restart reload, hydrate `Initialized -> Submitted`
    // with this account's `AccountId` so Nautilus startup reconciliation can transition the
    // order to `Accepted` / `Filled` / `Canceled` / `Rejected` via `cloid` matching.
    if order.status() == OrderStatus::Initialized {
        let submitted = OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            account_id,
            UUID4::new(),
            order.init_event().ts_event,
            order.ts_last(),
        );
        let _ = order.apply(OrderEventAny::Submitted(submitted));
    }
    order
}

pub(super) fn query_load_orders(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
    let mut stmt = conn.prepare_cached(
        "SELECT client_order_id, order_json FROM order_intents WHERE account_id = ?1",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
        let cid: String = row.get(0)?;
        let json: String = row.get(1)?;
        Ok((cid, json))
    })?;
    let mut map = AHashMap::new();
    for row in rows {
        let (cid, json) = row?;
        let order: OrderAny = serde_json::from_str(&json)?;
        let order = hydrate_reloaded_order(order, account_id);
        map.insert(ClientOrderId::from(cid.as_str()), order);
    }
    Ok(map)
}

pub(super) fn query_load_order(
    conn: &Connection,
    account_id: AccountId,
    client_order_id: &ClientOrderId,
) -> anyhow::Result<Option<OrderAny>> {
    let json: Option<String> = conn
        .query_row(
            "SELECT order_json FROM order_intents
             WHERE account_id = ?1 AND client_order_id = ?2",
            params![account_id.as_str(), client_order_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    json.map(|raw| {
        serde_json::from_str::<OrderAny>(&raw)
            .map(|order| hydrate_reloaded_order(order, account_id))
            .map_err(anyhow::Error::from)
    })
    .transpose()
}

pub(super) fn query_load_index_order_client(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<AHashMap<ClientOrderId, ClientId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT client_order_id, client_id FROM order_intents
         WHERE account_id = ?1 AND client_id IS NOT NULL",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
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

fn parse_persisted_positive_decimal(
    raw: Option<String>,
    column: &str,
) -> anyhow::Result<Option<Decimal>> {
    match raw {
        None => Ok(None),
        Some(text) => velo_command::protocol::parse_risk_decimal(&text)
            .map(Some)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "invalid persisted {column} value {text:?}: expected positive exact decimal (fail-closed)"
                )
            }),
    }
}

pub(super) fn query_load_risk_settings(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<AccountRiskSettings> {
    type RawRiskRow = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        i64,
    );
    let row: Option<RawRiskRow> = conn
        .query_row(
            "SELECT max_order_notional, max_market_exposure, max_account_exposure,
                    max_adverse_price_bps, max_spread_bps, paused
             FROM account_risk_settings
             WHERE account_id = ?1",
            params![account_id.as_str()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    match row {
        Some((max_order, max_market, max_account, max_adverse_bps, max_spread_bps, paused)) => {
            if paused != 0 && paused != 1 {
                anyhow::bail!("invalid persisted account_risk_settings.paused value {paused}");
            }
            let max_order_notional = parse_persisted_positive_decimal(
                max_order,
                "account_risk_settings.max_order_notional",
            )?;
            let max_market_exposure = parse_persisted_positive_decimal(
                max_market,
                "account_risk_settings.max_market_exposure",
            )?;
            let max_account_exposure = parse_persisted_positive_decimal(
                max_account,
                "account_risk_settings.max_account_exposure",
            )?;
            let max_adverse_price_bps = max_adverse_bps
                .map(|raw| {
                    velo_command::protocol::parse_adverse_price_bps(&raw).map_err(|e| {
                        anyhow::anyhow!("invalid persisted max_adverse_price_bps: {e}")
                    })
                })
                .transpose()?;
            let max_spread_bps = max_spread_bps
                .map(|raw| {
                    velo_command::protocol::parse_spread_bps(&raw)
                        .map_err(|e| anyhow::anyhow!("invalid persisted max_spread_bps: {e}"))
                })
                .transpose()?;
            let settings = AccountRiskSettings {
                paused: paused != 0,
                max_order_notional,
                max_market_exposure,
                max_account_exposure,
                max_adverse_price_bps,
                max_spread_bps,
            };
            settings.validate().map_err(anyhow::Error::msg)?;
            Ok(settings)
        }
        None => Ok(AccountRiskSettings::default()),
    }
}

pub(super) fn query_pending_native_attempts(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<Vec<NativeOrderAttempt>> {
    let mut stmt = conn.prepare_cached(
        "SELECT sequence, account_id, instrument_id, intent, venue_order_id, rejection, created_at_ms
         FROM native_order_attempts
         WHERE account_id = ?1 AND venue_order_id IS NULL AND rejection IS NULL
         ORDER BY sequence ASC",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| {
        let created_at_ms: Option<i64> = row.get(6)?;
        Ok(NativeOrderAttempt {
            sequence: row.get(0)?,
            account_id: row.get(1)?,
            instrument_id: row.get(2)?,
            intent: row.get(3)?,
            venue_order_id: row.get(4)?,
            rejection: row.get(5)?,
            created_at_ms: created_at_ms.and_then(|v| u64::try_from(v).ok()),
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

pub(super) fn query_known_native_venue_order_ids(
    conn: &Connection,
    account_id: AccountId,
) -> anyhow::Result<std::collections::HashSet<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT venue_order_id
         FROM native_order_attempts
         WHERE account_id = ?1 AND venue_order_id IS NOT NULL",
    )?;
    let rows = stmt.query_map(params![account_id.as_str()], |row| row.get::<_, String>(0))?;
    let mut out = std::collections::HashSet::new();
    for row in rows {
        out.insert(row?);
    }
    Ok(out)
}

fn is_velo_pre_submission_intent(order: &OrderAny) -> bool {
    if order.is_closed() || order.init_event().reconciliation {
        return false;
    }
    if order.tags().is_some_and(|tags| {
        tags.iter()
            .any(|t| t.as_str().eq_ignore_ascii_case("RECONCILIATION"))
    }) {
        return false;
    }
    if order.strategy_id().as_str() == "EXTERNAL" {
        return false;
    }
    if order.status() != OrderStatus::Initialized || order.venue_order_id().is_some() {
        return false;
    }
    let cid = order.client_order_id();
    let s = cid.as_str();
    s.starts_with("VELO-") || s.starts_with("O-")
}

#[async_trait]
impl CacheDatabaseAdapter for VeloIntentDatabase {
    fn close(&mut self) -> anyhow::Result<()> {
        self.checkpoint_passive()
    }

    fn flush(&mut self) -> anyhow::Result<()> {
        let seq = self.inner.fence.allocate_seq();
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::FlushAllIntents { seq, reply })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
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

    async fn load_synthetics(&self) -> anyhow::Result<AHashMap<InstrumentId, SyntheticInstrument>> {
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
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadIndexOrderClient { reply })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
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
        let (reply, rx) = mpsc::sync_channel(1);
        self.send_cmd(DbCommand::LoadOrder {
            client_order_id: *client_order_id,
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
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

    // --- Only add_order and delete_order enqueue SQLite writes; everything else is hot-path No-op ---

    fn add_order(&self, order: &OrderAny, client_id: Option<ClientId>) -> anyhow::Result<()> {
        // Only persist genuine open pre-submission Velo/strategy intents (`Initialized`, not
        // closed, not `reconciliation = true`, no venue order ID yet, not `EXTERNAL` or
        // `RECONCILIATION`). Persisting external/reconciled/closed historical orders into
        // `order_intents` would leak phantom pending intents (`Unconfirmed Orders`) and prevent
        // Nautilus startup reconciliation from re-discovering external open orders across restarts.
        if !is_velo_pre_submission_intent(order) {
            return Ok(());
        }
        let seq = self.inner.fence.allocate_seq();
        self.inner
            .fence
            .record_order_seq(order.client_order_id(), seq);
        if let Some(list_id) = order.order_list_id() {
            let ready_batch = {
                let mut staged = self
                    .inner
                    .staged_lists
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = staged.get_mut(&list_id) {
                    slot.entries.push((seq, Box::new(order.clone()), client_id));
                    if slot.entries.len() >= slot.expected_len {
                        staged.remove(&list_id).map(|s| s.entries)
                    } else {
                        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
                        return Ok(());
                    }
                } else {
                    None
                }
            };
            if let Some(entries) = ready_batch {
                self.send_cmd(DbCommand::AddOrderList { entries })?;
                self.inner.write_count.fetch_add(1, Ordering::AcqRel);
                return Ok(());
            }
        }
        self.send_cmd(DbCommand::AddOrder {
            seq,
            order: Box::new(order.clone()),
            client_id,
        })?;
        self.inner.write_count.fetch_add(1, Ordering::AcqRel);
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
