//! Minimal persistence boundary traits keeping `velo-engine-core` decoupled from SQLite
//! (`velo-storage` / `rusqlite`).

use std::{any::Any, fmt};

use nautilus_model::identifiers::{ClientOrderId, OrderListId};
use rust_decimal::Decimal;

/// Persisted account-level risk limits, price-protection overrides, and pause flag
/// (`account_risk_settings`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountRiskSettings {
    pub paused: bool,
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
}

impl AccountRiskSettings {
    /// Returns the active adverse-direction price deviation limit in basis points
    /// (defaults to 500 bps / 5%).
    #[must_use]
    pub fn effective_max_adverse_price_bps(&self) -> u32 {
        self.max_adverse_price_bps
            .unwrap_or(velo_command::protocol::DEFAULT_MAX_ADVERSE_PRICE_BPS)
    }

    /// Returns the active abnormal wide-spread rejection threshold in basis points
    /// (defaults to 200 bps / 2%).
    #[must_use]
    pub fn effective_max_spread_bps(&self) -> u32 {
        self.max_spread_bps
            .unwrap_or(velo_command::protocol::DEFAULT_MAX_SPREAD_BPS)
    }

    /// Validates all configured risk limits fail-closed (never silently degrades invalid
    /// values to unlimited or disabled).
    ///
    /// # Errors
    ///
    /// Returns an error description if any limit or bps override is non-positive or out of range.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(limit) = self.max_order_notional
            && limit <= Decimal::ZERO
        {
            return Err(format!(
                "invalid max_order_notional ({limit}): must be strictly positive"
            ));
        }
        if let Some(limit) = self.max_market_exposure
            && limit <= Decimal::ZERO
        {
            return Err(format!(
                "invalid max_market_exposure ({limit}): must be strictly positive"
            ));
        }
        if let Some(limit) = self.max_account_exposure
            && limit <= Decimal::ZERO
        {
            return Err(format!(
                "invalid max_account_exposure ({limit}): must be strictly positive"
            ));
        }
        if let Some(bps) = self.max_adverse_price_bps
            && !(1..=velo_command::protocol::MAX_ADVERSE_PRICE_BPS_LIMIT).contains(&bps)
        {
            return Err(format!(
                "invalid max_adverse_price_bps ({bps}): must be in 1..={}",
                velo_command::protocol::MAX_ADVERSE_PRICE_BPS_LIMIT
            ));
        }
        if let Some(bps) = self.max_spread_bps
            && !(1..=velo_command::protocol::MAX_SPREAD_BPS_LIMIT).contains(&bps)
        {
            return Err(format!(
                "invalid max_spread_bps ({bps}): must be in 1..={}",
                velo_command::protocol::MAX_SPREAD_BPS_LIMIT
            ));
        }
        Ok(())
    }
}

/// Declarative patch applied to persisted [`AccountRiskSettings`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RiskLimitUpdate {
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
}

impl RiskLimitUpdate {
    /// Returns `true` if no limit or override field is set.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.max_order_notional.is_none()
            && self.max_market_exposure.is_none()
            && self.max_account_exposure.is_none()
            && self.max_adverse_price_bps.is_none()
            && self.max_spread_bps.is_none()
    }
}

/// Minimal startup latch status derived from the latest persisted emergency `nuke` task.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NukeStartupStatus {
    /// `true` when the latest persisted `nuke` task is actively in progress (`Latched`..=`Verifying`).
    pub in_progress: bool,
    /// `true` when startup must latch `paused = true` fail-closed.
    pub requires_startup_latch: bool,
}

/// Minimal persistence contract required by [`crate::risk_gate::RiskAdmissionGate`].
///
/// Implemented by `velo_storage::VeloIntentDatabase` for live (`testnet` / `mainnet`) accounts.
pub trait RiskStateStore: fmt::Debug + Send + Sync {
    /// Loads persisted account risk settings.
    ///
    /// # Errors
    ///
    /// Returns an error if reading or parsing persisted settings fails.
    fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings>;

    /// Durably persists a complete validated [`AccountRiskSettings`] snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if validating or persisting the settings fails.
    fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()>;

    /// Returns the persisted monotonic `owner_epoch` from storage metadata (pure in-memory read).
    fn owner_epoch(&self) -> u64;

    /// Returns `true` when storage was restored from backup and startup reconciliation has not
    /// yet cleared the latch (pure in-memory read).
    fn restored_requires_reconcile(&self) -> bool;

    /// Loads startup latch state from the latest persisted emergency `nuke` task, if any.
    ///
    /// # Errors
    ///
    /// Returns an error if the stored task row cannot be read or contains an invalid state.
    fn load_latest_nuke_startup_status(&self) -> anyhow::Result<Option<NukeStartupStatus>>;

    /// Durably updates `paused` in persisted risk settings and returns the updated settings.
    ///
    /// # Errors
    ///
    /// Returns an error if persisting the pause flag fails.
    fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings>;

    /// Durably updates `paused` in persisted risk settings and returns the updated settings
    /// alongside a strictly monotonic FIFO commit sequence (`0` if unsupported by a custom store).
    ///
    /// # Errors
    ///
    /// Returns an error if persisting the pause flag fails.
    fn set_risk_paused_with_seq(&self, paused: bool) -> anyhow::Result<(AccountRiskSettings, u64)> {
        self.set_risk_paused(paused).map(|settings| (settings, 0))
    }

    /// Enqueues a durable `paused` update immediately on the caller thread without blocking,
    /// returning a one-shot receiver yielding `(updated_settings, commit_seq)` in FIFO commit
    /// order. Custom stores without an async FIFO writer may return `None` to fall back to
    /// [`Self::set_risk_paused_with_seq`] inside a blocking task.
    ///
    /// # Errors
    ///
    /// Returns an error if enqueueing the pause update fails.
    fn enqueue_set_risk_paused_with_seq(
        &self,
        paused: bool,
    ) -> anyhow::Result<std::sync::mpsc::Receiver<anyhow::Result<(AccountRiskSettings, u64)>>> {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _ = tx.send(self.set_risk_paused_with_seq(paused));
        Ok(rx)
    }

    /// Durably clears persisted notional/exposure limits (preserving `paused` and price-guard
    /// overrides).
    ///
    /// # Errors
    ///
    /// Returns an error if persisting the cleared limits fails.
    fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings>;

    /// Atomically clears persisted notional/exposure limits and applies optional opening
    /// price-guard bps overrides in a single durable transaction without touching `paused`.
    ///
    /// # Errors
    ///
    /// Returns an error if validation or persistence fails (rolling back all changes atomically).
    fn clear_risk_limits_with_price_guard(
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
        let mut settings = self.clear_risk_limits()?;
        if max_adverse_price_bps.is_some() || max_spread_bps.is_some() {
            settings = self.configure_risk_limits(RiskLimitUpdate {
                max_adverse_price_bps,
                max_spread_bps,
                ..RiskLimitUpdate::default()
            })?;
        }
        Ok(settings)
    }

    /// Durably updates persisted risk limits and price-guard overrides.
    ///
    /// # Errors
    ///
    /// Returns an error if validating or persisting the limits fails.
    fn configure_risk_limits(&self, update: RiskLimitUpdate)
    -> anyhow::Result<AccountRiskSettings>;

    /// Durably clears the post-restore reconciliation latch once startup reconciliation succeeds.
    ///
    /// # Errors
    ///
    /// Returns an error if clearing the persisted latch fails.
    fn clear_restored_reconcile_flag(&self) -> anyhow::Result<()>;
}

/// Opaque RAII guard returned by [`OrderIntentStore::stage_order_list`].
///
/// Dropping this token releases the underlying storage-layer staging guard so multi-leg order
/// lists flush or roll back cleanly.
pub struct OrderListStageToken {
    _guard: Box<dyn Any + Send>,
}

impl fmt::Debug for OrderListStageToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderListStageToken")
            .finish_non_exhaustive()
    }
}

impl OrderListStageToken {
    /// Wraps any `Send + 'static` RAII staging guard into an erased [`OrderListStageToken`].
    #[must_use]
    pub fn new<T: Send + 'static>(guard: T) -> Self {
        Self {
            _guard: Box::new(guard),
        }
    }
}

/// Minimal order-intent lifecycle hook used by [`crate::manual_desk::VeloManualDesk`] and
/// [`crate::bridge::VeloStrategyBridge`] in live mode.
pub trait OrderIntentStore: fmt::Debug + Send + Sync {
    /// Stages an atomic multi-leg order list before submitting its legs through Nautilus.
    fn stage_order_list(
        &self,
        order_list_id: OrderListId,
        expected_len: usize,
    ) -> OrderListStageToken;

    /// Removes a terminal order intent after fill, cancel, expiry, denial, or rejection.
    ///
    /// # Errors
    ///
    /// Returns an error if enqueuing intent removal fails.
    fn remove_order_intent(&self, client_order_id: &ClientOrderId) -> anyhow::Result<()>;
}
