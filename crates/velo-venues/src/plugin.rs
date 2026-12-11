//! Multi-venue plugin trait and configuration descriptors.

use std::{fmt::Debug, sync::Arc};

use nautilus_hyperliquid::{velo::IntentPersistenceFence, websocket::OrderGate};
use nautilus_live::node::LiveNodeBuilder;
use nautilus_model::{
    enums::{AccountType, BookType, OmsType},
    identifiers::{AccountId, Venue},
    types::{Currency, Money},
};
use rust_decimal::Decimal;

use crate::{
    credentials::{AccountProfile, VenueCredentials, VenueEnvironment},
    error::VenueResult,
    extension::VenueExtension,
};

/// Venue-agnostic order book feed mode selection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BookFeedMode {
    /// Full snapshot L2 feed (e.g. Hyperliquid `l2Book`).
    #[default]
    Snapshot,
    /// Compact incremental L2 feed (e.g. Hyperliquid `l2`).
    Compact,
}

impl std::str::FromStr for BookFeedMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "l2Book" | "snapshot" | "Snapshot" => Ok(Self::Snapshot),
            "l2" | "compact" | "Compact" => Ok(Self::Compact),
            other => Err(format!(
                "Invalid book feed '{other}'; expected 'l2Book' or 'l2'"
            )),
        }
    }
}

/// Options controlling how a [`VenuePlugin`] registers live clients into a [`LiveNodeBuilder`].
#[derive(Clone, Debug)]
pub struct VenueLiveOptions {
    pub environment: VenueEnvironment,
    pub account_id: Option<AccountId>,
    pub account_profile: AccountProfile,
    pub connect_execution: bool,
    pub ws_action_limit: usize,
    pub book_feed: BookFeedMode,
    pub base_url_http: Option<String>,
    pub base_url_ws: Option<String>,
    pub base_url_exchange: Option<String>,
    pub ws_post_timeout_secs: u64,
    pub normalize_prices: bool,
    pub include_builder_attribution: bool,
    pub auto_open_recovery_on_connect: bool,
    pub intent_persistence_fence: Option<IntentPersistenceFence>,
}

impl Default for VenueLiveOptions {
    fn default() -> Self {
        Self {
            environment: VenueEnvironment::Testnet,
            account_id: None,
            account_profile: AccountProfile::default(),
            connect_execution: true,
            ws_action_limit: nautilus_hyperliquid::velo::DEFAULT_WS_ACTION_LIMIT,
            book_feed: BookFeedMode::Snapshot,
            base_url_http: None,
            base_url_ws: None,
            base_url_exchange: None,
            ws_post_timeout_secs: 10,
            normalize_prices: false,
            include_builder_attribution: false,
            auto_open_recovery_on_connect: false,
            intent_persistence_fence: None,
        }
    }
}

/// Result returned by [`VenuePlugin::register_live_clients`].
pub struct VenueLiveRegistration {
    pub builder: LiveNodeBuilder,
    pub extension: Arc<dyn VenueExtension>,
    pub account_id: AccountId,
    pub account_address: Option<String>,
    pub connection_gate: Option<OrderGate>,
    pub recovery_gate: Option<OrderGate>,
    pub opening_gate: Option<OrderGate>,
    pub market_gate: Option<OrderGate>,
}

impl Debug for VenueLiveRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VenueLiveRegistration")
            .field("account_id", &self.account_id)
            .field("account_address", &self.account_address)
            .field("has_connection_gate", &self.connection_gate.is_some())
            .field("has_recovery_gate", &self.recovery_gate.is_some())
            .field("has_opening_gate", &self.opening_gate.is_some())
            .field("has_market_gate", &self.market_gate.is_some())
            .finish_non_exhaustive()
    }
}

/// Options for configuring a simulated venue for `backtest`, `replay`, or `paper`.
#[derive(Clone, Debug)]
pub struct SimulatedVenueOptions {
    pub starting_balances: Vec<Money>,
    pub default_leverage: Decimal,
    pub book_type: BookType,
}

impl Default for SimulatedVenueOptions {
    fn default() -> Self {
        Self {
            starting_balances: vec![Money::new(100_000.0, Currency::USDC())],
            default_leverage: Decimal::ONE,
            book_type: BookType::L2_MBP,
        }
    }
}

/// Venue-consistent simulated exchange parameters shared by `BacktestEngine` and `paper`.
#[derive(Clone, Debug)]
pub struct SimulatedVenueConfig {
    pub venue: Venue,
    pub oms_type: OmsType,
    pub account_type: AccountType,
    pub book_type: BookType,
    pub starting_balances: Vec<Money>,
    pub base_currency: Option<Currency>,
    pub default_leverage: Decimal,
    pub maker_fee: Decimal,
    pub taker_fee: Decimal,
}

/// Plugin contract implemented by each supported exchange adapter.
pub trait VenuePlugin: Debug + Send + Sync {
    /// Canonical Nautilus [`Venue`] served by this plugin.
    fn venue(&self) -> Venue;

    /// Default order management system type for the venue (e.g. `Netting`).
    fn default_oms_type(&self) -> OmsType;

    /// Default account type for the venue (e.g. `Margin`).
    fn default_account_type(&self) -> AccountType;

    /// Registers data and (when enabled) execution client factories into `builder`,
    /// returning the updated builder together with the venue's [`VenueExtension`] and gates.
    ///
    /// # Errors
    ///
    /// Returns a [`crate::VenueError`] if credentials or options are invalid or registration fails.
    fn register_live_clients(
        &self,
        builder: LiveNodeBuilder,
        creds: Option<&VenueCredentials>,
        opts: &VenueLiveOptions,
    ) -> VenueResult<VenueLiveRegistration>;

    /// Builds a simulated venue configuration matching the venue's live OMS/account/fee model.
    ///
    /// # Errors
    ///
    /// Returns a [`crate::VenueError`] if options are invalid.
    fn build_simulated_venue(
        &self,
        opts: &SimulatedVenueOptions,
    ) -> VenueResult<SimulatedVenueConfig>;
}
