//! Direct Hyperliquid adapter and credentials layer for `velo-trader`.

pub mod credentials;
pub mod error;
pub mod hyperliquid;

pub use credentials::{AccountProfile, CredentialsStore, VenueCredentials, VenueEnvironment};
pub use error::{VenueError, VenueResult};
pub use hyperliquid::{
    DEFAULT_DMS_TIMEOUT_SECS, HyperliquidAdapter, HyperliquidLiveOptions,
    HyperliquidLiveRegistration, MIN_DMS_TIMEOUT_SECS,
};
pub use nautilus_hyperliquid::{
    common::parse::derive_market_order_limit_price,
    http::models::Cloid,
    velo::{
        DEFAULT_WS_ACTION_LIMIT, HYPERLIQUID_LOOPBACK_ONLY, MAX_LEVERAGE_INFO_KEY,
        MAX_WS_ACTION_LIMIT, PARAMS_CLOSE_POSITION, PARAMS_EXPIRES_AFTER_MS, PARAMS_GROUPING,
        PARAMS_ORDER_LIMIT_PRICE_CAP, PARAMS_ORDER_SLIPPAGE_BPS, PARAMS_TRAILING_RETRACEMENT_PCT,
        PARAMS_TRAILING_RETRACEMENT_PX,
    },
    websocket::{OrderDenial, OrderGate, OrderGateState, OrderGuard},
};
pub use velo_venues_core::{
    BookFeedMode, InsertLatencyMode, NoopModuleFactory, SimExecutionParams, SimulatedVenueConfig,
    SimulatedVenueOptions, SimulationModuleFactory, StaticModuleFactory, VenueActiveAssetData,
    VenueFundingPayment, VenueMarginMode, VenueMarginSettings, VenueOpenOrder,
    VenuePositionDetails, VenuePositionSnapshot, build_simulated_venue_config,
};

/// Default market-order slippage buffer (in bps) matching `HyperliquidExecClientConfig`.
pub const DEFAULT_MARKET_ORDER_SLIPPAGE_BPS: u32 = 50;

/// Derives the deterministic 128-bit hex `cloid` (`0x` + 32 lowercase hex chars) from a Nautilus
/// [`nautilus_model::identifiers::ClientOrderId`], matching the online Hyperliquid wire format.
#[must_use]
pub fn derive_cloid_hex(client_order_id: nautilus_model::identifiers::ClientOrderId) -> String {
    Cloid::from_client_order_id(client_order_id).to_hex()
}
