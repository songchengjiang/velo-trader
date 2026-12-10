//! Multi-venue plugin layer for `velo-trader`.
//!
//! Core runtime layers (`velod`, `cli`, `velo-command`, `ts-strategy-host`) interact with
//! exchanges strictly through [`VenueRegistry`], [`VenuePlugin`], and [`VenueExtension`],
//! keeping venue-specific adapters isolated inside this crate.

pub mod credentials;
pub mod error;
pub mod extension;
pub mod hyperliquid;
pub mod plugin;
pub mod registry;

pub use credentials::{AccountProfile, CredentialsStore, VenueCredentials, VenueEnvironment};
pub use error::{VenueError, VenueResult};
pub use extension::{
    VenueActiveAssetData, VenueExtension, VenueFundingPayment, VenueMarginMode,
    VenueMarginSettings, VenuePositionDetails, VenuePositionProtectionKind,
    VenuePositionProtectionOrder, VenueTwapHistoryEntry, VenueTwapParams, VenueTwapStatus,
};
pub use hyperliquid::{HyperliquidExtension, HyperliquidPlugin};
pub use nautilus_hyperliquid::{
    velo::{
        DEFAULT_WS_ACTION_LIMIT, MAX_LEVERAGE_INFO_KEY, MAX_WS_ACTION_LIMIT,
        PARAMS_CLOSE_POSITION, PARAMS_GROUPING, PARAMS_TRAILING_RETRACEMENT_PCT,
        PARAMS_TRAILING_RETRACEMENT_PX,
    },
    websocket::{OrderDenial, OrderGate, OrderGateState, OrderGuard},
};
pub use plugin::{
    BookFeedMode, SimulatedVenueConfig, SimulatedVenueOptions, VenueLiveOptions,
    VenueLiveRegistration, VenuePlugin,
};
pub use registry::VenueRegistry;
