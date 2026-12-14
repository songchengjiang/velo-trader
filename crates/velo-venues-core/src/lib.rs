//! Venue models, simulated exchange configuration, and offline market data decoding.

mod historical;
mod models;
mod simulation;

pub use historical::{
    DecodedFrame, Frame, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, Level, ReplayError,
    default_decoder_for_venue, valid_perp_price, valid_perp_size,
};
pub use models::{
    BookFeedMode, EmergencyOpenOrdersSnapshot, VenueActiveAssetData, VenueFundingPayment,
    VenueMarginMode, VenueMarginSettings, VenueOpenOrder, VenuePositionDetails,
    VenuePositionProtectionKind, VenuePositionProtectionOrder, VenuePositionSnapshot,
    VenueTwapHistoryEntry, VenueTwapParams, VenueTwapStatus,
};
pub use simulation::{
    InvalidSimulatedLeverage, SimulatedVenueConfig, SimulatedVenueOptions,
    build_hyperliquid_simulated_venue,
};

const HYPERLIQUID: &str = "HYPERLIQUID";
