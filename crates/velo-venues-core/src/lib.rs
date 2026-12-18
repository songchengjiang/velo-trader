//! Venue models, simulated exchange configuration, and offline market data decoding.

pub mod funding;
mod historical;
mod models;
mod simulation;

pub use historical::{
    DecodedFrame, Frame, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, Level, ReplayError,
    default_decoder_for_venue, valid_perp_price, valid_perp_size,
};
pub use models::{
    BookFeedMode, VenueActiveAssetData, VenueFundingPayment, VenueMarginMode, VenueMarginSettings,
    VenueOpenOrder, VenuePositionDetails, VenuePositionSnapshot,
};
pub use simulation::{
    InsertDelay, InvalidSimulatedVenue, SimExecutionParams, SimulatedVenueConfig,
    SimulatedVenueOptions, build_hyperliquid_simulated_venue, build_simulated_venue_config,
};

const HYPERLIQUID: &str = "HYPERLIQUID";
