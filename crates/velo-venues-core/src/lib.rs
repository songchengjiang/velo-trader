//! Venue models, simulated exchange configuration, and offline market data decoding.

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
    InsertLatencyMode, InvalidSimulatedVenue, NoopModuleFactory, SimExecutionParams,
    SimulatedVenueConfig, SimulatedVenueOptions, SimulationModuleFactory, StaticModuleFactory,
    build_hyperliquid_simulated_venue, build_simulated_venue_config,
};

const HYPERLIQUID: &str = "HYPERLIQUID";
