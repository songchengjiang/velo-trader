//! Venue descriptors and account data shared by venue consumers.

use std::collections::HashSet;

use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    identifiers::InstrumentId,
    reports::PositionStatusReport,
    types::{Money, Price},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Venue-agnostic order book feed mode selection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BookFeedMode {
    /// Full snapshot L2 feed (e.g. Hyperliquid `l2Book`).
    Snapshot,
    /// Compact incremental L2 feed (e.g. Hyperliquid `l2`).
    #[default]
    Compact,
}

impl std::fmt::Display for BookFeedMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Snapshot => "l2Book",
            Self::Compact => "l2",
        })
    }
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

/// Margin mode for a perpetual market.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VenueMarginMode {
    Cross,
    Isolated,
}

/// Active margin/leverage configuration for a perpetual instrument.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueMarginSettings {
    pub leverage: u32,
    pub mode: VenueMarginMode,
}

/// Active per-instrument account leverage / margin / mark-price metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VenueActiveAssetData {
    pub instrument_id: InstrumentId,
    pub leverage: u32,
    pub mode: VenueMarginMode,
    pub mark_price: Option<Price>,
}

/// Single funding payment record for an account.
#[derive(Clone, Debug)]
pub struct VenueFundingPayment {
    pub ts_ms: u64,
    pub instrument_id: Option<InstrumentId>,
    pub amount: Money,
    pub position_size: Decimal,
    pub funding_rate: Decimal,
}

/// Rich position snapshot including venue-reported mark price, PnL, margin, and leverage.
#[derive(Clone, Debug)]
pub struct VenuePositionDetails {
    pub position: PositionStatusReport,
    pub mark_price: Option<Price>,
    pub unrealized_pnl: Option<Money>,
    pub margin_used: Option<Money>,
    pub leverage: Option<u32>,
    pub mode: Option<VenueMarginMode>,
}

/// Account-wide position snapshot with explicit per-instrument coverage tracking so failed
/// clearinghouse snapshots are never mistaken for flat positions.
#[derive(Clone, Debug, Default)]
pub struct VenuePositionSnapshot {
    pub positions: Vec<VenuePositionDetails>,
    pub covered_instruments: HashSet<InstrumentId>,
    pub failed_clearinghouses: Vec<String>,
}

/// Authoritative resting open order queried directly from the venue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VenueOpenOrder {
    pub instrument_id: InstrumentId,
    pub venue_order_id: String,
    pub cloid: Option<String>,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub filled_qty: Decimal,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub ts_accepted: UnixNanos,
    pub limit_price: Option<Decimal>,
    pub trigger_price: Option<Decimal>,
    pub reduce_only: bool,
}
