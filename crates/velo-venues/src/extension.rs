//! Venue-specific extension interface for actions and queries outside standard Nautilus commands.

use std::{collections::HashSet, fmt::Debug, num::NonZeroU32};

use async_trait::async_trait;
use nautilus_core::UnixNanos;
use nautilus_hyperliquid::websocket::OrderGate;
use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    identifiers::{InstrumentId, Venue},
    instruments::InstrumentAny,
    reports::{OrderStatusReport, PositionStatusReport},
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::error::{VenueError, VenueResult};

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

/// Parameters for submitting a venue-native TWAP algorithm order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VenueTwapParams {
    pub side: OrderSide,
    pub quantity: Quantity,
    pub minutes: u32,
    pub reduce_only: bool,
    pub randomize: bool,
}

/// Lifecycle state of a venue-native TWAP order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VenueTwapStatus {
    Activated,
    WaitingForTrigger,
    Finished,
    Terminated,
    Stopped,
    Error,
    Unknown,
}

/// Historical entry for a venue-native TWAP order.
#[derive(Clone, Debug)]
pub struct VenueTwapHistoryEntry {
    pub twap_id: Option<u64>,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub quantity: Quantity,
    pub executed_qty: Quantity,
    pub executed_notional: Decimal,
    pub minutes: u32,
    pub reduce_only: bool,
    pub randomize: bool,
    pub status: VenueTwapStatus,
    pub ts_created: UnixNanos,
    pub ts_event: UnixNanos,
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

/// Protection leg type on a whole-position TP/SL order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VenuePositionProtectionKind {
    StopLoss,
    TakeProfit,
}

/// Active whole-position protection leg queried from the venue.
#[derive(Clone, Debug)]
pub struct VenuePositionProtectionOrder {
    pub kind: VenuePositionProtectionKind,
    pub oid: u64,
    pub trigger: Price,
    pub quantity: Quantity,
    pub cloid: Option<String>,
    pub is_market: bool,
    pub is_position_tpsl: bool,
    pub report: OrderStatusReport,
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

/// Account-wide position snapshot across all supported clearinghouses (default perpetuals +
/// HIP-3 dexes) with explicit per-instrument coverage tracking so failed or missing
/// clearinghouse snapshots are NEVER mistaken for flat positions.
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
    pub reduce_only: bool,
}

/// Venue-specific extension operations outside standard Nautilus `TradingCommand`s.
///
/// Every asynchronous method defaults to [`VenueError::unsupported_on_venue`] so new
/// exchange plugins only implement the capabilities their venue actually supports.
#[async_trait]
pub trait VenueExtension: Debug + Send + Sync {
    /// Venue identifier this extension serves.
    fn venue(&self) -> Venue;

    /// Primary account address or venue account identifier, when configured.
    fn account_address(&self) -> Option<String> {
        None
    }

    /// Updates leverage and margin mode for a perpetual instrument.
    async fn set_leverage(
        &self,
        _instrument: &InstrumentAny,
        _leverage: NonZeroU32,
        _cross: bool,
    ) -> VenueResult<()> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "set_leverage",
        ))
    }

    /// Updates margin mode (and leverage) for a perpetual instrument.
    async fn set_margin_mode(
        &self,
        instrument: &InstrumentAny,
        leverage: NonZeroU32,
        cross: bool,
    ) -> VenueResult<()> {
        self.set_leverage(instrument, leverage, cross).await
    }

    /// Adds or removes collateral from an isolated perpetual position.
    async fn adjust_isolated_margin(
        &self,
        _instrument: &InstrumentAny,
        _amount: Money,
    ) -> VenueResult<()> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "adjust_isolated_margin",
        ))
    }

    /// Queries active leverage, margin mode, and mark price for an instrument.
    async fn query_active_asset_data(
        &self,
        _instrument: &InstrumentAny,
    ) -> VenueResult<VenueActiveAssetData> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_active_asset_data",
        ))
    }

    /// Places a venue-native TWAP order and returns its venue TWAP ID.
    async fn submit_native_twap(
        &self,
        _instrument: &InstrumentAny,
        _params: VenueTwapParams,
    ) -> VenueResult<u64> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "submit_native_twap",
        ))
    }

    /// Cancels an active venue-native TWAP order.
    async fn cancel_native_twap(
        &self,
        _instrument: &InstrumentAny,
        _twap_id: u64,
    ) -> VenueResult<()> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "cancel_native_twap",
        ))
    }

    /// Queries venue-native TWAP history for an instrument.
    /// Passing `None` uses the venue's default recent window; passing `Some(usize::MAX)` requests
    /// the full unbounded history returned by the venue without local truncation.
    async fn query_twap_history(
        &self,
        _instrument: &InstrumentAny,
        _limit: Option<usize>,
    ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_twap_history",
        ))
    }

    /// Queries account-wide TWAP history in a single venue request and resolves entries against
    /// `instruments` (used during startup risk reconciliation).
    async fn query_all_twap_history(
        &self,
        _instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_all_twap_history",
        ))
    }

    /// Resolves whether a persisted TWAP ID has reached a terminal state on the venue.
    async fn twap_terminal_for_recovery(
        &self,
        _instrument: &InstrumentAny,
        _twap_id: u64,
    ) -> VenueResult<Option<bool>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "twap_terminal_for_recovery",
        ))
    }

    /// Detects whether any active opening native TWAP exists for the instrument.
    async fn has_pending_open_twap(&self, _instrument: &InstrumentAny) -> VenueResult<bool> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "has_pending_open_twap",
        ))
    }

    /// Queries historical funding payments for the account.
    async fn query_funding_history(
        &self,
        _instrument: Option<&InstrumentAny>,
        _start_ms: Option<u64>,
        _end_ms: Option<u64>,
    ) -> VenueResult<Vec<VenueFundingPayment>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_funding_history",
        ))
    }

    /// Queries active whole-position protection orders (e.g. Hyperliquid `isPositionTpsl`).
    async fn query_position_protection(
        &self,
        _instrument: &InstrumentAny,
        _exit_side: OrderSide,
        _full_position_cloids: &HashSet<String>,
    ) -> VenueResult<Vec<VenuePositionProtectionOrder>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_position_protection",
        ))
    }

    /// Queries enriched position details from the venue.
    async fn query_position_details(
        &self,
        _instrument: Option<&InstrumentAny>,
        _instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenuePositionDetails>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_position_details",
        ))
    }

    /// Queries authoritative account-wide position snapshots across ALL supported clearinghouses
    /// (e.g. Hyperliquid default perpetuals + every HIP-3 dex present in `instruments`),
    /// reporting exact instrument coverage and any failed clearinghouses.
    async fn query_all_position_snapshots(
        &self,
        _instruments: &[InstrumentAny],
    ) -> VenueResult<VenuePositionSnapshot> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_all_position_snapshots",
        ))
    }

    /// Queries authoritative resting open orders directly from the venue across all active dexes
    /// represented by `instruments` (failing closed if any active dex query fails).
    async fn query_open_orders(
        &self,
        _instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_open_orders",
        ))
    }

    /// Cancels an uncached resting order directly on the venue by its venue order ID.
    async fn cancel_venue_order(
        &self,
        _instrument: &InstrumentAny,
        _venue_order_id: &str,
    ) -> VenueResult<()> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "cancel_venue_order",
        ))
    }

    /// Queries a one-shot top-of-book quote for an unsubscribed instrument.
    async fn query_quote(&self, _instrument: &InstrumentAny) -> VenueResult<QuoteTick> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_quote",
        ))
    }

    /// Queries the current mark price for a perpetual instrument.
    async fn query_mark_price(&self, _instrument: &InstrumentAny) -> VenueResult<Option<Price>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_mark_price",
        ))
    }

    /// Execution WebSocket connection readiness gate.
    fn connection_gate(&self) -> Option<OrderGate> {
        None
    }

    /// Startup/reconnect reconciliation readiness gate.
    fn recovery_gate(&self) -> Option<OrderGate> {
        None
    }

    /// Opening-order pause gate (`halt` / `resume`).
    fn opening_gate(&self) -> Option<OrderGate> {
        None
    }

    /// Global market-data WebSocket readiness gate.
    fn market_gate(&self) -> Option<OrderGate> {
        None
    }

    /// Per-instrument market freshness gate, when supported.
    fn instrument_market_gate(&self, _instrument_id: InstrumentId) -> Option<OrderGate> {
        self.market_gate()
    }
}
