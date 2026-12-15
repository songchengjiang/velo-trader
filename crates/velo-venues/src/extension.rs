//! Venue-specific extension interface for actions and queries outside standard Nautilus commands.

use std::{collections::HashSet, fmt::Debug, num::NonZeroU32};

use async_trait::async_trait;
use nautilus_hyperliquid::websocket::{OrderGate, OrderGuard};
use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    identifiers::{InstrumentId, Venue},
    instruments::InstrumentAny,
    reports::{FillReport, OrderStatusReport},
    types::{Money, Price},
};

use crate::error::{VenueError, VenueResult};

pub use velo_venues_core::{
    EmergencyOpenOrdersSnapshot, VenueActiveAssetData, VenueFundingPayment, VenueMarginMode,
    VenueMarginSettings, VenueOpenOrder, VenuePositionDetails, VenuePositionProtectionKind,
    VenuePositionProtectionOrder, VenuePositionSnapshot, VenueTwapHistoryEntry, VenueTwapParams,
    VenueTwapStatus,
};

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

    /// Optional account-wide signal for order and fill updates on the private stream.
    fn account_activity(&self) -> Option<std::sync::Arc<tokio::sync::Notify>> {
        None
    }

    /// Fetch the venue's complete balance and margin event for the connected account.
    async fn query_account_state(&self) -> VenueResult<nautilus_model::events::AccountState> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_account_state",
        ))
    }

    /// Venue account history, independent of which client submitted an order.
    /// Preserve repeated observations for the caller to validate before display.
    async fn query_order_history(
        &self,
        _instrument: Option<InstrumentId>,
    ) -> VenueResult<Vec<OrderStatusReport>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_order_history",
        ))
    }

    /// Lookup by venue order ID or client order ID, including closed orders.
    async fn query_order_status(&self, _id: &str) -> VenueResult<Option<OrderStatusReport>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_order_status",
        ))
    }

    /// Account fills, optionally filtered by an inclusive millisecond time range.
    /// May contain duplicates. Verify client IDs against local bindings before
    /// counting a trade once within its account, instrument and order.
    async fn query_fills(
        &self,
        _instrument: Option<InstrumentId>,
        _start_ms: Option<u64>,
        _end_ms: Option<u64>,
    ) -> VenueResult<Vec<FillReport>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_fills",
        ))
    }

    /// Evidence for terminal orders in an inclusive venue-time interval. A capped
    /// recent account window is not sufficient proof of the executed quantity.
    async fn query_order_fills(
        &self,
        instrument: Option<InstrumentId>,
        start_ms: u64,
        end_ms: u64,
    ) -> VenueResult<Vec<FillReport>> {
        self.query_fills(instrument, Some(start_ms), Some(end_ms))
            .await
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

    /// Places a venue-native TWAP order with an book guard and absolute freshness deadline enforced up to
    /// the last rejectable point before transmitting on the wire (without shortening the
    /// post-dispatch venue receipt timeout).
    async fn submit_native_twap_with_pre_send_guard(
        &self,
        instrument: &InstrumentAny,
        params: VenueTwapParams,
        pre_send_guard: Option<OrderGuard>,
    ) -> VenueResult<u64> {
        if let Some(guard) = pre_send_guard {
            guard.check()?;
        }
        self.submit_native_twap(instrument, params).await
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

    /// Discover once per reconciliation. Orders and positions must cover the very same
    /// clearinghouses, even when local metadata was loaded before a DEX was listed.
    async fn account_dexes(
        &self,
        _instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<Option<String>>> {
        Ok(vec![None])
    }

    /// Notify the caller as soon as a required clearinghouse fails, even
    /// while collecting the remaining coverage and partial diagnostics.
    async fn positions_in_dexes(
        &self,
        instruments: &[InstrumentAny],
        _dexes: &[Option<String>],
        _on_failure: &(dyn Fn() + Sync),
    ) -> VenueResult<VenuePositionSnapshot> {
        self.query_all_position_snapshots(instruments).await
    }

    /// Report invalid snapshots before waiting for slower DEXes in the batch.
    async fn orders_in_dexes(
        &self,
        instruments: &[InstrumentAny],
        _dexes: &[Option<String>],
        _on_failure: &(dyn Fn() + Sync),
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        self.query_open_orders(instruments).await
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
    /// Implementations must bound discovery and the entire sweep, including rate-limit waits.
    async fn query_open_orders(
        &self,
        _instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        Err(VenueError::unsupported_on_venue(
            self.venue(),
            "query_open_orders",
        ))
    }

    /// Queries open orders in emergency best-effort mode, returning all authoritatively observed
    /// open orders on reachable DEXes alongside any DEX discovery or per-DEX `coverage_errors`.
    ///
    /// Callers (e.g. emergency `nuke`) MUST cancel every observed order AND treat any non-empty
    /// `coverage_errors` as incomplete coverage (never `CompletedLatched`).
    async fn query_open_orders_for_emergency(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<EmergencyOpenOrdersSnapshot> {
        let orders = self.query_open_orders(instruments).await?;
        Ok(EmergencyOpenOrdersSnapshot {
            orders,
            coverage_errors: Vec::new(),
        })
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

    /// Returns raw venue executed quantities (`origSz - remainingSz`) for any reconciliation
    /// `OrderStatusReport`s that were down-clamped to `userFills` during adapter normalization
    /// (e.g. reduce-only `Filled` / remainder-canceled IOC clamping), so fail-closed startup
    /// cleanup can distinguish genuinely complete fills from down-clamped reports.
    fn reconciliation_clamped_order_raw_filled_qty(
        &self,
    ) -> std::collections::HashMap<
        (InstrumentId, nautilus_model::identifiers::VenueOrderId),
        rust_decimal::Decimal,
    > {
        std::collections::HashMap::new()
    }
}
