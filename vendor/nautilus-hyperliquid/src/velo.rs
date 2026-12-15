// Copyright (C) 2026 Velo contributors. Licensed under LGPL-3.0-or-later.

//! Velo production integration hooks for the Hyperliquid adapter.
//!
//! Keeps Velo's production invariants concentrated in one module while preserving
//! upstream `nautilus-hyperliquid` behavior and config compatibility:
//! 1. Shared 24-slot `ActionWriter` and `OrderGate` (`connection`/`recovery`/`opening`)
//!    for `HyperliquidExecutionClient` and `HyperliquidExtension`.
//! 2. `HyperliquidExecutionHandleSlot` / `HyperliquidDataHandleSlot` back-filled
//!    during `LiveNodeBuilder::build()`.
//! 3. Whole-position dynamic `PositionTpsl` (`PARAMS_CLOSE_POSITION` / `sz="0"`)
//!    and `frontendOpenOrders(isPositionTpsl)` recognition.
//! 4. Standard `OrderType::TrailingStopMarket` → `HyperliquidExchangeAction::TrailingStop`.
//! 5. `HyperliquidDataClient` stale-stream / disconnect `OrderGate` signaling and
//!    `CryptoPerpetual.info["maxLeverage"]`.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Context;
use dashmap::DashMap;
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, OrderType, TrailingOffsetType, TriggerType},
    identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
    instruments::Instrument,
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use nautilus_network::{
    http::create_standard_nautilus_headers,
    websocket::{TransportBackend, WebSocketClient, WebSocketConfig, channel_message_handler},
};
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use crate::{
    common::{
        consts::INFLIGHT_MAX,
        enums::{HyperliquidEnvironment, HyperliquidOrderStatus, HyperliquidProductType},
        parse::normalize_or_validate_wire_price,
    },
    http::{
        client::HyperliquidHttpClient,
        error::Result as HyperliquidResult,
        models::{
            Cloid, HyperliquidExchangeAction, HyperliquidExchangeGrouping,
            HyperliquidExchangePlaceOrderRequest, HyperliquidExchangeResponse,
            HyperliquidTrailingRetracement, RESPONSE_STATUS_OK,
        },
        parse::parse_order_status_report_from_basic,
        query::InfoRequest,
    },
    websocket::{
        OrderDenial, OrderGate, OrderGuard, client::HyperliquidWebSocketClient,
        messages::WsBasicOrderData,
    },
};

/// Default shared in-flight WebSocket action window per Hyperliquid execution connection.
pub const DEFAULT_WS_ACTION_LIMIT: usize = 24;

/// Maximum supported WebSocket in-flight action window.
pub const MAX_WS_ACTION_LIMIT: usize = INFLIGHT_MAX;

/// Key carrying perpetual maximum leverage on `CryptoPerpetual.info`.
pub const MAX_LEVERAGE_INFO_KEY: &str = "maxLeverage";

/// Parameter key enabling dynamic whole-position TP/SL (`sz="0"`, `grouping="positionTpsl"`).
pub const PARAMS_CLOSE_POSITION: &str = "close_position";

/// Optional explicit order-list grouping override (`"na"`, `"normalTpsl"`, `"positionTpsl"`).
pub const PARAMS_GROUPING: &str = "grouping";

/// Optional per-order market slippage map (`{ "<client_order_id>": <bps> }`) for `SubmitOrderList`.
pub const PARAMS_ORDER_SLIPPAGE_BPS: &str = "market_order_slippage_bps_by_client_order_id";

/// Optional per-order maximum outbound BUY limit price cap (`{ "<client_order_id>": "<decimal>" }`)
/// approved by the risk gate so signed wire prices for market / stop-market / take-profit-market
/// orders can never exceed their risk-approved exposure budget even if quotes move before signing.
pub const PARAMS_ORDER_LIMIT_PRICE_CAP: &str = "velo_order_limit_price_cap";

/// Optional exact decimal percentage override for trailing stop retracement (e.g. `"1.25"`).
pub const PARAMS_TRAILING_RETRACEMENT_PCT: &str = "trailing_retracement_pct";

/// Optional exact decimal price distance override for trailing stop retracement (e.g. `"450"`).
pub const PARAMS_TRAILING_RETRACEMENT_PX: &str = "trailing_retracement_px";

/// Optional absolute Unix millisecond deadline (`expiresAfter`) for an exchange action.
pub const PARAMS_EXPIRES_AFTER_MS: &str = "velo_expires_after_ms";

/// Shared safety gates governing order submission and cancellations on one execution client.
#[derive(Clone, Debug)]
pub struct HyperliquidExecutionGates {
    /// Open only while the execution WebSocket transport is active.
    pub connection: OrderGate,
    /// Open only after startup/reconnect reconciliation has completed.
    pub recovery: OrderGate,
    /// Open unless the account has been halted (`halt` closes opening orders while
    /// allowing `reduce_only` orders and cancellations).
    pub opening: OrderGate,
    /// Coalesced signal for refreshing the account view after private stream activity.
    pub account_activity: Arc<tokio::sync::Notify>,
}

impl Default for HyperliquidExecutionGates {
    fn default() -> Self {
        Self::new()
    }
}

impl HyperliquidExecutionGates {
    /// Creates a new gate set: `connection` and `recovery` start closed; `opening` starts open.
    #[must_use]
    pub fn new() -> Self {
        let opening = OrderGate::new(OrderDenial::RiskPaused);
        opening.open(opening.state().generation);
        Self {
            connection: OrderGate::new(OrderDenial::Disconnected),
            recovery: OrderGate::new(OrderDenial::Recovering),
            opening,
            account_activity: Arc::default(),
        }
    }

    /// Sets whether opening orders are paused (`halt` / `resume`).
    pub fn set_opening_paused(&self, paused: bool) {
        if paused {
            self.opening.close();
        } else {
            self.opening.open(self.opening.state().generation);
        }
    }

    /// Marks the connection gate open on its current generation.
    pub fn mark_connected(&self) {
        self.connection.open(self.connection.state().generation);
    }

    /// Marks the connection and recovery gates closed immediately upon disconnect.
    pub fn mark_disconnected(&self) {
        self.connection.close();
        self.recovery.close();
    }

    /// Marks execution reconciliation complete, opening the recovery gate on its current generation.
    pub fn mark_recovery_ready(&self) {
        self.recovery.open(self.recovery.state().generation);
    }

    /// Closes the recovery gate until reconciliation completes.
    pub fn mark_recovering(&self) {
        self.recovery.close();
    }

    /// Acquires an [`OrderGuard`] for an order submission or modification.
    ///
    /// Checks `connection`, `recovery`, and (when `opens_exposure` is `true`) `opening`.
    ///
    /// # Errors
    ///
    /// Returns the first closed [`OrderDenial`].
    pub fn acquire_order_guard(&self, opens_exposure: bool) -> Result<OrderGuard, OrderDenial> {
        let mut gates = Vec::with_capacity(3);
        gates.push(self.connection.clone());
        gates.push(self.recovery.clone());
        if opens_exposure {
            gates.push(self.opening.clone());
        }
        OrderGuard::acquire(gates)
    }

    /// Acquires a connection-only [`OrderGuard`] for cancellations and non-order actions.
    ///
    /// # Errors
    ///
    /// Returns [`OrderDenial::Disconnected`] when the WebSocket is not active.
    pub fn acquire_cancel_guard(&self) -> Result<OrderGuard, OrderDenial> {
        OrderGuard::acquire([self.connection.clone()])
    }
}

/// Shared handle to a constructed [`crate::execution::HyperliquidExecutionClient`]'s transport and gates.
///
/// Back-filled into [`HyperliquidExecutionHandleSlot`] during `LiveNodeBuilder::build()` so
/// venue extensions share the exact same WebSocket connection, 24-slot `ActionWriter`,
/// HTTP signer, and `OrderGate`s as standard Nautilus `TradingCommand`s.
#[derive(Clone, Debug)]
pub struct HyperliquidExecutionHandle {
    pub ws_client: HyperliquidWebSocketClient,
    pub http_client: HyperliquidHttpClient,
    pub gates: HyperliquidExecutionGates,
    pub account_address: String,
    pub account_id: AccountId,
    pub environment: HyperliquidEnvironment,
}

impl HyperliquidExecutionHandle {
    /// Returns a cloned WS client armed with `order_guard` (and `opening_guard` when opening).
    ///
    /// # Errors
    ///
    /// Returns the first closed [`OrderDenial`].
    pub fn guarded_ws_for_order(
        &self,
        opens_exposure: bool,
    ) -> Result<HyperliquidWebSocketClient, OrderDenial> {
        let guard = self.gates.acquire_order_guard(opens_exposure)?;
        let mut ws = self.ws_client.clone().with_order_guard(guard);
        if opens_exposure {
            ws = ws.with_opening_guard(OrderGuard::acquire([self.gates.opening.clone()]));
        }
        Ok(ws)
    }

    /// Returns a cloned WS client armed with a connection-only action guard.
    ///
    /// # Errors
    ///
    /// Returns [`OrderDenial::Disconnected`] when disconnected.
    pub fn guarded_ws_for_action(&self) -> Result<HyperliquidWebSocketClient, OrderDenial> {
        let guard = self.gates.acquire_cancel_guard()?;
        Ok(self.ws_client.clone().with_action_guard(guard))
    }

    /// Posts a Hyperliquid extension action (`TwapPlace`, `TwapCancel`, `UpdateLeverage`,
    /// `UpdateIsolatedMargin`, etc.) through the shared `ActionWriter` and `OrderGate`s.
    ///
    /// # Errors
    ///
    /// Returns an [`crate::http::error::Error::OrderNotSent`] immediately when gated,
    /// or transport/venue errors from the WebSocket post.
    pub async fn post_extension_action(
        &self,
        action: &HyperliquidExchangeAction,
    ) -> HyperliquidResult<HyperliquidExchangeResponse> {
        self.post_extension_action_with_pre_send_guard(action, None)
            .await
    }

    /// Posts a Hyperliquid extension action with an optional quote guard and deadline enforced at every
    /// pre-dispatch wait point (persistence barriers, action queue, rate limiter, and final
    /// pre-socket check) without shortening the post-dispatch venue receipt timeout.
    ///
    /// # Errors
    ///
    /// Returns an [`crate::http::error::Error::OrderNotSent`] immediately when gated or when
    /// the quote guard expires before the WebSocket write, or transport/venue errors.
    pub async fn post_extension_action_with_pre_send_guard(
        &self,
        action: &HyperliquidExchangeAction,
        pre_send_guard: Option<OrderGuard>,
    ) -> HyperliquidResult<HyperliquidExchangeResponse> {
        let ws = match action {
            HyperliquidExchangeAction::TwapPlace { twap } => {
                let mut guard = self
                    .gates
                    .acquire_order_guard(!twap.reduce_only)
                    .map_err(crate::http::error::Error::OrderNotSent)?;
                if let Some(book_guard) = pre_send_guard {
                    guard.extend(&book_guard);
                    guard
                        .check()
                        .map_err(crate::http::error::Error::OrderNotSent)?;
                }
                let mut ws = self.ws_client.clone().with_order_guard(guard);
                if !twap.reduce_only {
                    ws = ws.with_opening_guard(OrderGuard::acquire([self.gates.opening.clone()]));
                }
                ws
            }
            HyperliquidExchangeAction::TrailingStop { reduce_only, .. } => self
                .guarded_ws_for_order(!*reduce_only)
                .map_err(crate::http::error::Error::OrderNotSent)?,
            _ => self
                .guarded_ws_for_action()
                .map_err(crate::http::error::Error::OrderNotSent)?,
        };
        ws.post_action_exec(&self.http_client, action).await
    }

    /// Fetches `frontendOpenOrders` (which includes `isPositionTpsl`) for the account.
    ///
    /// # Errors
    ///
    /// Returns any HTTP transport or API error.
    pub async fn frontend_open_orders(&self, dex: Option<&str>) -> HyperliquidResult<Value> {
        match dex {
            Some(dex) => {
                self.http_client
                    .info_frontend_open_orders_for_dex(&self.account_address, Some(dex))
                    .await
            }
            None => {
                self.http_client
                    .info_frontend_open_orders(&self.account_address)
                    .await
            }
        }
    }

    /// Sends a raw Hyperliquid info request through the shared HTTP client.
    ///
    /// # Errors
    ///
    /// Returns any HTTP transport or API error.
    pub async fn send_info_request_raw(&self, request: &InfoRequest) -> HyperliquidResult<Value> {
        self.http_client.send_info_request_raw(request).await
    }

    /// Fetches a single authoritative all-DEX clearinghouse state snapshot via a one-shot
    /// Hyperliquid WebSocket `allDexsClearinghouseState` subscription.
    ///
    /// Validates `channel == "allDexsClearinghouseState"`, case-insensitive `data.user`
    /// match against `self.account_address`, and returns every `(dex, raw_state)` pair
    /// (`""` mapped to `None`, non-empty mapped to `Some(dex)`). Unsubscribes and closes
    /// the ephemeral socket cleanly before returning.
    ///
    /// # Errors
    ///
    /// Returns an error on WS connect failure, timeout, channel error, or malformed payload.
    pub async fn fetch_all_dexs_clearinghouse_state(
        &self,
        wait_timeout: Duration,
    ) -> HyperliquidResult<Vec<(Option<String>, Value)>> {
        let deadline = Instant::now() + wait_timeout;
        let (message_handler, mut raw_rx) = channel_message_handler();
        let connect_timeout_ms = wait_timeout.as_millis().clamp(1, u128::from(u64::MAX)) as u64;
        let cfg = WebSocketConfig {
            url: self.ws_client.url().to_owned(),
            headers: create_standard_nautilus_headers(),
            heartbeat_interval_secs: None,
            heartbeat_payload: None,
            connect_timeout_ms: Some(connect_timeout_ms),
            reconnect_delay_initial_ms: None,
            reconnect_delay_max_ms: None,
            reconnect_backoff_factor: None,
            reconnect_jitter_ms: None,
            reconnect_max_attempts: Some(0),
            heartbeat_timeout_secs: None,
            idle_timeout_ms: None,
            writer_capacity: None,
            backend: TransportBackend::default(),
            proxy_url: None,
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        };

        let client = tokio::time::timeout(
            wait_timeout,
            WebSocketClient::builder()
                .config(cfg)
                .message_handler(message_handler)
                .connect(),
        )
        .await
        .map_err(|_| crate::http::error::Error::Timeout)?
        .map_err(|e| {
            crate::http::error::Error::transport(format!(
                "allDexsClearinghouseState WS connect failed: {e}"
            ))
        })?;

        let sub_payload = serde_json::json!({
            "method": "subscribe",
            "subscription": {
                "type": "allDexsClearinghouseState",
                "user": self.account_address,
            }
        })
        .to_string();

        let fetch_res: HyperliquidResult<Vec<(Option<String>, Value)>> = async {
            let send_rem = deadline.saturating_duration_since(Instant::now());
            if send_rem.is_zero() {
                return Err(crate::http::error::Error::Timeout);
            }
            tokio::time::timeout(send_rem, client.send_text(sub_payload, None))
                .await
                .map_err(|_| crate::http::error::Error::Timeout)?
                .map_err(|e| {
                    crate::http::error::Error::transport(format!(
                        "allDexsClearinghouseState WS subscribe failed: {e}"
                    ))
                })?;

            loop {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(crate::http::error::Error::Timeout);
                }
                let msg = tokio::time::timeout(rem, raw_rx.recv())
                    .await
                    .map_err(|_| crate::http::error::Error::Timeout)?;
                let Some(msg) = msg else {
                    return Err(crate::http::error::Error::transport(
                        "allDexsClearinghouseState WS closed before snapshot arrived",
                    ));
                };
                let Message::Text(text) = msg else {
                    continue;
                };
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                let channel = val.get("channel").and_then(Value::as_str).unwrap_or("");
                match channel {
                    "allDexsClearinghouseState" => {
                        return parse_all_dexs_clearinghouse_state_envelope(
                            &val,
                            &self.account_address,
                        );
                    }
                    "error" => {
                        let detail = val
                            .get("data")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| {
                                val.get("data")
                                    .map_or_else(String::new, ToString::to_string)
                            });
                        return Err(crate::http::error::Error::transport(format!(
                            "allDexsClearinghouseState WS error: {detail}"
                        )));
                    }
                    "subscriptionResponse" | "pong" => continue,
                    _ => continue,
                }
            }
        }
        .await;

        // Best-effort unsubscribe + bounded disconnect so servers that omit the close handshake
        // cannot hang snapshot teardown.
        let unsub_payload = serde_json::json!({
            "method": "unsubscribe",
            "subscription": {
                "type": "allDexsClearinghouseState",
                "user": self.account_address,
            }
        })
        .to_string();
        let _ = tokio::time::timeout(
            Duration::from_millis(250),
            client.send_text(unsub_payload, None),
        )
        .await;
        let _ = tokio::time::timeout(Duration::from_millis(500), client.disconnect()).await;

        fetch_res
    }
}

/// Validates and extracts `(dex, clearinghouse_state_json)` pairs from a Hyperliquid
/// `allDexsClearinghouseState` WebSocket envelope.
fn parse_all_dexs_clearinghouse_state_envelope(
    envelope: &Value,
    expected_user: &str,
) -> HyperliquidResult<Vec<(Option<String>, Value)>> {
    if envelope.get("channel").and_then(Value::as_str) != Some("allDexsClearinghouseState") {
        return Err(crate::http::error::Error::Decode(
            "unexpected channel for allDexsClearinghouseState envelope".to_owned(),
        ));
    }
    let data = envelope
        .get("data")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            crate::http::error::Error::Decode(
                "allDexsClearinghouseState envelope missing data object".to_owned(),
            )
        })?;
    let user = data.get("user").and_then(Value::as_str).ok_or_else(|| {
        crate::http::error::Error::Decode("allDexsClearinghouseState data missing user".to_owned())
    })?;
    if !user.eq_ignore_ascii_case(expected_user) {
        return Err(crate::http::error::Error::Decode(format!(
            "allDexsClearinghouseState user mismatch: expected {expected_user}, got {user}"
        )));
    }
    let states = data
        .get("clearinghouseStates")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            crate::http::error::Error::Decode(
                "allDexsClearinghouseState data missing clearinghouseStates array".to_owned(),
            )
        })?;
    if states.is_empty() {
        return Err(crate::http::error::Error::Decode(
            "allDexsClearinghouseState clearinghouseStates array is empty".to_owned(),
        ));
    }

    let mut seen_dexes: HashSet<Option<String>> = HashSet::with_capacity(states.len());
    let mut parsed = Vec::with_capacity(states.len());
    for entry in states {
        let Some(pair) = entry.as_array() else {
            return Err(crate::http::error::Error::Decode(
                "allDexsClearinghouseState entry is not a [dex, state] pair".to_owned(),
            ));
        };
        if pair.len() != 2 {
            return Err(crate::http::error::Error::Decode(format!(
                "allDexsClearinghouseState entry has {} elements instead of 2",
                pair.len()
            )));
        }
        let Some(dex_name) = pair[0].as_str() else {
            return Err(crate::http::error::Error::Decode(
                "allDexsClearinghouseState dex key is not a string".to_owned(),
            ));
        };
        let dex_key = (!dex_name.is_empty()).then(|| dex_name.to_owned());
        if !seen_dexes.insert(dex_key.clone()) {
            return Err(crate::http::error::Error::Decode(format!(
                "allDexsClearinghouseState contains duplicate dex entry {:?}",
                dex_name
            )));
        }
        parsed.push((dex_key, pair[1].clone()));
    }

    Ok(parsed)
}

/// Provenance recorded whenever reduce-only fill normalization down-clamps a venue
/// `OrderStatusReport` relative to the venue's raw `origSz - sz` executed quantity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClampedOrderReportProvenance {
    pub raw_venue_quantity: Decimal,
    pub raw_venue_filled_qty: Decimal,
    pub clamped_filled_qty: Decimal,
}

/// Thread-safe slot populated with [`HyperliquidExecutionHandle`] when the execution client is built.
#[derive(Clone, Debug, Default)]
pub struct HyperliquidExecutionHandleSlot {
    handle: Arc<RwLock<Option<HyperliquidExecutionHandle>>>,
    clamped_order_reports: Arc<DashMap<(InstrumentId, VenueOrderId), ClampedOrderReportProvenance>>,
}

impl HyperliquidExecutionHandleSlot {
    /// Creates an empty slot.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores the constructed handle in the slot.
    pub fn set(&self, handle: HyperliquidExecutionHandle) {
        *self.handle.write() = Some(handle);
    }

    /// Returns a cloned handle if the execution client has been constructed.
    #[must_use]
    pub fn get(&self) -> Option<HyperliquidExecutionHandle> {
        self.handle.read().clone()
    }

    /// Returns the shared down-clamped order report provenance map populated during reconciliation.
    #[must_use]
    pub(crate) fn clamped_order_reports_store(
        &self,
    ) -> Arc<DashMap<(InstrumentId, VenueOrderId), ClampedOrderReportProvenance>> {
        Arc::clone(&self.clamped_order_reports)
    }

    /// Returns a snapshot of all down-clamped reduce-only order reports recorded during
    /// reconciliation (`(instrument_id, venue_order_id) -> ClampedOrderReportProvenance`).
    #[must_use]
    pub fn clamped_order_reports_snapshot(
        &self,
    ) -> HashMap<(InstrumentId, VenueOrderId), ClampedOrderReportProvenance> {
        self.clamped_order_reports
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect()
    }
}

/// Committed persistence state published by the background intent database writer.
/// Maximum number of recent failed sequence ranges retained for per-order error isolation.
const MAX_FAILED_SEQ_RANGES: usize = 256;

/// Maximum number of pending `ClientOrderId -> seq` entries cached before opportunistic pruning.
const MAX_TRACKED_ORDER_SEQS: usize = 4_096;

/// Contiguous sequence range of SQLite intent writes that failed to commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedSeqRange {
    pub start_seq: u64,
    pub end_seq: u64,
    pub error: Arc<str>,
}

/// Watermark published by the background SQLite intent writer thread.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PersistenceWatermark {
    /// Highest sequence number completely processed by the writer (committed OR failed).
    pub processed_seq: u64,
    /// Highest sequence number durably committed to SQLite WAL.
    pub committed_seq: u64,
    /// Bounded history of failed sequence ranges so transient SQLite failures reject ONLY the
    /// affected orders/batches and never permanently poison subsequent recovered orders.
    pub failed_ranges: Arc<Vec<FailedSeqRange>>,
    /// If `failed_ranges` ever overflows [`MAX_FAILED_SEQ_RANGES`], any sequence `<=` this
    /// watermark conservatively fails rather than silently succeeding.
    pub evicted_failed_through_seq: u64,
}

impl PersistenceWatermark {
    fn evaluate_range(&self, start_seq: u64, end_seq: u64) -> Option<Result<(), String>> {
        if end_seq == 0 {
            return Some(Ok(()));
        }
        let start = start_seq.min(end_seq);
        if let Some(failed) = self
            .failed_ranges
            .iter()
            .rev()
            .find(|r| r.start_seq <= end_seq && r.end_seq >= start)
        {
            return Some(Err(failed.error.to_string()));
        }
        if start <= self.evicted_failed_through_seq {
            return Some(Err(
                "order intent persistence failure history overflowed; refusing dispatch".to_owned(),
            ));
        }
        if self.processed_seq >= end_seq {
            if self.committed_seq >= end_seq {
                return Some(Ok(()));
            }
            return Some(Err(
                "order intent was not durably committed to SQLite".to_owned()
            ));
        }
        None
    }

    fn evaluate_seqs(&self, seqs: &[u64]) -> Option<Result<(), String>> {
        if seqs.is_empty() {
            return Some(Err(
                "order persistence identity list is empty; refusing dispatch".to_owned(),
            ));
        }
        let mut max_seq = 0u64;
        for &seq in seqs {
            if seq == 0 {
                return Some(Err(
                    "invalid zero order persistence sequence; refusing dispatch".to_owned(),
                ));
            }
            if let Some(failed) = self
                .failed_ranges
                .iter()
                .rev()
                .find(|r| r.start_seq <= seq && r.end_seq >= seq)
            {
                return Some(Err(failed.error.to_string()));
            }
            if seq <= self.evicted_failed_through_seq {
                return Some(Err(
                    "order intent persistence failure history overflowed; refusing dispatch"
                        .to_owned(),
                ));
            }
            max_seq = max_seq.max(seq);
        }
        if self.processed_seq >= max_seq {
            if self.committed_seq >= max_seq {
                return Some(Ok(()));
            }
            return Some(Err(
                "order intent was not durably committed to SQLite".to_owned()
            ));
        }
        None
    }
}

/// Lightweight async persistence fence shared between `VeloIntentDatabase` (on `LocalSet` +
/// background writer thread) and `HyperliquidExecutionClient` (on the multi-threaded Tokio
/// runtime).
///
/// Guarantees that every order's pre-submission SQLite intent commits before its WS frame is
/// dispatched, while overlapping SQLite WAL commit with EIP-712 signing off `LocalSet` and
/// isolating transient write failures to the affected sequence range so recovered orders
/// (including `reduce-only` exits) can proceed normally.
#[derive(Clone, Debug)]
pub struct IntentPersistenceFence {
    enqueued_seq: Arc<AtomicU64>,
    rx: tokio::sync::watch::Receiver<PersistenceWatermark>,
    order_seqs: Arc<Mutex<HashMap<ClientOrderId, u64>>>,
}

/// Write-side controller owned by the dedicated background SQLite writer thread.
#[derive(Debug)]
pub struct IntentPersistenceWriter {
    tx: tokio::sync::watch::Sender<PersistenceWatermark>,
}

impl IntentPersistenceFence {
    /// Creates a matched `(fence, writer)` pair starting at sequence `0`.
    #[must_use]
    pub fn new() -> (Self, IntentPersistenceWriter) {
        let (tx, rx) = tokio::sync::watch::channel(PersistenceWatermark::default());
        let fence = Self {
            enqueued_seq: Arc::new(AtomicU64::new(0)),
            rx,
            order_seqs: Arc::new(Mutex::new(HashMap::new())),
        };
        (fence, IntentPersistenceWriter { tx })
    }

    /// Allocates the next monotonically increasing intent write sequence number.
    #[must_use]
    pub fn allocate_seq(&self) -> u64 {
        self.enqueued_seq.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Associates a `ClientOrderId` with the exact sequence number allocated by `add_order`.
    pub fn record_order_seq(&self, client_order_id: ClientOrderId, seq: u64) {
        let mut map = self.order_seqs.lock();
        if map.len() >= MAX_TRACKED_ORDER_SEQS {
            let processed = self.rx.borrow().processed_seq;
            map.retain(|_, s| *s > processed);
        }
        map.insert(client_order_id, seq);
    }

    /// Resolves and consumes the exact sequence number for EVERY order in `client_order_ids`.
    ///
    /// Strictly fail-closed: if `client_order_ids` is empty OR ANY `ClientOrderId` is missing
    /// from the persistence tracker (e.g. never recorded or previously evicted), returns `Err`
    /// instead of falling back to another order's latest committed sequence.
    pub fn resolve_order_seqs(
        &self,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<u64>, String> {
        if client_order_ids.is_empty() {
            return Err(
                "missing SQLite intent persistence tracking: empty client_order_ids".to_owned(),
            );
        }
        let mut map = self.order_seqs.lock();
        for cid in client_order_ids {
            if !map.contains_key(cid) {
                return Err(format!(
                    "missing SQLite intent persistence tracking for client_order_id {cid}; refusing dispatch"
                ));
            }
        }
        let mut seqs = Vec::with_capacity(client_order_ids.len());
        for cid in client_order_ids {
            if let Some(seq) = map.remove(cid) {
                seqs.push(seq);
            }
        }
        Ok(seqs)
    }

    /// Resolves a fail-closed [`PersistenceBarrier`] verifying every leg in `client_order_ids`.
    #[must_use]
    pub fn resolve_barrier(&self, client_order_ids: &[ClientOrderId]) -> PersistenceBarrier {
        match self.resolve_order_seqs(client_order_ids) {
            Ok(seqs) => PersistenceBarrier::for_sequences(self.clone(), seqs),
            Err(reason) => PersistenceBarrier::missing_identity(reason),
        }
    }

    /// Captures the highest intent write sequence number enqueued so far.
    #[must_use]
    pub fn current_seq(&self) -> u64 {
        self.enqueued_seq.load(Ordering::Acquire)
    }

    /// Returns the highest sequence number durably committed to SQLite WAL.
    #[must_use]
    pub fn committed_seq(&self) -> u64 {
        self.rx.borrow().committed_seq
    }

    /// Waits asynchronously until the exact sequence `target_seq` is durably committed to SQLite WAL.
    ///
    /// Returns `Err(reason)` if `target_seq` failed to persist or if the writer stopped before
    /// committing it. Transient failures at earlier sequence numbers do NOT fail `target_seq`.
    pub async fn wait_persisted(&self, target_seq: u64) -> Result<(), String> {
        self.wait_persisted_range(target_seq, target_seq).await
    }

    /// Waits asynchronously until every sequence in `start_seq..=end_seq` is durably committed to
    /// SQLite WAL.
    ///
    /// Returns `Err(reason)` if ANY sequence in `start_seq..=end_seq` failed to persist, or if the
    /// writer stops before processing `end_seq`. Failures strictly before `start_seq` do not block
    /// recovered writes in `start_seq..=end_seq`.
    pub async fn wait_persisted_range(&self, start_seq: u64, end_seq: u64) -> Result<(), String> {
        if end_seq == 0 {
            return Ok(());
        }
        {
            let state = self.rx.borrow();
            if let Some(res) = state.evaluate_range(start_seq, end_seq) {
                return res;
            }
        }
        let mut rx = self.rx.clone();
        loop {
            {
                let state = rx.borrow_and_update();
                if let Some(res) = state.evaluate_range(start_seq, end_seq) {
                    return res;
                }
            }
            if rx.changed().await.is_err() {
                let state = rx.borrow();
                if let Some(res) = state.evaluate_range(start_seq, end_seq) {
                    return res;
                }
                return Err(
                    "intent database writer stopped before committing order intent".to_owned(),
                );
            }
        }
    }
    /// Waits asynchronously until every individual sequence in `seqs` is durably committed to
    /// SQLite WAL. Strictly fails if ANY sequence failed, was evicted, or is zero.
    pub async fn wait_persisted_seqs(&self, seqs: &[u64]) -> Result<(), String> {
        {
            let state = self.rx.borrow();
            if let Some(res) = state.evaluate_seqs(seqs) {
                return res;
            }
        }
        let mut rx = self.rx.clone();
        loop {
            {
                let state = rx.borrow_and_update();
                if let Some(res) = state.evaluate_seqs(seqs) {
                    return res;
                }
            }
            if rx.changed().await.is_err() {
                let state = rx.borrow();
                if let Some(res) = state.evaluate_seqs(seqs) {
                    return res;
                }
                return Err(
                    "intent database writer stopped before committing order intent".to_owned(),
                );
            }
        }
    }
}

#[derive(Clone, Debug)]
enum BarrierTarget {
    /// Every sequence in `seqs` must be durably committed to SQLite WAL; once verified,
    /// `verified` latches to `true` across all clones (un-evictable durability proof).
    Sequences {
        fence: IntentPersistenceFence,
        seqs: Arc<[u64]>,
        verified: Arc<AtomicBool>,
    },
    /// Already restored from SQLite on disk during startup recovery.
    AlreadyVerified,
    /// Fail-closed: one or more order identities lacked a persistence sequence mapping.
    MissingIdentity(Arc<str>),
}

/// Three-state persistence barrier distinguishing:
/// 1. Confirmed durable commit (with un-evictable verified proof latch across clones),
/// 2. Confirmed write failure (explicit error),
/// 3. Missing/unknown CID identity (fail-closed rejection, never substituting another order's seq).
#[derive(Clone, Debug)]
pub struct PersistenceBarrier {
    target: BarrierTarget,
}

impl PersistenceBarrier {
    /// Creates a new unverified barrier guarding the contiguous range `start_seq..=end_seq`.
    #[must_use]
    pub fn new(fence: IntentPersistenceFence, start_seq: u64, end_seq: u64) -> Self {
        if end_seq == 0 {
            return Self::already_verified();
        }
        let start = start_seq.min(end_seq);
        let end = start_seq.max(end_seq);
        let seqs: Vec<u64> = (start..=end).collect();
        Self::for_sequences(fence, seqs)
    }

    /// Creates a new unverified barrier guarding every exact sequence in `seqs`.
    #[must_use]
    pub fn for_sequences(fence: IntentPersistenceFence, seqs: Vec<u64>) -> Self {
        if seqs.is_empty() {
            return Self::missing_identity(
                "missing SQLite intent persistence tracking: empty sequence set",
            );
        }
        Self {
            target: BarrierTarget::Sequences {
                fence,
                seqs: Arc::from(seqs),
                verified: Arc::new(AtomicBool::new(false)),
            },
        }
    }

    /// Creates a fail-closed barrier for missing/evicted CID persistence tracking.
    #[must_use]
    pub fn missing_identity(reason: impl Into<String>) -> Self {
        Self {
            target: BarrierTarget::MissingIdentity(Arc::from(reason.into())),
        }
    }

    /// Creates a barrier for intents already restored from SQLite on disk during startup recovery.
    #[must_use]
    pub fn already_verified() -> Self {
        Self {
            target: BarrierTarget::AlreadyVerified,
        }
    }

    /// Returns `true` if this barrier has already been verified as durably committed to SQLite.
    #[must_use]
    pub fn is_verified(&self) -> bool {
        match &self.target {
            BarrierTarget::Sequences { verified, .. } => verified.load(Ordering::Acquire),
            BarrierTarget::AlreadyVerified => true,
            BarrierTarget::MissingIdentity(_) => false,
        }
    }

    /// Waits until every guarded order leg is durably committed to SQLite WAL, latching
    /// `verified = true` upon success, or returning `Err` on failure or missing identity.
    pub async fn wait(&self) -> Result<(), String> {
        match &self.target {
            BarrierTarget::AlreadyVerified => Ok(()),
            BarrierTarget::MissingIdentity(reason) => Err(reason.to_string()),
            BarrierTarget::Sequences {
                fence,
                seqs,
                verified,
            } => {
                if verified.load(Ordering::Acquire) {
                    return Ok(());
                }
                fence.wait_persisted_seqs(seqs).await?;
                verified.store(true, Ordering::Release);
                Ok(())
            }
        }
    }
}

impl IntentPersistenceWriter {
    /// Advances the durable watermark after a SQLite transaction commits.
    pub fn mark_committed(&self, seq: u64) {
        self.tx.send_modify(|state| {
            if seq > state.processed_seq {
                state.processed_seq = seq;
            }
            if seq > state.committed_seq {
                state.committed_seq = seq;
            }
        });
    }

    /// Records a persistence failure for the exact sequence range `start_seq..=end_seq`,
    /// unblocking waiting orders in that range with an explicit error while allowing subsequent
    /// recovered writes (`seq > end_seq`) to commit and pass the fence normally.
    pub fn mark_failed_range(&self, start_seq: u64, end_seq: u64, error: impl Into<String>) {
        let start = start_seq.min(end_seq);
        let end = start_seq.max(end_seq);
        let msg: Arc<str> = Arc::from(error.into());
        self.tx.send_modify(|state| {
            if end > state.processed_seq {
                state.processed_seq = end;
            }
            let ranges = Arc::make_mut(&mut state.failed_ranges);
            ranges.push(FailedSeqRange {
                start_seq: start,
                end_seq: end,
                error: Arc::clone(&msg),
            });
            while ranges.len() > MAX_FAILED_SEQ_RANGES {
                let evicted = ranges.remove(0);
                state.evicted_failed_through_seq =
                    state.evicted_failed_through_seq.max(evicted.end_seq);
            }
        });
    }

    /// Marks persistence as failed for a single sequence number `failed_seq`.
    pub fn mark_failed(&self, failed_seq: u64, error: impl Into<String>) {
        self.mark_failed_range(failed_seq, failed_seq, error);
    }
}

/// Velo runtime hooks passed to [`crate::execution::HyperliquidExecutionClient::new_with_velo`]
/// and [`crate::factories::HyperliquidExecutionClientFactory::with_velo_config`].
#[derive(Clone, Debug)]
pub struct HyperliquidExecutionVeloConfig {
    /// Shared WebSocket in-flight action concurrency limit (default: 24).
    pub action_limit: usize,
    /// Shared `connection` / `recovery` / `opening` gates.
    pub gates: HyperliquidExecutionGates,
    /// Slot populated with the live handle when the execution client is constructed.
    pub handle_slot: HyperliquidExecutionHandleSlot,
    /// If `true`, `connect()` opens `recovery` automatically once initial WS + account setup completes.
    /// Set to `false` when an external host (like `LiveNodeHost`) opens `recovery` only after
    /// `perform_startup_reconciliation()` succeeds.
    pub auto_open_recovery_on_connect: bool,
    /// Optional async persistence fence ensuring pre-submission SQLite order intents commit
    /// before the signed WS action frame is dispatched to the venue.
    pub intent_persistence_fence: Option<IntentPersistenceFence>,
    /// Optional default order TTL in milliseconds translated to Hyperliquid `expiresAfter`.
    pub default_order_ttl_ms: Option<u64>,
}

impl Default for HyperliquidExecutionVeloConfig {
    fn default() -> Self {
        Self {
            action_limit: DEFAULT_WS_ACTION_LIMIT,
            gates: HyperliquidExecutionGates::new(),
            handle_slot: HyperliquidExecutionHandleSlot::new(),
            auto_open_recovery_on_connect: true,
            intent_persistence_fence: None,
            default_order_ttl_ms: None,
        }
    }
}

/// Market-data health gates for [`crate::data::HyperliquidDataClient`].
#[derive(Clone, Debug)]
pub struct HyperliquidDataGates {
    /// Global market-data WebSocket readiness gate.
    pub market: OrderGate,
    /// Per-instrument freshness gates (closed on stale stream or disconnect, opened on fresh data).
    instruments: Arc<DashMap<InstrumentId, OrderGate>>,
    /// Tracks whether the market-data socket is currently connected.
    connected: Arc<AtomicBool>,
}

impl Default for HyperliquidDataGates {
    fn default() -> Self {
        Self::new()
    }
}

impl HyperliquidDataGates {
    /// Creates a new data gate tracker (initially closed until connected).
    #[must_use]
    pub fn new() -> Self {
        Self {
            market: OrderGate::new(OrderDenial::MarketDisconnected),
            instruments: Arc::new(DashMap::new()),
            connected: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Returns (or creates) the freshness [`OrderGate`] for a specific instrument.
    #[must_use]
    pub fn instrument_gate(&self, instrument_id: InstrumentId) -> OrderGate {
        self.instruments
            .entry(instrument_id)
            .or_insert_with(|| {
                let gate = OrderGate::new(OrderDenial::MarketDisconnected);
                if self.connected.load(std::sync::atomic::Ordering::Acquire) {
                    gate.open(gate.state().generation);
                }
                gate
            })
            .clone()
    }

    /// Marks the data WebSocket connected.
    pub fn mark_connected(&self) {
        self.connected
            .store(true, std::sync::atomic::Ordering::Release);
        self.market.open(self.market.state().generation);
    }

    /// Marks the data WebSocket disconnected, closing global and per-instrument gates.
    pub fn mark_disconnected(&self) {
        self.connected
            .store(false, std::sync::atomic::Ordering::Release);
        self.market.close();
        for entry in self.instruments.iter() {
            entry.value().close();
        }
    }

    /// Marks an instrument's market stream stale, closing its freshness gate.
    pub fn mark_instrument_stale(&self, instrument_id: InstrumentId) {
        self.instrument_gate(instrument_id).close();
    }

    /// Marks an instrument's market stream fresh when a new market message arrives.
    pub fn mark_instrument_fresh(&self, instrument_id: InstrumentId) {
        if self.connected.load(std::sync::atomic::Ordering::Acquire) {
            let gate = self.instrument_gate(instrument_id);
            gate.open(gate.state().generation);
        }
    }
}

/// Handle populated when [`crate::data::HyperliquidDataClient`] is constructed.
#[derive(Clone, Debug)]
pub struct HyperliquidDataHandle {
    pub gates: HyperliquidDataGates,
    pub http_client: HyperliquidHttpClient,
    pub environment: HyperliquidEnvironment,
}

/// Thread-safe slot populated with [`HyperliquidDataHandle`] when the data client is built.
#[derive(Clone, Debug, Default)]
pub struct HyperliquidDataHandleSlot(Arc<RwLock<Option<HyperliquidDataHandle>>>);

impl HyperliquidDataHandleSlot {
    /// Creates an empty slot.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores the constructed handle in the slot.
    pub fn set(&self, handle: HyperliquidDataHandle) {
        *self.0.write() = Some(handle);
    }

    /// Returns a cloned handle if the data client has been constructed.
    #[must_use]
    pub fn get(&self) -> Option<HyperliquidDataHandle> {
        self.0.read().clone()
    }
}

/// Velo runtime hooks passed to [`crate::data::HyperliquidDataClient::new_with_velo`]
/// and [`crate::factories::HyperliquidDataClientFactory::with_velo_config`].
#[derive(Clone, Debug, Default)]
pub struct HyperliquidDataVeloConfig {
    pub gates: HyperliquidDataGates,
    pub handle_slot: HyperliquidDataHandleSlot,
}

/// Returns `true` when `params` requests whole-position dynamic TP/SL (`close_position = true`).
#[must_use]
pub fn is_close_position_params(params: Option<&Params>) -> bool {
    let Some(params) = params else {
        return false;
    };
    if params.get_bool(PARAMS_CLOSE_POSITION) == Some(true) {
        return true;
    }
    params
        .get_str(PARAMS_CLOSE_POSITION)
        .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
}

/// Parses an optional explicit Hyperliquid grouping override from command `params`.
#[must_use]
pub fn requested_grouping(params: Option<&Params>) -> Option<HyperliquidExchangeGrouping> {
    let raw = params?.get_str(PARAMS_GROUPING)?;
    match raw {
        "na" | "Na" => Some(HyperliquidExchangeGrouping::Na),
        "normalTpsl" | "NormalTpsl" => Some(HyperliquidExchangeGrouping::NormalTpsl),
        "positionTpsl" | "PositionTpsl" => Some(HyperliquidExchangeGrouping::PositionTpsl),
        _ => None,
    }
}

/// Applies whole-position (`sz="0"`) semantics to a Hyperliquid order request when
/// [`PARAMS_CLOSE_POSITION`] is requested.
///
/// # Errors
///
/// Returns an error if the order is not a reduce-only conditional trigger order.
pub fn apply_close_position_semantics(
    order: &OrderAny,
    request: &mut HyperliquidExchangePlaceOrderRequest,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        order.is_reduce_only(),
        "Whole-position TP/SL ({PARAMS_CLOSE_POSITION}) requires reduce_only=true"
    );
    anyhow::ensure!(
        matches!(
            order.order_type(),
            OrderType::StopMarket
                | OrderType::StopLimit
                | OrderType::MarketIfTouched
                | OrderType::LimitIfTouched
        ),
        "Whole-position TP/SL ({PARAMS_CLOSE_POSITION}) requires a conditional trigger order, got {:?}",
        order.order_type()
    );
    request.size = Decimal::ZERO;
    Ok(())
}

/// Protection leg kind parsed from Hyperliquid `frontendOpenOrders`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HyperliquidPositionProtectionKind {
    StopLoss,
    TakeProfit,
}

/// Whole-position protection order recognized from `frontendOpenOrders(isPositionTpsl)`.
#[derive(Clone, Debug)]
pub struct HyperliquidPositionProtectionOrder {
    pub kind: HyperliquidPositionProtectionKind,
    pub oid: u64,
    pub trigger: Price,
    /// Remaining venue size. Zero denotes Hyperliquid's dynamic whole-position size.
    pub quantity: Quantity,
    pub cloid: Option<String>,
    pub is_market: bool,
    pub is_position_tpsl: bool,
    pub report: OrderStatusReport,
}

/// Parses whole-position TP/SL orders from a `frontendOpenOrders` JSON payload.
///
/// Recognizes orders flagged with `isPositionTpsl: true` (with `origSz == 0`) as well as
/// any order whose `cloid` appears in `full_position_cloids`.
///
/// # Errors
///
/// Returns an error if the venue snapshot is malformed or violates expected invariants.
pub fn parse_frontend_position_tpsl_orders(
    response: Value,
    instrument: &dyn Instrument,
    account_id: AccountId,
    exit_side: OrderSide,
    full_position_cloids: &HashSet<String>,
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<HyperliquidPositionProtectionOrder>> {
    let Value::Array(rows) = response else {
        anyhow::bail!("Hyperliquid open orders response is not an array");
    };
    let coin = instrument.raw_symbol();
    let venue_side = match exit_side {
        OrderSide::Buy => "B",
        OrderSide::Sell => "A",
    };
    let mut orders = Vec::new();
    let mut oids = HashSet::new();

    for row in rows {
        let order_coin = row["coin"]
            .as_str()
            .context("An open order is missing its instrument")?;
        if order_coin != coin.as_str() {
            continue;
        }
        let tracked = row["cloid"]
            .as_str()
            .is_some_and(|cloid| full_position_cloids.contains(cloid));
        let is_position_tpsl = match row["isPositionTpsl"].as_bool() {
            Some(flag) => flag,
            None if tracked => true,
            None => anyhow::bail!("An open order is missing its isPositionTpsl flag"),
        };
        if !tracked && !is_position_tpsl {
            continue;
        }
        match row["side"].as_str() {
            Some(side @ ("A" | "B")) if side == venue_side => {}
            Some("A" | "B") => continue,
            _ => anyhow::bail!("A position TP/SL has an invalid side"),
        }
        let pending_reduce_only = row["isTrigger"].as_bool() == Some(true)
            && row["reduceOnly"].as_bool() == Some(true)
            && row["triggerActivated"].as_bool() != Some(true);
        let order: WsBasicOrderData =
            serde_json::from_value(row).context("Malformed position TP/SL order")?;
        if !tracked && !order.orig_sz.is_zero() {
            continue;
        }
        anyhow::ensure!(
            pending_reduce_only,
            "A position protection order is no longer a pending reduce-only trigger"
        );
        let (kind, is_market) = match order.order_type.as_deref() {
            Some("Stop Market") => (HyperliquidPositionProtectionKind::StopLoss, true),
            Some("Stop Limit") => (HyperliquidPositionProtectionKind::StopLoss, false),
            Some("Take Profit Market") => (HyperliquidPositionProtectionKind::TakeProfit, true),
            Some("Take Profit Limit") => (HyperliquidPositionProtectionKind::TakeProfit, false),
            _ => anyhow::bail!("A position TP/SL has an unknown trigger order type"),
        };
        anyhow::ensure!(
            order.oid != 0
                && oids.insert(order.oid)
                && order.timestamp.checked_mul(1_000_000).is_some(),
            "A position TP/SL has a missing, duplicate, or invalid venue identifier or timestamp"
        );
        if let Some(cloid) = &order.cloid {
            Cloid::from_hex(cloid).map_err(|e| anyhow::anyhow!("Invalid CLOID: {e}"))?;
        }
        let trigger_decimal = order
            .trigger_px
            .filter(|price| price.is_sign_positive() && !price.is_zero())
            .context("A position TP/SL is missing its positive trigger price")?;
        let trigger = Price::from_decimal_dp(trigger_decimal, instrument.price_precision())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        anyhow::ensure!(
            trigger.as_decimal() == trigger_decimal,
            "A position TP/SL trigger is outside the instrument price precision"
        );
        anyhow::ensure!(
            order.orig_sz >= order.sz && !(order.sz.is_zero() && !order.orig_sz.is_zero()),
            "A position TP/SL has an inconsistent remaining size"
        );
        let quantity = Quantity::from_decimal_dp(order.sz, instrument.size_precision())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        anyhow::ensure!(
            quantity.as_decimal() == order.sz,
            "A position TP/SL size is outside the instrument precision"
        );
        let report = parse_order_status_report_from_basic(
            &order,
            &HyperliquidOrderStatus::Open,
            instrument,
            account_id,
            ts_init,
        )
        .context("Could not interpret position TP/SL")?
        .with_trigger_type(TriggerType::MarkPrice);

        orders.push(HyperliquidPositionProtectionOrder {
            kind,
            oid: order.oid,
            trigger,
            quantity,
            cloid: order.cloid,
            is_market,
            is_position_tpsl,
            report,
        });
    }

    Ok(orders)
}

/// Converts a Nautilus [`OrderType::TrailingStopMarket`] order into a
/// [`HyperliquidExchangeAction::TrailingStop`] wire action.
///
/// # Errors
///
/// Returns an error if the instrument is not a perpetual, the order is not a
/// `TrailingStopMarket`, or retracement/activation parameters are invalid.
pub fn build_trailing_stop_action(
    order: &OrderAny,
    asset: u32,
    price_decimals: Option<u8>,
    normalize_prices: bool,
    params: Option<&Params>,
) -> anyhow::Result<HyperliquidExchangeAction> {
    let instrument_id = order.instrument_id();
    let symbol = instrument_id.symbol.as_str();
    let product_type = HyperliquidProductType::from_symbol(symbol).map_err(|_| {
        anyhow::anyhow!("Unsupported instrument symbol for trailing stop: {symbol}")
    })?;
    anyhow::ensure!(
        product_type == HyperliquidProductType::Perp,
        "Trailing stops require a perpetual market"
    );

    let OrderAny::TrailingStopMarket(trailing) = order else {
        anyhow::bail!(
            "Expected TrailingStopMarket order, got {:?}",
            order.order_type()
        );
    };

    let size = order.quantity().as_decimal().normalize();
    anyhow::ensure!(
        size.is_sign_positive() && !size.is_zero(),
        "Trailing stop size must be positive"
    );

    let retracement = if let Some(pct_str) =
        params.and_then(|p| p.get_str(PARAMS_TRAILING_RETRACEMENT_PCT))
    {
        let pct =
            Decimal::from_str_exact(pct_str).context("Invalid trailing_retracement_pct decimal")?;
        anyhow::ensure!(
            pct.is_sign_positive() && !pct.is_zero(),
            "Trailing retracement percentage must be positive"
        );
        HyperliquidTrailingRetracement::Percent(pct.normalize())
    } else if let Some(px_str) = params.and_then(|p| p.get_str(PARAMS_TRAILING_RETRACEMENT_PX)) {
        let px =
            Decimal::from_str_exact(px_str).context("Invalid trailing_retracement_px decimal")?;
        anyhow::ensure!(
            px.is_sign_positive() && !px.is_zero(),
            "Trailing retracement price must be positive"
        );
        let wire_px = normalize_or_validate_wire_price(
            px,
            "Trailing retracement",
            price_decimals,
            normalize_prices,
        )?;
        HyperliquidTrailingRetracement::Price(wire_px)
    } else {
        match trailing.trailing_offset_type {
            TrailingOffsetType::BasisPoints => {
                let pct = trailing.trailing_offset / Decimal::from(100);
                anyhow::ensure!(
                    pct.is_sign_positive() && !pct.is_zero(),
                    "Trailing retracement percentage must be positive"
                );
                HyperliquidTrailingRetracement::Percent(pct.normalize())
            }
            TrailingOffsetType::Price => {
                anyhow::ensure!(
                    trailing.trailing_offset.is_sign_positive()
                        && !trailing.trailing_offset.is_zero(),
                    "Trailing retracement price must be positive"
                );
                let wire_px = normalize_or_validate_wire_price(
                    trailing.trailing_offset,
                    "Trailing retracement",
                    price_decimals,
                    normalize_prices,
                )?;
                HyperliquidTrailingRetracement::Price(wire_px)
            }
            other => {
                anyhow::bail!(
                    "Unsupported trailing offset type for Hyperliquid trailing stop: {other:?}"
                );
            }
        }
    };

    let activation_px = trailing
        .activation_price
        .map(|price| {
            anyhow::ensure!(
                price.is_positive(),
                "Trailing activation price must be positive"
            );
            normalize_or_validate_wire_price(
                price.as_decimal(),
                "Trailing activation price",
                price_decimals,
                normalize_prices,
            )
        })
        .transpose()?;

    Ok(HyperliquidExchangeAction::TrailingStop {
        asset,
        is_buy: order.order_side() == OrderSide::Buy,
        size,
        reduce_only: order.is_reduce_only(),
        retracement,
        activation_px,
    })
}

/// Outcome parsed from a Hyperliquid `trailingStop` exchange response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrailingStopResponseOutcome {
    /// Venue accepted the trailing stop and returned its positive venue order ID.
    Accepted(u64),
    /// Venue definitively rejected the trailing stop.
    Rejected(String),
    /// Response lacked a definitive OID or rejection message; reconcile before retrying.
    Ambiguous(String),
}

/// Extracts the acceptance OID or rejection message from a `trailingStop` exchange response.
#[must_use]
pub fn parse_trailing_stop_response(
    response: &HyperliquidExchangeResponse,
) -> TrailingStopResponseOutcome {
    match response {
        HyperliquidExchangeResponse::Status { status, response }
            if status == RESPONSE_STATUS_OK && response["type"] == "trailingStop" =>
        {
            let data = &response["data"];
            let error = data.get("error").or_else(|| data["status"].get("error"));
            match (data.get("oid"), error) {
                (Some(oid), None) => match oid.as_u64().filter(|id| *id > 0) {
                    Some(id) => TrailingStopResponseOutcome::Accepted(id),
                    None => TrailingStopResponseOutcome::Ambiguous(
                        "Hyperliquid trailing stop returned a non-positive order ID".to_string(),
                    ),
                },
                (None, Some(err)) => match err.as_str().filter(|msg| !msg.is_empty()) {
                    Some(msg) => TrailingStopResponseOutcome::Rejected(msg.to_string()),
                    None => TrailingStopResponseOutcome::Ambiguous(
                        "Hyperliquid trailing stop returned an empty error".to_string(),
                    ),
                },
                _ => TrailingStopResponseOutcome::Ambiguous(
                    "Hyperliquid trailing stop returned an unexpected response shape".to_string(),
                ),
            }
        }
        HyperliquidExchangeResponse::Error { error } => {
            TrailingStopResponseOutcome::Rejected(error.clone())
        }
        other => TrailingStopResponseOutcome::Ambiguous(format!(
            "Unexpected Hyperliquid trailing stop response: {other:?}"
        )),
    }
}
