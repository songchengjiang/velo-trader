//! Hyperliquid [`VenuePlugin`] and [`VenueExtension`] implementation.
//!
//! Bridges `vendor/nautilus-hyperliquid` into Velo's multi-venue plugin contract while
//! sharing the exact same WebSocket connection, 24-slot `ActionWriter`, and `OrderGate`s
//! between standard Nautilus `TradingCommand`s and Hyperliquid extension actions.

mod open_orders;

use std::{cmp::Reverse, collections::HashSet, num::NonZeroU32, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::{
    FutureExt,
    stream::{self, StreamExt},
};
use nautilus_core::{string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_hyperliquid::{
    common::{
        consts::{HYPERLIQUID, HYPERLIQUID_VENUE},
        converters::hyperliquid_time_in_force_to_nautilus,
        enums::{
            HyperliquidEnvironment, HyperliquidInfoRequestType, HyperliquidLeverageType,
            HyperliquidTimeInForce, HyperliquidTwapStatus,
        },
        parse::{millis_to_nanos, parse_trigger_order_type, parse_trigger_order_type_label},
    },
    config::{HyperliquidBookFeed, HyperliquidDataClientConfig, HyperliquidExecutionClientConfig},
    factories::{HyperliquidVeloDataClientFactory, HyperliquidVeloExecutionClientFactory},
    http::{
        client::HyperliquidHttpClient,
        error::Error as HyperliquidError,
        models::{
            ClearinghouseState, HyperliquidExchangeAction, HyperliquidExchangeCancelOrderRequest,
            HyperliquidExchangeResponse, HyperliquidExchangeTwapRequest, RESPONSE_STATUS_OK,
        },
        parse::parse_position_status_report,
        query::{
            ActiveAssetDataParams, InfoRequest, InfoRequestParams, OpenOrdersParams,
            UserTimeRangeParams,
        },
    },
    velo::{
        HyperliquidDataGates, HyperliquidDataHandleSlot, HyperliquidDataVeloConfig,
        HyperliquidExecutionGates, HyperliquidExecutionHandle, HyperliquidExecutionHandleSlot,
        HyperliquidExecutionVeloConfig, HyperliquidPositionProtectionKind, MAX_LEVERAGE_INFO_KEY,
        parse_frontend_position_tpsl_orders,
    },
    websocket::{
        OrderGate, OrderGuard, messages::WsTwapHistoryData, parse::parse_ws_twap_history_row,
    },
};
use nautilus_live::node::{LiveNodeBuilder, config::RoutingConfig};
use nautilus_model::{
    data::QuoteTick,
    enums::{AccountType, OmsType, OrderSide, OrderType, TimeInForce},
    identifiers::{AccountId, InstrumentId, Symbol, Venue},
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport},
    types::{Currency, Money, Price, Quantity, fixed::FIXED_PRECISION, money::MoneyRaw},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::time::timeout;
use velo_venues_core::build_hyperliquid_simulated_venue;

use crate::{
    credentials::{VenueCredentials, VenueEnvironment},
    error::{VenueError, VenueResult},
    extension::{
        EmergencyOpenOrdersSnapshot, VenueActiveAssetData, VenueExtension, VenueFundingPayment,
        VenueMarginMode, VenueOpenOrder, VenuePositionDetails, VenuePositionProtectionKind,
        VenuePositionProtectionOrder, VenuePositionSnapshot, VenueTwapHistoryEntry,
        VenueTwapParams, VenueTwapStatus,
    },
    plugin::{
        BookFeedMode, SimulatedVenueConfig, SimulatedVenueOptions, VenueLiveOptions,
        VenueLiveRegistration, VenuePlugin,
    },
};

const USDC_MICRO_PRECISION: u8 = 6;
const MIN_TWAP_MINUTES: u32 = 5;
const MAX_TWAP_MINUTES: u32 = 7 * 24 * 60;
const RECENT_TWAP_LIMIT: usize = 50;
const OPEN_PROTECTION_TIMEOUT: Duration = Duration::from_secs(4);
const OPEN_ORDERS_MAX_CONCURRENCY: usize = 16;
const OPEN_ORDERS_DEX_TIMEOUT: Duration = Duration::from_secs(6);
/// Bounded concurrency for multi-dex Hyperliquid Info queries (avoids burst 429s while keeping
/// multi-dex sweeps well within reconciliation budgets).
const MAX_DEX_QUERY_CONCURRENCY: usize = 16;
/// Per-dex timeout for individual clearinghouse HTTP requests so one hanging or degraded HIP-3
/// dex cannot stall the entire reconciliation sweep.
const PER_DEX_QUERY_TIMEOUT: Duration = Duration::from_secs(6);
/// When the number of loaded perpetual clearinghouse dexes is at or below this threshold, query
/// all dexes directly via bounded-concurrent HTTP `clearinghouseState`. Above this threshold
/// (e.g. Hyperliquid testnet with 295+ permissionless HIP-3 dexes), fetch an authoritative
/// single-shot WebSocket `allDexsClearinghouseState` snapshot first, falling back fail-closed to
/// a full bounded-concurrent HTTP sweep across EVERY in-scope dex (never pruning via history).
const DIRECT_CLEARINGHOUSE_SWEEP_THRESHOLD: usize = 16;
/// Timeout for a single-shot WebSocket `allDexsClearinghouseState` snapshot before falling back
/// to a full bounded-concurrent HTTP `clearinghouseState` sweep.
const ALL_DEXS_WS_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(4);
const VAULT_TOKEN_PREFIX: &str = "vntls:";
/// Hyperliquid exchange plugin implementing [`VenuePlugin`].
#[derive(Clone, Debug, Default)]
pub struct HyperliquidPlugin;

impl HyperliquidPlugin {
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl VenuePlugin for HyperliquidPlugin {
    fn venue(&self) -> Venue {
        *HYPERLIQUID_VENUE
    }

    fn default_oms_type(&self) -> OmsType {
        OmsType::Netting
    }

    fn default_account_type(&self) -> AccountType {
        AccountType::Margin
    }

    fn register_live_clients(
        &self,
        builder: LiveNodeBuilder,
        creds: Option<&VenueCredentials>,
        opts: &VenueLiveOptions,
    ) -> VenueResult<VenueLiveRegistration> {
        let hl_env = match opts.environment {
            VenueEnvironment::Mainnet => HyperliquidEnvironment::Mainnet,
            VenueEnvironment::Testnet | VenueEnvironment::Paper => HyperliquidEnvironment::Testnet,
        };
        let account_id = opts
            .account_id
            .unwrap_or_else(|| AccountId::from("HYPERLIQUID-001"));

        let data_gates = HyperliquidDataGates::new();
        let data_handle_slot = HyperliquidDataHandleSlot::new();
        let data_velo = HyperliquidDataVeloConfig {
            gates: data_gates.clone(),
            handle_slot: data_handle_slot.clone(),
        };

        let book_feed = match opts.book_feed {
            BookFeedMode::Snapshot => HyperliquidBookFeed::L2Book,
            BookFeedMode::Compact => HyperliquidBookFeed::L2,
        };

        let data_cfg = HyperliquidDataClientConfig::builder()
            .environment(hl_env)
            .book_feed(book_feed)
            .stale_stream_recovery_enabled(true)
            .maybe_base_url_http(opts.base_url_http.clone())
            .maybe_base_url_ws(opts.base_url_ws.clone())
            .build();

        let routing = RoutingConfig {
            default: false,
            venues: Some(vec![HYPERLIQUID.to_string()]),
        };

        let mut builder = builder.add_data_client_with_routing(
            Some(HYPERLIQUID.to_string()),
            Box::new(HyperliquidVeloDataClientFactory::new(data_velo)),
            Box::new(data_cfg),
            routing.clone(),
        )?;

        let exec_gates = HyperliquidExecutionGates::new();
        let exec_handle_slot = HyperliquidExecutionHandleSlot::new();
        let mut resolved_account_address = None;

        if opts.connect_execution {
            let creds = creds.ok_or_else(|| VenueError::Credentials {
                venue: *HYPERLIQUID_VENUE,
                message: "Hyperliquid live execution requires credentials".to_owned(),
            })?;
            resolved_account_address = creds.account_address.clone();

            let exec_cfg = HyperliquidExecutionClientConfig::builder()
                .account_id(account_id)
                .environment(hl_env)
                .private_key(SecretString::from(creds.api_secret.clone()))
                .normalize_prices(opts.normalize_prices)
                .include_builder_attribution(opts.include_builder_attribution)
                .ws_post_timeout_secs(opts.ws_post_timeout_secs)
                .maybe_scheduled_cancel_timeout_secs(opts.scheduled_cancel_timeout_secs)
                .maybe_account_address(creds.account_address.clone())
                .maybe_vault_address(creds.vault_address.clone())
                .maybe_base_url_http(opts.base_url_http.clone())
                .maybe_base_url_ws(opts.base_url_ws.clone())
                .maybe_base_url_exchange(opts.base_url_exchange.clone())
                .build();

            let exec_velo = HyperliquidExecutionVeloConfig {
                action_limit: opts.ws_action_limit,
                gates: exec_gates.clone(),
                handle_slot: exec_handle_slot.clone(),
                auto_open_recovery_on_connect: opts.auto_open_recovery_on_connect,
                intent_persistence_fence: opts.intent_persistence_fence.clone(),
                default_order_ttl_ms: opts.default_order_ttl_ms,
            };

            builder = builder.add_exec_client_with_routing(
                Some(HYPERLIQUID.to_string()),
                Box::new(HyperliquidVeloExecutionClientFactory::new(exec_velo)),
                Box::new(exec_cfg),
                routing,
            )?;
        }

        let fallback_http = build_fallback_http(hl_env, opts.base_url_http.as_deref())?;
        let extension = Arc::new(HyperliquidExtension {
            order_feed: Arc::default(),
            environment: hl_env,
            exec_handle_slot,
            data_handle_slot,
            exec_gates: opts.connect_execution.then(|| exec_gates.clone()),
            data_gates: data_gates.clone(),
            fallback_http,
        });

        Ok(VenueLiveRegistration {
            builder,
            extension,
            account_id,
            account_address: resolved_account_address,
            connection_gate: opts
                .connect_execution
                .then(|| exec_gates.connection.clone()),
            recovery_gate: opts.connect_execution.then(|| exec_gates.recovery.clone()),
            opening_gate: opts.connect_execution.then(|| exec_gates.opening.clone()),
            market_gate: Some(data_gates.market),
        })
    }

    fn build_simulated_venue(
        &self,
        opts: &SimulatedVenueOptions,
    ) -> VenueResult<SimulatedVenueConfig> {
        build_hyperliquid_simulated_venue(opts)
            .map_err(|error| VenueError::invalid_input("invalid_leverage", error.to_string()))
    }
}

fn build_fallback_http(
    environment: HyperliquidEnvironment,
    base_url_http: Option<&str>,
) -> VenueResult<HyperliquidHttpClient> {
    let mut client =
        HyperliquidHttpClient::new(environment, 10, None).map_err(|e| VenueError::Transport {
            venue: *HYPERLIQUID_VENUE,
            message: format!("Failed to construct Hyperliquid HTTP client: {e}"),
        })?;
    if let Some(url) = base_url_http {
        client.set_base_info_url(url.to_owned());
    }
    Ok(client)
}

/// Hyperliquid implementation of [`VenueExtension`].
///
/// Backed by [`HyperliquidExecutionHandleSlot`] so every extension action (`UpdateLeverage`,
/// `UpdateIsolatedMargin`, `TwapPlace`, `TwapCancel`) executes over the exact same WebSocket
/// connection, 24-slot `ActionWriter`, and `OrderGate`s as standard orders.
#[derive(Clone, Debug)]
pub struct HyperliquidExtension {
    order_feed: Arc<open_orders::SnapshotFeed>,
    environment: HyperliquidEnvironment,
    exec_handle_slot: HyperliquidExecutionHandleSlot,
    data_handle_slot: HyperliquidDataHandleSlot,
    exec_gates: Option<HyperliquidExecutionGates>,
    data_gates: HyperliquidDataGates,
    fallback_http: HyperliquidHttpClient,
}

impl HyperliquidExtension {
    /// Creates an extension directly from an existing handle slot (useful in unit/integration tests).
    #[must_use]
    pub fn from_slots(
        environment: HyperliquidEnvironment,
        exec_handle_slot: HyperliquidExecutionHandleSlot,
        data_handle_slot: HyperliquidDataHandleSlot,
        exec_gates: Option<HyperliquidExecutionGates>,
        data_gates: HyperliquidDataGates,
        fallback_http: HyperliquidHttpClient,
    ) -> Self {
        Self {
            order_feed: Arc::default(),
            environment,
            exec_handle_slot,
            data_handle_slot,
            exec_gates,
            data_gates,
            fallback_http,
        }
    }

    /// Returns the Hyperliquid network environment (`Mainnet` or `Testnet`).
    #[must_use]
    pub const fn environment(&self) -> HyperliquidEnvironment {
        self.environment
    }

    /// Returns the live execution handle if the execution client has been built.
    #[must_use]
    pub fn execution_handle(&self) -> Option<HyperliquidExecutionHandle> {
        self.exec_handle_slot.get()
    }

    fn require_exec_handle(&self) -> VenueResult<HyperliquidExecutionHandle> {
        self.exec_handle_slot
            .get()
            .ok_or_else(|| VenueError::NotConnected {
                venue: *HYPERLIQUID_VENUE,
                detail: "Hyperliquid execution handle is not initialized".to_owned(),
            })
    }

    fn http_client(&self) -> HyperliquidHttpClient {
        if let Some(handle) = self.exec_handle_slot.get() {
            return handle.http_client;
        }
        if let Some(handle) = self.data_handle_slot.get() {
            return handle.http_client;
        }
        self.fallback_http.clone()
    }

    fn asset_index(
        handle: &HyperliquidExecutionHandle,
        instrument: &InstrumentAny,
    ) -> VenueResult<u32> {
        if let Some(index) = handle
            .http_client
            .get_asset_index(instrument.id().symbol.as_str())
        {
            return Ok(index);
        }
        if let Some(index) = instrument
            .info()
            .and_then(|info| {
                info.get_u64(nautilus_hyperliquid::common::consts::ASSET_INDEX_INFO_KEY)
            })
            .and_then(|v| u32::try_from(v).ok())
        {
            return Ok(index);
        }
        Err(VenueError::invalid_input(
            "asset_not_found",
            format!("Asset index unavailable for {}", instrument.id()),
        ))
    }

    fn dex_for_instrument(instrument: &InstrumentAny) -> Option<String> {
        let raw = instrument.raw_symbol();
        perp_dex_from_coin(raw.as_str())
    }
}

#[async_trait]
impl VenueExtension for HyperliquidExtension {
    fn venue(&self) -> Venue {
        *HYPERLIQUID_VENUE
    }

    fn account_address(&self) -> Option<String> {
        self.exec_handle_slot.get().map(|h| h.account_address)
    }

    fn account_activity(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.exec_gates
            .as_ref()
            .map(|g| Arc::clone(&g.account_activity))
    }

    async fn query_account_state(&self) -> VenueResult<nautilus_model::events::AccountState> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_account_state(&handle.account_address)
            .await
            .map_err(map_transport_error)
    }

    async fn query_order_history(
        &self,
        instrument: Option<InstrumentId>,
    ) -> VenueResult<Vec<OrderStatusReport>> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_historical_order_status_reports(&handle.account_address, instrument)
            .await
            .map_err(map_order_query_error)
    }

    async fn query_order_status(&self, id: &str) -> VenueResult<Option<OrderStatusReport>> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_order_status_by_key(&handle.account_address, id)
            .await
            .map_err(map_order_query_error)
    }

    async fn query_fills(
        &self,
        instrument: Option<InstrumentId>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> VenueResult<Vec<FillReport>> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_query_fill_rows(&handle.account_address, instrument, start_ms, end_ms)
            .await
            .map_err(map_transport_error)
    }

    async fn query_order_fills(
        &self,
        instrument: Option<InstrumentId>,
        start_ms: u64,
        end_ms: u64,
    ) -> VenueResult<Vec<FillReport>> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_order_fill_reports(&handle.account_address, instrument, start_ms, end_ms)
            .await
            .map_err(map_transport_error)
    }

    async fn set_leverage(
        &self,
        instrument: &InstrumentAny,
        leverage: NonZeroU32,
        cross: bool,
    ) -> VenueResult<()> {
        if !matches!(instrument, InstrumentAny::CryptoPerpetual(_)) {
            return Err(VenueError::invalid_input(
                "unsupported_market",
                "Leverage requires a perpetual instrument",
            ));
        }
        let leverage = checked_leverage(instrument, leverage)?;
        let handle = self.require_exec_handle()?;
        let asset = Self::asset_index(&handle, instrument)?;
        let action = HyperliquidExchangeAction::UpdateLeverage {
            asset,
            is_cross: cross,
            leverage,
        };
        let response = handle.post_extension_action(&action).await;
        check_margin_update(response)
    }

    async fn adjust_isolated_margin(
        &self,
        instrument: &InstrumentAny,
        amount: Money,
    ) -> VenueResult<()> {
        let InstrumentAny::CryptoPerpetual(perp) = instrument else {
            return Err(VenueError::invalid_input(
                "unsupported_market",
                "Isolated margin adjustment requires a USDC-collateralized perpetual instrument",
            ));
        };
        if perp.settlement_currency != Currency::USDC() {
            return Err(VenueError::invalid_input(
                "unsupported_market",
                "Isolated margin adjustment requires a USDC-collateralized perpetual instrument",
            ));
        }
        let ntli = isolated_margin_micros(amount)?;
        let handle = self.require_exec_handle()?;
        let asset = Self::asset_index(&handle, instrument)?;
        let action = HyperliquidExchangeAction::UpdateIsolatedMargin {
            asset,
            is_buy: true,
            ntli,
        };
        let response = handle.post_extension_action(&action).await;
        check_margin_update(response)
    }

    async fn query_active_asset_data(
        &self,
        instrument: &InstrumentAny,
    ) -> VenueResult<VenueActiveAssetData> {
        if !matches!(instrument, InstrumentAny::CryptoPerpetual(_)) {
            return Err(VenueError::invalid_input(
                "unsupported_market",
                "Active asset data requires a perpetual instrument",
            ));
        }
        let handle = self.require_exec_handle()?;
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::ActiveAssetData,
            params: InfoRequestParams::ActiveAssetData(ActiveAssetDataParams {
                user: handle.account_address.clone(),
                coin: instrument.raw_symbol().to_string(),
            }),
        };
        let response = handle
            .send_info_request_raw(&request)
            .await
            .map_err(map_transport_error)?;
        let leverage_obj = &response["leverage"];
        let mode = match leverage_obj["type"].as_str() {
            Some("cross") => VenueMarginMode::Cross,
            Some("isolated") => VenueMarginMode::Isolated,
            other => {
                return Err(VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Unexpected leverage mode in activeAssetData: {other:?}"),
                });
            }
        };
        let leverage = leverage_obj["value"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .filter(|v| *v > 0)
            .ok_or_else(|| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: "Missing or invalid leverage value in activeAssetData".to_owned(),
            })?;
        let mark_price = response["markPx"]
            .as_str()
            .and_then(|s| Decimal::from_str_exact(s).ok())
            .and_then(|d| Price::from_decimal_dp(d, instrument.price_precision()).ok());

        Ok(VenueActiveAssetData {
            instrument_id: instrument.id(),
            leverage,
            mode,
            mark_price,
        })
    }

    async fn submit_native_twap(
        &self,
        instrument: &InstrumentAny,
        params: VenueTwapParams,
    ) -> VenueResult<u64> {
        self.submit_native_twap_with_pre_send_guard(instrument, params, None)
            .await
    }

    async fn submit_native_twap_with_pre_send_guard(
        &self,
        instrument: &InstrumentAny,
        params: VenueTwapParams,
        pre_send_guard: Option<OrderGuard>,
    ) -> VenueResult<u64> {
        if !matches!(
            instrument,
            InstrumentAny::CryptoPerpetual(_) | InstrumentAny::CurrencyPair(_)
        ) {
            return Err(VenueError::invalid_input(
                "unsupported_market",
                "TWAP submission requires a perpetual or spot market",
            ));
        }
        if !(MIN_TWAP_MINUTES..=MAX_TWAP_MINUTES).contains(&params.minutes) {
            return Err(VenueError::invalid_input(
                "invalid_order",
                format!(
                    "TWAP duration must be {MIN_TWAP_MINUTES}–{MAX_TWAP_MINUTES} whole minutes"
                ),
            ));
        }
        if params.reduce_only && !matches!(instrument, InstrumentAny::CryptoPerpetual(_)) {
            return Err(VenueError::invalid_input(
                "unsupported_market",
                "Reduce-only TWAP requires a perpetual market",
            ));
        }
        let (is_buy, size) = native_order_size(instrument, params.side, params.quantity)?;
        let handle = self.require_exec_handle()?;
        let asset = Self::asset_index(&handle, instrument)?;
        // a/b/s/r/m/t only. Hyperliquid twapOrder has no limit-price field.
        let action = HyperliquidExchangeAction::TwapPlace {
            twap: HyperliquidExchangeTwapRequest {
                asset,
                is_buy,
                size,
                reduce_only: params.reduce_only,
                minutes: params.minutes,
                randomize: params.randomize,
            },
        };
        let response = post_native_action_response(
            handle
                .post_extension_action_with_pre_send_guard(&action, pre_send_guard)
                .await,
            "twapOrder",
            "twap_order_rejected",
            twap_submit_unknown,
        )?;
        let status = &response["data"]["status"];
        if let Some(message) = status["error"]
            .as_str()
            .filter(|message| !message.is_empty())
            && status.get("running").is_none()
        {
            return Err(VenueError::rejected("twap_order_rejected", message));
        }
        if status.get("error").is_none()
            && let Some(id) = status["running"]["twapId"].as_u64().filter(|id| *id > 0)
        {
            return Ok(id);
        }
        Err(twap_submit_unknown())
    }

    async fn cancel_native_twap(
        &self,
        instrument: &InstrumentAny,
        twap_id: u64,
    ) -> VenueResult<()> {
        let handle = self.require_exec_handle()?;
        let asset = Self::asset_index(&handle, instrument)?;
        let action = HyperliquidExchangeAction::TwapCancel { asset, twap_id };
        let response = post_native_action_response(
            handle.post_extension_action(&action).await,
            "twapCancel",
            "twap_cancel_rejected",
            twap_cancel_unknown,
        )?;
        let cancel_status = &response["data"]["status"];
        if cancel_status == "success" {
            return Ok(());
        }
        if let Some(message) = cancel_status["error"]
            .as_str()
            .filter(|message| !message.is_empty())
        {
            return Err(VenueError::rejected("twap_cancel_rejected", message));
        }
        Err(twap_cancel_unknown())
    }

    async fn query_twap_history(
        &self,
        instrument: &InstrumentAny,
        limit: Option<usize>,
    ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
        let handle = self.require_exec_handle()?;
        // Hyperliquid `twapHistory` is account-wide (`{"type":"twapHistory","user":...}` without
        // a `dex` parameter) and includes both default perpetuals and HIP-3 coins (`dex:COIN`).
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::TwapHistory,
            params: InfoRequestParams::OpenOrders(OpenOrdersParams {
                user: handle.account_address.clone(),
                dex: None,
            }),
        };
        let response = handle
            .send_info_request_raw(&request)
            .await
            .map_err(map_transport_error)?;
        let rows: Vec<WsTwapHistoryData> =
            serde_json::from_value(response).map_err(|e| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!("Malformed TWAP history response: {e}"),
            })?;
        let coin = instrument.raw_symbol();
        let user = &handle.account_address;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut history = Vec::new();
        for row in rows.iter().filter(|row| row.state.coin == coin.inner()) {
            if !row.state.user.eq_ignore_ascii_case(user) {
                return Err(VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: "The venue returned TWAP history for a different account".to_owned(),
                });
            }
            let parsed = parse_ws_twap_history_row(row, user, true, Some(instrument), ts_init)
                .map_err(|e| VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Could not parse TWAP history row: {e}"),
                })?;
            let status = match parsed.status {
                HyperliquidTwapStatus::Activated => VenueTwapStatus::Activated,
                HyperliquidTwapStatus::WaitingForTrigger => VenueTwapStatus::WaitingForTrigger,
                HyperliquidTwapStatus::Finished => VenueTwapStatus::Finished,
                HyperliquidTwapStatus::Terminated => VenueTwapStatus::Terminated,
                HyperliquidTwapStatus::Stopped => VenueTwapStatus::Stopped,
                HyperliquidTwapStatus::Error => VenueTwapStatus::Error,
                HyperliquidTwapStatus::Unknown => VenueTwapStatus::Unknown,
            };
            let quantity = Quantity::from_decimal_dp(parsed.size, instrument.size_precision())
                .map_err(|e| VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Invalid TWAP size: {e}"),
                })?;
            let executed_qty =
                Quantity::from_decimal_dp(parsed.executed_size, instrument.size_precision())
                    .map_err(|e| VenueError::InvalidSnapshot {
                        venue: *HYPERLIQUID_VENUE,
                        message: format!("Invalid TWAP executed size: {e}"),
                    })?;
            history.push(VenueTwapHistoryEntry {
                twap_id: parsed.twap_id,
                instrument_id: parsed.instrument_id.unwrap_or_else(|| instrument.id()),
                side: parsed.side,
                quantity,
                executed_qty,
                executed_notional: parsed.executed_notional,
                minutes: parsed.minutes,
                reduce_only: parsed.reduce_only,
                randomize: parsed.randomize,
                status,
                ts_created: parsed.state_timestamp,
                ts_event: parsed.ts_event,
            });
        }
        history.sort_by_key(|entry| Reverse(entry.ts_event));
        if let Some(limit) = limit.or(Some(RECENT_TWAP_LIMIT)) {
            history.truncate(limit);
        }
        Ok(history)
    }

    async fn query_all_twap_history(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
        let handle = self.require_exec_handle()?;
        let user = &handle.account_address;
        let ts_init = get_atomic_clock_realtime().get_time_ns();

        let mut by_coin: std::collections::HashMap<ustr::Ustr, &InstrumentAny> =
            std::collections::HashMap::with_capacity(instruments.len());
        for inst in instruments {
            by_coin.insert(inst.raw_symbol().inner(), inst);
        }

        // Hyperliquid `twapHistory` is strictly account-wide (`{"type":"twapHistory","user":...}`
        // with no `dex` parameter) and covers both default perpetuals and HIP-3 coins (`dex:COIN`).
        // Querying once avoids 295+ redundant HIP-3 testnet requests that would exhaust the
        // 1200/min Info rate limiter (`base_w = 20` per call) and exceed reconciliation timeouts.
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::TwapHistory,
            params: InfoRequestParams::OpenOrders(OpenOrdersParams {
                user: user.clone(),
                dex: None,
            }),
        };
        let response = handle
            .send_info_request_raw(&request)
            .await
            .map_err(map_transport_error)?;
        let rows: Vec<WsTwapHistoryData> =
            serde_json::from_value(response).map_err(|e| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!("Malformed TWAP history response: {e}"),
            })?;

        let mut history = Vec::with_capacity(rows.len());
        for row in &rows {
            if !row.state.user.eq_ignore_ascii_case(user) {
                return Err(VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: "The venue returned TWAP history for a different account".to_owned(),
                });
            }
            // Preserve rows for coins absent from the local instrument cache so account-wide
            // verification never silently drops an unmapped live TWAP.
            let maybe_instrument = by_coin.get(&row.state.coin).copied();
            let parsed = parse_ws_twap_history_row(row, user, true, maybe_instrument, ts_init)
                .map_err(|e| VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Could not parse TWAP history row: {e}"),
                })?;
            let status = match parsed.status {
                HyperliquidTwapStatus::Activated => VenueTwapStatus::Activated,
                HyperliquidTwapStatus::WaitingForTrigger => VenueTwapStatus::WaitingForTrigger,
                HyperliquidTwapStatus::Finished => VenueTwapStatus::Finished,
                HyperliquidTwapStatus::Terminated => VenueTwapStatus::Terminated,
                HyperliquidTwapStatus::Stopped => VenueTwapStatus::Stopped,
                HyperliquidTwapStatus::Error => VenueTwapStatus::Error,
                HyperliquidTwapStatus::Unknown => VenueTwapStatus::Unknown,
            };
            let size_precision = maybe_instrument.map_or_else(
                || {
                    parsed
                        .size
                        .normalize()
                        .scale()
                        .max(parsed.executed_size.normalize().scale())
                        .min(8) as u8
                },
                Instrument::size_precision,
            );
            let quantity = Quantity::from_decimal_dp(parsed.size, size_precision).map_err(|e| {
                VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Invalid TWAP size: {e}"),
                }
            })?;
            let executed_qty = Quantity::from_decimal_dp(parsed.executed_size, size_precision)
                .map_err(|e| VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Invalid TWAP executed size: {e}"),
                })?;
            let instrument_id = parsed.instrument_id.unwrap_or_else(|| {
                maybe_instrument.map_or_else(
                    || InstrumentId::new(Symbol::from(row.state.coin.as_str()), *HYPERLIQUID_VENUE),
                    Instrument::id,
                )
            });
            history.push(VenueTwapHistoryEntry {
                twap_id: parsed.twap_id,
                instrument_id,
                side: parsed.side,
                quantity,
                executed_qty,
                executed_notional: parsed.executed_notional,
                minutes: parsed.minutes,
                reduce_only: parsed.reduce_only,
                randomize: parsed.randomize,
                status,
                ts_created: parsed.state_timestamp,
                ts_event: parsed.ts_event,
            });
        }
        history.sort_by_key(|entry| Reverse(entry.ts_event));
        Ok(history)
    }

    async fn twap_terminal_for_recovery(
        &self,
        instrument: &InstrumentAny,
        twap_id: u64,
    ) -> VenueResult<Option<bool>> {
        let history = self
            .query_twap_history(instrument, Some(usize::MAX))
            .await?;
        Ok(history
            .into_iter()
            .find(|entry| entry.twap_id == Some(twap_id))
            .and_then(|entry| match entry.status {
                VenueTwapStatus::Activated | VenueTwapStatus::WaitingForTrigger => Some(false),
                VenueTwapStatus::Finished
                | VenueTwapStatus::Terminated
                | VenueTwapStatus::Stopped
                | VenueTwapStatus::Error => Some(true),
                VenueTwapStatus::Unknown => None,
            }))
    }

    async fn has_pending_open_twap(&self, instrument: &InstrumentAny) -> VenueResult<bool> {
        let history = self
            .query_twap_history(instrument, Some(usize::MAX))
            .await?;
        let mut seen = HashSet::new();
        Ok(history.into_iter().any(|entry| {
            entry.twap_id.is_none_or(|id| seen.insert(id))
                && !entry.reduce_only
                && matches!(
                    entry.status,
                    VenueTwapStatus::Activated
                        | VenueTwapStatus::WaitingForTrigger
                        | VenueTwapStatus::Unknown
                )
        }))
    }

    async fn query_funding_history(
        &self,
        instrument: Option<&InstrumentAny>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> VenueResult<Vec<VenueFundingPayment>> {
        let handle = self.require_exec_handle()?;
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::UserFunding,
            params: InfoRequestParams::UserTimeRange(UserTimeRangeParams {
                user: handle.account_address.clone(),
                start_time: start_ms.unwrap_or(0),
                end_time: end_ms,
                aggregate_by_time: None,
            }),
        };
        let response = handle
            .send_info_request_raw(&request)
            .await
            .map_err(map_transport_error)?;
        let Value::Array(rows) = response else {
            return Err(VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: "Hyperliquid funding response is not an array".to_owned(),
            });
        };
        let target_coin = instrument.map(|i| i.raw_symbol());
        let mut payments = Vec::new();
        for row in rows {
            let ts_ms = row["time"]
                .as_u64()
                .ok_or_else(|| VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: "Funding entry missing timestamp".to_owned(),
                })?;
            let delta = &row["delta"];
            let coin = delta["coin"].as_str().unwrap_or_default();
            if let Some(target) = target_coin
                && coin != target.as_str()
            {
                continue;
            }
            let usdc = parse_decimal_field(&delta["usdc"], "funding usdc")?;
            let position_size = parse_decimal_field(&delta["szi"], "funding szi")?;
            let funding_rate = parse_decimal_field(&delta["fundingRate"], "fundingRate")?;
            let amount = Money::from_decimal(usdc, Currency::USDC()).map_err(|e| {
                VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Invalid funding amount: {e}"),
                }
            })?;
            payments.push(VenueFundingPayment {
                ts_ms,
                instrument_id: instrument.map(Instrument::id),
                amount,
                position_size,
                funding_rate,
            });
        }
        Ok(payments)
    }

    async fn query_position_protection(
        &self,
        instrument: &InstrumentAny,
        exit_side: OrderSide,
        full_position_cloids: &HashSet<String>,
    ) -> VenueResult<Vec<VenuePositionProtectionOrder>> {
        let handle = self.require_exec_handle()?;
        let dex = Self::dex_for_instrument(instrument);
        let response = timeout(
            OPEN_PROTECTION_TIMEOUT,
            handle.frontend_open_orders(dex.as_deref()),
        )
        .await
        .map_err(|_| VenueError::Transport {
            venue: *HYPERLIQUID_VENUE,
            message: "Hyperliquid protection lookup timed out".to_owned(),
        })?
        .map_err(map_transport_error)?;

        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let parsed = parse_frontend_position_tpsl_orders(
            response,
            instrument,
            handle.account_id,
            exit_side,
            full_position_cloids,
            ts_init,
        )
        .map_err(|e| VenueError::InvalidSnapshot {
            venue: *HYPERLIQUID_VENUE,
            message: e.to_string(),
        })?;

        Ok(parsed
            .into_iter()
            .map(|order| VenuePositionProtectionOrder {
                kind: match order.kind {
                    HyperliquidPositionProtectionKind::StopLoss => {
                        VenuePositionProtectionKind::StopLoss
                    }
                    HyperliquidPositionProtectionKind::TakeProfit => {
                        VenuePositionProtectionKind::TakeProfit
                    }
                },
                oid: order.oid,
                trigger: order.trigger,
                quantity: order.quantity,
                cloid: order.cloid,
                is_market: order.is_market,
                is_position_tpsl: order.is_position_tpsl,
                report: order.report,
            })
            .collect())
    }

    async fn query_position_details(
        &self,
        instrument: Option<&InstrumentAny>,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenuePositionDetails>> {
        if let Some(inst) = instrument {
            let handle = self.require_exec_handle()?;
            let dex = Self::dex_for_instrument(inst);
            let raw_state = match dex.as_deref() {
                Some(dex) => handle
                    .http_client
                    .info_clearinghouse_state_for_dex(&handle.account_address, Some(dex))
                    .await
                    .map_err(map_transport_error)?,
                None => handle
                    .http_client
                    .info_clearinghouse_state(&handle.account_address)
                    .await
                    .map_err(map_transport_error)?,
            };
            let state = parse_valid_clearinghouse_state(raw_state).map_err(|message| {
                VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message,
                }
            })?;
            let ts_init = get_atomic_clock_realtime().get_time_ns();
            return parse_clearinghouse_position_details(
                &state,
                Some(inst),
                instruments,
                handle.account_id,
                ts_init,
            )
            .map(|(details, _)| details);
        }

        // Account-wide query: sweep ALL clearinghouses (default + HIP-3) and fail if any fails!
        let snapshot = self.query_all_position_snapshots(instruments).await?;
        if !snapshot.failed_clearinghouses.is_empty() {
            return Err(VenueError::Transport {
                venue: *HYPERLIQUID_VENUE,
                message: format!(
                    "Incomplete position snapshot; failed clearinghouses: {}",
                    snapshot.failed_clearinghouses.join(", ")
                ),
            });
        }
        Ok(snapshot.positions)
    }

    async fn query_all_position_snapshots(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<VenuePositionSnapshot> {
        self.positions_in_dexes(instruments, &[None], &|| {}).await
    }

    async fn positions_in_dexes(
        &self,
        instruments: &[InstrumentAny],
        dexes: &[Option<String>],
        on_failure: &(dyn Fn() + Sync),
    ) -> VenueResult<VenuePositionSnapshot> {
        let handle = self.require_exec_handle()?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();

        // Group all perpetual instruments by clearinghouse dex (`None` for default perps,
        // `Some(dex)` for every HIP-3 dex). Always include default `None` when any perp exists.
        let mut by_dex: std::collections::BTreeMap<Option<String>, Vec<InstrumentAny>> =
            std::collections::BTreeMap::new();
        for inst in instruments {
            if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                by_dex
                    .entry(Self::dex_for_instrument(inst))
                    .or_default()
                    .push(inst.clone());
            }
        }
        for dex in dexes {
            by_dex.entry(dex.clone()).or_default();
        }

        let mut snapshot = VenuePositionSnapshot::default();
        let account_id = handle.account_id;

        // Authoritative all-DEX coverage (NEVER prune or mark any DEX covered via history):
        // - For `> 16` loaded perp DEXes, try a single-shot WebSocket `allDexsClearinghouseState`
        //   snapshot first (0 REST weight, current state across all DEXes).
        // - Any DEXes not covered by the WS snapshot (or ALL in-scope DEXes when `<= 16` or if WS
        //   fails/times out) are queried authoritatively via bounded-concurrent HTTP
        //   `clearinghouseState` (`concurrency = 16`, `per_dex_timeout = 6s`).
        if by_dex.len() > DIRECT_CLEARINGHOUSE_SWEEP_THRESHOLD
            && let Ok(ws_states) = handle
                .fetch_all_dexs_clearinghouse_state(ALL_DEXS_WS_SNAPSHOT_TIMEOUT)
                .await
        {
            for (dex_key, raw_state) in ws_states {
                let ch_label = dex_key.clone().unwrap_or_else(|| "default".to_owned());
                let ch_instruments = by_dex.remove(&dex_key).unwrap_or_default();
                let outcome = evaluate_dex_clearinghouse_state(
                    &ch_label,
                    raw_state,
                    &ch_instruments,
                    account_id,
                    ts_init,
                );
                snapshot.positions.extend(outcome.positions);
                snapshot.covered_instruments.extend(outcome.covered);
                if let Some(failure) = outcome.failure {
                    on_failure();
                    snapshot.failed_clearinghouses.push(failure);
                }
            }
        }

        if !by_dex.is_empty() {
            let remaining_jobs: Vec<(Option<String>, Vec<InstrumentAny>)> =
                by_dex.into_iter().collect();
            let http_client = handle.http_client.clone();
            let account_address = handle.account_address.clone();

            let dex_outcomes = run_bounded_concurrent(
                remaining_jobs,
                MAX_DEX_QUERY_CONCURRENCY,
                |(dex, ch_instruments)| {
                    let http_client = http_client.clone();
                    let account_address = account_address.clone();
                    async move {
                        let ch_label = dex.clone().unwrap_or_else(|| "default".to_owned());
                        let raw_res = match dex.as_deref() {
                            Some(d) => {
                                timeout(
                                    PER_DEX_QUERY_TIMEOUT,
                                    http_client.info_clearinghouse_state_for_dex(
                                        &account_address,
                                        Some(d),
                                    ),
                                )
                                .await
                            }
                            None => {
                                timeout(
                                    PER_DEX_QUERY_TIMEOUT,
                                    http_client.info_clearinghouse_state(&account_address),
                                )
                                .await
                            }
                        };
                        let raw_state = match raw_res {
                            Ok(Ok(v)) => v,
                            Ok(Err(err)) => {
                                return DexPositionOutcome {
                                    positions: Vec::new(),
                                    covered: Vec::new(),
                                    failure: Some(format!("{ch_label} ({err})")),
                                };
                            }
                            Err(_) => {
                                return DexPositionOutcome {
                                    positions: Vec::new(),
                                    covered: Vec::new(),
                                    failure: Some(format!(
                                        "{ch_label} (timed out after {}s)",
                                        PER_DEX_QUERY_TIMEOUT.as_secs()
                                    )),
                                };
                            }
                        };
                        evaluate_dex_clearinghouse_state(
                            &ch_label,
                            raw_state,
                            &ch_instruments,
                            account_id,
                            ts_init,
                        )
                    }
                    .inspect(|outcome| {
                        if outcome.failure.is_some() {
                            on_failure();
                        }
                    })
                },
            )
            .await;

            for outcome in dex_outcomes {
                snapshot.positions.extend(outcome.positions);
                snapshot.covered_instruments.extend(outcome.covered);
                if let Some(failure) = outcome.failure {
                    snapshot.failed_clearinghouses.push(failure);
                }
            }
        }

        Ok(snapshot)
    }

    async fn query_open_orders(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        let dexes = self.account_dexes(instruments).await?;
        self.orders_in_dexes(instruments, &dexes, &|| {}).await
    }

    async fn account_dexes(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<Option<String>>> {
        let http = self.http_client();

        // Independently verify full account-wide perp DEX coverage directly from the venue
        // (`allPerpMetas` + `perpDexs`) so a startup fallback to default-DEX `meta` can NEVER
        // make an empty default-DEX response pass as account-wide zero open orders.
        let authoritative_dexes = match timeout(
            OPEN_ORDERS_DEX_TIMEOUT,
            http.info_authoritative_perp_dex_names(),
        )
        .await
        {
            Ok(Ok(dexes)) => dexes,
            Ok(Err(err)) => return Err(map_transport_error(err)),
            Err(_) => {
                return Err(VenueError::Transport {
                    venue: *HYPERLIQUID_VENUE,
                    message: "Hyperliquid authoritative perp DEX discovery timed out during open-order query".to_owned(),
                });
            }
        };

        let mut dexes: std::collections::BTreeSet<Option<String>> =
            authoritative_dexes.into_iter().collect();
        dexes.insert(None);
        for inst in instruments {
            if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                dexes.insert(Self::dex_for_instrument(inst));
            }
        }
        Ok(dexes.into_iter().collect())
    }

    async fn orders_in_dexes(
        &self,
        instruments: &[InstrumentAny],
        dexes: &[Option<String>],
        on_failure: &(dyn Fn() + Sync),
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        let handle = self.require_exec_handle()?;
        let by_coin = instruments
            .iter()
            .map(|inst| (inst.raw_symbol().inner(), inst))
            .collect();
        let dexes = dexes.iter().cloned().collect();
        // Default REST includes spot. For large universes multiplex named DEXes on one
        // short-lived socket and fill only the coverage gaps via frontendOpenOrders.
        let mut sweep = OrderSweep::default();
        self.order_feed
            .snapshots(&handle, &dexes, |dex, rows| {
                sweep
                    .accept(Some(dex), rows, &by_coin)
                    .inspect_err(|_| on_failure())
            })
            .await?;
        let dexes: Vec<_> = dexes.into_iter().collect();
        sweep_open_orders(&dexes, &by_coin, sweep, on_failure, |dex| {
            handle.frontend_open_orders(dex)
        })
        .await
    }

    async fn query_open_orders_for_emergency(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<EmergencyOpenOrdersSnapshot> {
        let handle = self.require_exec_handle()?;
        let http = self.http_client();

        let mut coverage_errors = Vec::new();
        let mut dexes: std::collections::BTreeSet<Option<String>> =
            std::collections::BTreeSet::new();
        // Always probe default DEX ("") plus every known cached perp DEX even if full DEX
        // discovery (`allPerpMetas` / `perpDexs`) is degraded during an emergency nuke.
        dexes.insert(None);
        let mut by_coin: std::collections::HashMap<ustr::Ustr, &InstrumentAny> =
            std::collections::HashMap::with_capacity(instruments.len());
        for inst in instruments {
            if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                dexes.insert(Self::dex_for_instrument(inst));
            }
            by_coin.insert(inst.raw_symbol().inner(), inst);
        }

        match timeout(
            OPEN_ORDERS_DEX_TIMEOUT,
            http.info_authoritative_perp_dex_names(),
        )
        .await
        {
            Ok(Ok(authoritative_dexes)) => {
                dexes.extend(authoritative_dexes);
            }
            Ok(Err(err)) => {
                coverage_errors.push(format!(
                    "Authoritative venue open-orders DEX discovery failed: {}",
                    map_transport_error(err)
                ));
            }
            Err(_) => {
                coverage_errors
                    .push("Authoritative venue open-orders DEX discovery timed out".to_owned());
            }
        }

        let per_dex_timeout = if dexes.len() > 40 {
            OPEN_ORDERS_DEX_TIMEOUT + Duration::from_secs(OPEN_ORDERS_MAX_CONCURRENCY as u64)
        } else {
            OPEN_ORDERS_DEX_TIMEOUT
        };
        let mut results: Vec<(Option<String>, VenueResult<Value>)> =
            stream::iter(dexes.into_iter().map(|dex| {
                let handle = &handle;
                async move {
                    let dex_label = dex.clone().unwrap_or_else(|| "default".to_owned());
                    let res = match timeout(
                        per_dex_timeout,
                        handle.frontend_open_orders(dex.as_deref()),
                    )
                    .await
                    {
                        Ok(Ok(response)) => Ok(response),
                        Ok(Err(err)) => Err(map_transport_error(err)),
                        Err(_) => Err(VenueError::Transport {
                            venue: *HYPERLIQUID_VENUE,
                            message: format!(
                                "Hyperliquid frontendOpenOrders query timed out for dex '{dex_label}'"
                            ),
                        }),
                    };
                    (dex, res)
                }
            }))
            .buffer_unordered(OPEN_ORDERS_MAX_CONCURRENCY)
            .collect()
            .await;

        results.sort_by(|(a, _), (b, _)| a.cmp(b));

        let mut open_orders = Vec::new();
        let mut seen_oids = std::collections::HashMap::new();
        for (dex, res) in results {
            let dex_label = dex.as_deref().unwrap_or("default");
            match res {
                Ok(response) => {
                    match parse_frontend_open_orders(
                        response,
                        &by_coin,
                        dex.as_deref(),
                        &mut seen_oids,
                    ) {
                        Ok(parsed) => open_orders.extend(parsed),
                        Err(err) => {
                            coverage_errors.push(format!(
                                "Authoritative venue open-orders parse failed for dex '{dex_label}': {err}"
                            ));
                        }
                    }
                }
                Err(err) => {
                    coverage_errors.push(format!(
                        "Authoritative venue open-orders query failed for dex '{dex_label}': {err}"
                    ));
                }
            }
        }

        Ok(EmergencyOpenOrdersSnapshot {
            orders: open_orders,
            coverage_errors,
        })
    }

    async fn cancel_venue_order(
        &self,
        instrument: &InstrumentAny,
        venue_order_id: &str,
    ) -> VenueResult<()> {
        let handle = self.require_exec_handle()?;
        let oid: u64 = venue_order_id.parse().map_err(|_| {
            VenueError::invalid_input(
                "invalid_order_id",
                format!("Invalid Hyperliquid numeric order ID: {venue_order_id}"),
            )
        })?;
        let asset = Self::asset_index(&handle, instrument)?;
        let action = HyperliquidExchangeAction::Cancel {
            cancels: vec![HyperliquidExchangeCancelOrderRequest { asset, oid }],
            fast: None,
        };
        let response = post_native_action_response(
            handle.post_extension_action(&action).await,
            "cancel",
            "cancel_rejected",
            cancel_venue_order_unknown,
        )?;
        let first_status = &response["data"]["statuses"][0];
        if first_status == "success" {
            return Ok(());
        }
        if let Some(message) = first_status["error"]
            .as_str()
            .filter(|message| !message.is_empty())
        {
            return Err(VenueError::rejected("cancel_rejected", message));
        }
        Err(cancel_venue_order_unknown())
    }

    async fn query_quote(&self, instrument: &InstrumentAny) -> VenueResult<QuoteTick> {
        let http = self.http_client();
        let book = http
            .info_l2_book(instrument.raw_symbol().as_str())
            .await
            .map_err(map_transport_error)?;
        let bid = book.levels[0]
            .first()
            .ok_or_else(|| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!(
                    "No bid level in Hyperliquid L2 snapshot for {}",
                    instrument.id()
                ),
            })?;
        let ask = book.levels[1]
            .first()
            .ok_or_else(|| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!(
                    "No ask level in Hyperliquid L2 snapshot for {}",
                    instrument.id()
                ),
            })?;
        let ts_event = millis_to_nanos(book.time).map_err(|e| VenueError::InvalidSnapshot {
            venue: *HYPERLIQUID_VENUE,
            message: e.to_string(),
        })?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let bid_px = decimal_to_price(bid.px, instrument.price_precision())?;
        let ask_px = decimal_to_price(ask.px, instrument.price_precision())?;
        let bid_sz = decimal_to_qty(bid.sz, instrument.size_precision())?;
        let ask_sz = decimal_to_qty(ask.sz, instrument.size_precision())?;
        Ok(QuoteTick::new(
            instrument.id(),
            bid_px,
            ask_px,
            bid_sz,
            ask_sz,
            ts_event,
            ts_init,
        ))
    }

    async fn query_mark_price(&self, instrument: &InstrumentAny) -> VenueResult<Option<Price>> {
        if let Ok(data) = self.query_active_asset_data(instrument).await
            && data.mark_price.is_some()
        {
            return Ok(data.mark_price);
        }
        let quote = self.query_quote(instrument).await?;
        let mid = (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO;
        Ok(Price::from_decimal_dp(mid, instrument.price_precision()).ok())
    }

    fn connection_gate(&self) -> Option<OrderGate> {
        self.exec_gates.as_ref().map(|g| g.connection.clone())
    }

    fn recovery_gate(&self) -> Option<OrderGate> {
        self.exec_gates.as_ref().map(|g| g.recovery.clone())
    }

    fn opening_gate(&self) -> Option<OrderGate> {
        self.exec_gates.as_ref().map(|g| g.opening.clone())
    }

    fn market_gate(&self) -> Option<OrderGate> {
        Some(self.data_gates.market.clone())
    }

    fn instrument_market_gate(&self, instrument_id: InstrumentId) -> Option<OrderGate> {
        Some(self.data_gates.instrument_gate(instrument_id))
    }

    fn reconciliation_clamped_order_raw_filled_qty(
        &self,
    ) -> std::collections::HashMap<(InstrumentId, nautilus_model::identifiers::VenueOrderId), Decimal>
    {
        self.exec_handle_slot
            .clamped_order_reports_snapshot()
            .into_iter()
            .map(|(key, prov)| (key, prov.raw_venue_filled_qty))
            .collect()
    }
}

fn checked_leverage(instrument: &dyn Instrument, leverage: NonZeroU32) -> VenueResult<u32> {
    let maximum = instrument
        .info()
        .and_then(|info| info.get_u64(MAX_LEVERAGE_INFO_KEY));
    let leverage = leverage.get();
    if let Some(maximum) = maximum.filter(|&maximum| u64::from(leverage) > maximum) {
        return Err(VenueError::invalid_input(
            "invalid_leverage",
            format!("{} maximum leverage is {maximum}x", instrument.raw_symbol()),
        ));
    }
    Ok(leverage)
}

fn isolated_margin_micros(amount: Money) -> VenueResult<i64> {
    let raw_per_micro = MoneyRaw::pow(10, u32::from(FIXED_PRECISION - USDC_MICRO_PRECISION));
    let raw = amount.raw();
    if amount.currency != Currency::USDC() || raw == 0 || raw % raw_per_micro != 0 {
        return Err(VenueError::invalid_input(
            "invalid_margin_amount",
            "Enter a nonzero USDC amount in increments of 0.000001 USDC",
        ));
    }
    i64::try_from(raw / raw_per_micro).map_err(|_| {
        VenueError::invalid_input(
            "invalid_margin_amount",
            "The USDC amount exceeds Hyperliquid's margin adjustment range",
        )
    })
}

fn check_margin_update(
    result: Result<HyperliquidExchangeResponse, HyperliquidError>,
) -> VenueResult<()> {
    match result {
        Ok(HyperliquidExchangeResponse::Status { status, response })
            if status == RESPONSE_STATUS_OK && response == json!({"type": "default"}) =>
        {
            Ok(())
        }
        Ok(HyperliquidExchangeResponse::Error { error }) => {
            Err(VenueError::rejected("margin_update_rejected", error))
        }
        Err(HyperliquidError::OrderNotSent(denial)) => Err(VenueError::OrderNotSent(denial)),
        Err(HyperliquidError::BadRequest(message)) if message.starts_with("API error: ") => {
            Err(VenueError::rejected("margin_update_rejected", message))
        }
        Err(HyperliquidError::Auth(_)) => Err(VenueError::rejected(
            "margin_update_rejected",
            "Hyperliquid rejected authorization",
        )),
        Err(error @ (HyperliquidError::RateLimit { .. } | HyperliquidError::NonceWindow(_))) => {
            Err(VenueError::rejected(
                "margin_update_rejected",
                error.to_string(),
            ))
        }
        _ => Err(VenueError::outcome_unknown(
            "margin_update_outcome_unknown",
            "No definitive Hyperliquid margin update result. Check `query leverage` or `query positions` before retrying.",
        )),
    }
}

/// Validates that a raw `clearinghouseState` JSON payload is a genuine clearinghouse snapshot
/// (an object containing an `"assetPositions"` array and no `"error"` field) before deserializing.
/// Because `ClearinghouseState` fields use `#[serde(default)]`, an error payload like
/// `{"error": "..."}` would otherwise deserialize as an empty position list and falsely mark
/// the clearinghouse flat!
fn parse_valid_clearinghouse_state(raw_state: Value) -> Result<ClearinghouseState, String> {
    let Some(obj) = raw_state.as_object() else {
        return Err("clearinghouseState response is not a JSON object".to_owned());
    };
    if let Some(err) = obj.get("error") {
        return Err(format!("clearinghouseState returned venue error: {err}"));
    }
    if !obj.get("assetPositions").is_some_and(Value::is_array) {
        return Err("clearinghouseState response missing assetPositions array".to_owned());
    }
    serde_json::from_value(raw_state).map_err(|e| format!("Malformed clearinghouseState: {e}"))
}

fn native_order_size(
    instrument: &InstrumentAny,
    side: OrderSide,
    quantity: Quantity,
) -> VenueResult<(bool, Decimal)> {
    let normalized = instrument
        .try_normalize_qty(quantity)
        .map_err(|error| VenueError::invalid_input("invalid_order", error.to_string()))?;
    if !quantity.is_positive() || quantity != normalized {
        return Err(VenueError::invalid_input(
            "invalid_order",
            "Enter a positive quantity on the selected instrument's size grid",
        ));
    }
    Ok((side == OrderSide::Buy, normalized.as_decimal().normalize()))
}

fn post_native_action_response(
    result: Result<HyperliquidExchangeResponse, HyperliquidError>,
    action_type: &str,
    rejection_code: &'static str,
    outcome_unknown: fn() -> VenueError,
) -> VenueResult<Value> {
    match result {
        Ok(HyperliquidExchangeResponse::Status { status, response })
            if status == RESPONSE_STATUS_OK && response["type"] == action_type =>
        {
            Ok(response)
        }
        Ok(HyperliquidExchangeResponse::Error { error }) => {
            Err(VenueError::rejected(rejection_code, error))
        }
        Err(HyperliquidError::OrderNotSent(denial)) => Err(VenueError::OrderNotSent(denial)),
        Err(HyperliquidError::BadRequest(message)) if message.starts_with("API error: ") => {
            Err(VenueError::rejected(rejection_code, message))
        }
        Err(HyperliquidError::Auth(_)) => Err(VenueError::rejected(
            rejection_code,
            "Hyperliquid rejected authorization",
        )),
        Err(error @ (HyperliquidError::RateLimit { .. } | HyperliquidError::NonceWindow(_))) => {
            Err(VenueError::rejected(rejection_code, error.to_string()))
        }
        _ => Err(outcome_unknown()),
    }
}

fn twap_submit_unknown() -> VenueError {
    VenueError::outcome_unknown(
        "twap_order_outcome_unknown",
        "No definitive Hyperliquid TWAP submission result. Check 'query twap' before retrying.",
    )
}

fn twap_cancel_unknown() -> VenueError {
    VenueError::outcome_unknown(
        "twap_cancel_outcome_unknown",
        "No definitive Hyperliquid TWAP cancellation result. Check 'query twap' before retrying.",
    )
}

fn cancel_venue_order_unknown() -> VenueError {
    VenueError::outcome_unknown(
        "cancel_outcome_unknown",
        "No definitive Hyperliquid order cancellation result. Check open orders before retrying.",
    )
}

// Validate within and across sources as they arrive. Materialize successful
// rows in DEX order so scheduling cannot change the public query order.
#[derive(Default)]
struct OrderSweep {
    seen: std::collections::HashMap<u64, (Option<String>, Value)>,
    rows: std::collections::BTreeMap<Option<String>, Vec<VenueOpenOrder>>,
}

impl OrderSweep {
    fn accept(
        &mut self,
        dex: Option<&str>,
        response: Value,
        by_coin: &std::collections::HashMap<ustr::Ustr, &InstrumentAny>,
    ) -> VenueResult<()> {
        // While other subscriptions are pending the feed can replace a
        // DEX's entire snapshot. Keep every other source in the conflict set.
        let key = dex.map(str::to_owned);
        if self.rows.contains_key(&key) {
            self.seen.retain(|_, (source, _)| *source != key);
        }
        let rows = parse_frontend_open_orders(response, by_coin, dex, &mut self.seen)?;
        self.rows.insert(key, rows);
        Ok(())
    }
}

/// Query every DEX, including idle DEXes absent from order history. Once the shared REST
/// bucket is empty, frontendOpenOrders costs 20 weight at 1,200/min (one request/second).
/// Finish each bounded batch before admitting more waiters: the limiter isn't FIFO, so a
/// rolling buffer can starve earlier requests even when the venue responds immediately.
async fn sweep_open_orders<'a, F, Fut>(
    dexes: &'a [Option<String>],
    by_coin: &std::collections::HashMap<ustr::Ustr, &InstrumentAny>,
    mut sweep: OrderSweep,
    on_failure: &(dyn Fn() + Sync),
    mut fetch: F,
) -> VenueResult<Vec<VenueOpenOrder>>
where
    F: FnMut(Option<&'a str>) -> Fut,
    Fut: Future<Output = Result<Value, HyperliquidError>>,
{
    for batch in dexes.chunks(OPEN_ORDERS_MAX_CONCURRENCY) {
        // A cold bucket needs one second per order request and 100ms per
        // clearinghouse read. Allow concurrent history, balance and discovery
        // traffic even below the multiplexing threshold.
        let budget = OPEN_ORDERS_DEX_TIMEOUT
            + Duration::from_secs(batch.len() as u64 + (dexes.len() as u64).div_ceil(10) + 3);
        let mut requests = stream::FuturesUnordered::new();
        for dex in batch.iter().filter(|dex| !sweep.rows.contains_key(*dex)) {
            let request = fetch(dex.as_deref());
            requests.push(async move {
                let response = timeout(budget, request).await.map_err(|_| {
                    let label = dex.as_deref().unwrap_or("default");
                    VenueError::Transport {
                        venue: *HYPERLIQUID_VENUE,
                        message: format!(
                            "Hyperliquid frontendOpenOrders timed out for dex '{label}' ({}s batch budget, {} DEXes total)",
                            budget.as_secs(),
                            dexes.len(),
                        ),
                    }
                })?;
                response.map(|rows| (dex, rows)).map_err(map_transport_error)
            });
        }
        // Drain this bounded batch without letting a slower response
        // delay the latch or replace the first validation error.
        let mut invalid = None;
        while let Some(response) = requests.next().await {
            if invalid.is_some() {
                continue;
            }
            let (dex, rows) = response?;
            if let Err(err) = sweep.accept(dex.as_deref(), rows, by_coin) {
                on_failure();
                invalid = Some(err);
            }
        }
        if let Some(err) = invalid {
            return Err(err);
        }
    }
    Ok(dexes
        .iter()
        .flat_map(|dex| sweep.rows.remove(dex).expect("each DEX covered"))
        .collect())
}

fn parse_frontend_open_orders(
    response: Value,
    by_coin: &std::collections::HashMap<ustr::Ustr, &InstrumentAny>,
    source: Option<&str>,
    seen_oids: &mut std::collections::HashMap<u64, (Option<String>, Value)>,
) -> VenueResult<Vec<VenueOpenOrder>> {
    let Value::Array(rows) = response else {
        return Err(VenueError::InvalidSnapshot {
            venue: *HYPERLIQUID_VENUE,
            message: "Hyperliquid frontendOpenOrders response is not an array".to_owned(),
        });
    };

    let mut orders = Vec::with_capacity(rows.len());
    for row in rows {
        let coin = row["coin"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: "Hyperliquid open order is missing coin".to_owned(),
            })?;
        let oid = row["oid"].as_u64().filter(|&id| id != 0).ok_or_else(|| {
            VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!("Hyperliquid open order on {coin} is missing a valid oid"),
            }
        })?;
        let side = match row["side"].as_str() {
            Some("B") => OrderSide::Buy,
            Some("A") => OrderSide::Sell,
            _ => {
                return Err(VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Hyperliquid open order {oid} has an invalid side"),
                });
            }
        };
        let remaining_sz = parse_decimal_field(&row["sz"], "sz")?.abs();
        let orig_sz = row
            .get("origSz")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str_exact(s).ok())
            .map(|d| d.abs())
            .unwrap_or(remaining_sz);
        let quantity = if orig_sz >= remaining_sz {
            orig_sz
        } else {
            remaining_sz
        };
        let filled_qty = (quantity - remaining_sz).max(Decimal::ZERO);
        let cloid = row
            .get("cloid")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let reduce_only = row
            .get("reduceOnly")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let coin_ustr = ustr::Ustr::from(coin);
        let instrument_id = by_coin
            .get(&coin_ustr)
            .map(|inst| inst.id())
            .unwrap_or_else(|| InstrumentId::new(Symbol::from(coin), *HYPERLIQUID_VENUE));

        let tif = row["tif"]
            .as_str()
            .and_then(|s| serde_json::from_value::<HyperliquidTimeInForce>(json!(s)).ok());
        let order_type = match row["orderType"].as_str() {
            Some("Market") => OrderType::Market,
            label => label
                .and_then(parse_trigger_order_type_label)
                .or_else(|| {
                    Some((
                        serde_json::from_value(row["tpsl"].clone()).ok()?,
                        row["isMarket"].as_bool()?,
                    ))
                })
                .map_or(OrderType::Limit, |(kind, market)| {
                    parse_trigger_order_type(market, &kind)
                }),
        };
        let order = VenueOpenOrder {
            instrument_id,
            venue_order_id: oid.to_string(),
            cloid,
            side,
            quantity,
            filled_qty,
            order_type,
            time_in_force: tif.map_or(TimeInForce::Gtc, hyperliquid_time_in_force_to_nautilus),
            post_only: matches!(tif, Some(HyperliquidTimeInForce::Alo)),
            ts_accepted: nautilus_core::UnixNanos::from(
                row["timestamp"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_mul(1_000_000),
            ),
            limit_price: row["limitPx"]
                .as_str()
                .and_then(|s| Decimal::from_str_exact(s).ok())
                .filter(|v| *v > Decimal::ZERO),
            trigger_price: row["triggerPx"]
                .as_str()
                .and_then(|s| Decimal::from_str_exact(s).ok())
                .filter(|v| *v > Decimal::ZERO),
            reduce_only,
        };
        // Compare every wire attribute (including ones not represented in the
        // risk model) and the originating clearinghouse before deduplicating.
        if let Some((dex, original)) = seen_oids.get(&oid) {
            if dex.as_deref() != source || *original != row {
                return Err(VenueError::InvalidSnapshot {
                    venue: *HYPERLIQUID_VENUE,
                    message: format!("Conflicting open orders for oid {oid}"),
                });
            }
            continue;
        }
        seen_oids.insert(oid, (source.map(str::to_owned), row));
        orders.push(order);
    }
    Ok(orders)
}

fn map_order_query_error(error: HyperliquidError) -> VenueError {
    match error {
        HyperliquidError::Decode(message) => VenueError::InvalidSnapshot {
            venue: *HYPERLIQUID_VENUE,
            message,
        },
        other => map_transport_error(other),
    }
}

fn map_transport_error(error: HyperliquidError) -> VenueError {
    match error {
        HyperliquidError::OrderNotSent(denial) => VenueError::OrderNotSent(denial),
        other => VenueError::Transport {
            venue: *HYPERLIQUID_VENUE,
            message: other.to_string(),
        },
    }
}

fn parse_decimal_field(value: &Value, label: &str) -> VenueResult<Decimal> {
    value
        .as_str()
        .ok_or_else(|| VenueError::InvalidSnapshot {
            venue: *HYPERLIQUID_VENUE,
            message: format!("Missing decimal string for {label}"),
        })
        .and_then(|s| {
            Decimal::from_str_exact(s).map_err(|e| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!("Invalid decimal for {label}: {e}"),
            })
        })
}

fn decimal_to_price(dec: Decimal, precision: u8) -> VenueResult<Price> {
    Price::from_decimal_dp(dec, precision).map_err(|e| VenueError::InvalidSnapshot {
        venue: *HYPERLIQUID_VENUE,
        message: format!("Price precision error: {e}"),
    })
}

fn parse_clearinghouse_position_details(
    state: &ClearinghouseState,
    instrument: Option<&InstrumentAny>,
    instruments: &[InstrumentAny],
    account_id: AccountId,
    ts_init: nautilus_core::UnixNanos,
) -> VenueResult<(Vec<VenuePositionDetails>, bool)> {
    let mut details = Vec::new();
    let mut complete = true;
    for asset_pos in &state.asset_positions {
        let pos = &asset_pos.position;
        let matched = instrument
            .filter(|inst| inst.raw_symbol().as_str() == pos.coin)
            .or_else(|| {
                instruments
                    .iter()
                    .find(|inst| inst.raw_symbol().as_str() == pos.coin)
            });
        let Some(inst) = matched else {
            if instrument.is_none() && !pos.szi.is_zero() {
                // Unknown non-zero position on this clearinghouse -> cannot claim full coverage!
                complete = false;
            }
            continue;
        };
        if instrument.is_some() && inst.raw_symbol().as_str() != pos.coin {
            continue;
        }
        let asset_pos_json =
            serde_json::to_value(asset_pos).map_err(|e| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!("Could not serialize position snapshot: {e}"),
            })?;
        let report = parse_position_status_report(&asset_pos_json, inst, account_id, ts_init)
            .map_err(|e| VenueError::InvalidSnapshot {
                venue: *HYPERLIQUID_VENUE,
                message: format!("Could not parse position report: {e}"),
            })?;
        let unrealized_pnl = Money::from_decimal(pos.unrealized_pnl, Currency::USDC()).ok();
        let margin_used = Money::from_decimal(pos.margin_used, Currency::USDC()).ok();
        let mode = match pos.leverage.leverage_type {
            HyperliquidLeverageType::Cross => Some(VenueMarginMode::Cross),
            HyperliquidLeverageType::Isolated => Some(VenueMarginMode::Isolated),
            HyperliquidLeverageType::Unknown => None,
        };
        let leverage = Some(pos.leverage.value);
        let mark_price = (!pos.szi.is_zero())
            .then(|| (pos.position_value / pos.szi.abs()).normalize())
            .and_then(|px| Price::from_decimal_dp(px, inst.price_precision()).ok());

        details.push(VenuePositionDetails {
            position: report,
            mark_price,
            unrealized_pnl,
            margin_used,
            leverage,
            mode,
        });
    }
    Ok((details, complete))
}

fn decimal_to_qty(dec: Decimal, precision: u8) -> VenueResult<Quantity> {
    Quantity::from_decimal_dp(dec, precision).map_err(|e| VenueError::InvalidSnapshot {
        venue: *HYPERLIQUID_VENUE,
        message: format!("Quantity precision error: {e}"),
    })
}

/// Per-DEX outcome of parsing an authoritative `clearinghouseState` snapshot.
///
/// Explicitly separates parsed mapped positions (`positions`) from completeness (`covered` /
/// `failure`) so mixed DEX snapshots containing both known mapped positions and an unmapped
/// non-zero position preserve the known venue quantities while keeping the DEX uncovered and
/// flagging the failure fail-closed.
struct DexPositionOutcome {
    positions: Vec<VenuePositionDetails>,
    covered: Vec<InstrumentId>,
    failure: Option<String>,
}

fn evaluate_dex_clearinghouse_state(
    ch_label: &str,
    raw_state: Value,
    ch_instruments: &[InstrumentAny],
    account_id: AccountId,
    ts_init: nautilus_core::UnixNanos,
) -> DexPositionOutcome {
    let state = match parse_valid_clearinghouse_state(raw_state) {
        Ok(s) => s,
        Err(err) => {
            return DexPositionOutcome {
                positions: Vec::new(),
                covered: Vec::new(),
                failure: Some(format!("{ch_label} ({err})")),
            };
        }
    };
    match parse_clearinghouse_position_details(&state, None, ch_instruments, account_id, ts_init) {
        Ok((details, true)) => DexPositionOutcome {
            positions: details,
            covered: ch_instruments.iter().map(Instrument::id).collect(),
            failure: None,
        },
        Ok((details, false)) => DexPositionOutcome {
            failure: Some(format!(
                "{ch_label} (unknown non-zero position; parsed {} known)",
                details.len()
            )),
            positions: details,
            covered: Vec::new(),
        },
        Err(err) => DexPositionOutcome {
            positions: Vec::new(),
            covered: Vec::new(),
            failure: Some(format!("{ch_label} ({err})")),
        },
    }
}

/// Extracts the HIP-3 builder dex prefix from a raw Hyperliquid coin symbol (e.g. `"xyz:TSLA"` ->
/// `Some("xyz")`), ignoring vault tokens (`"vntls:..."`) and core perps without a `:` prefix.
fn perp_dex_from_coin(coin: &str) -> Option<String> {
    if coin.starts_with(VAULT_TOKEN_PREFIX) {
        return None;
    }
    let (dex, _) = coin.split_once(':')?;
    (!dex.is_empty()).then(|| dex.to_owned())
}

/// Executes `items` concurrently with at most `max_concurrency` in-flight futures, preserving
/// deterministic input order in the returned `Vec<R>`.
///
/// Works on both single-threaded (`LocalSet`) and multi-threaded Tokio runtimes without spawning
/// tasks.
pub(crate) async fn run_bounded_concurrent<T, R, F, Fut>(
    items: Vec<T>,
    max_concurrency: usize,
    f: F,
) -> Vec<R>
where
    F: Fn(T) -> Fut,
    Fut: std::future::Future<Output = R>,
{
    let total = items.len();
    if total == 0 {
        return Vec::new();
    }
    let limit = max_concurrency.max(1).min(total);
    let mut pending = items.into_iter().enumerate();
    let mut in_flight: Vec<(usize, std::pin::Pin<Box<Fut>>)> = Vec::with_capacity(limit);
    let mut results: Vec<Option<R>> = (0..total).map(|_| None).collect();

    for (idx, item) in pending.by_ref().take(limit) {
        in_flight.push((idx, Box::pin(f(item))));
    }

    std::future::poll_fn(|cx| {
        let mut i = 0;
        while i < in_flight.len() {
            match in_flight[i].1.as_mut().poll(cx) {
                std::task::Poll::Ready(val) => {
                    let (idx, _) = in_flight.swap_remove(i);
                    results[idx] = Some(val);
                    if let Some((next_idx, next_item)) = pending.next() {
                        in_flight.push((next_idx, Box::pin(f(next_item))));
                    }
                }
                std::task::Poll::Pending => {
                    i += 1;
                }
            }
        }
        if in_flight.is_empty() {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;

    results
        .into_iter()
        .map(|slot| slot.expect("every bounded-concurrent item produced a result"))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use nautilus_core::time::get_atomic_clock_realtime;
    use nautilus_hyperliquid::{
        common::enums::HyperliquidEnvironment,
        http::client::HyperliquidHttpClient,
        velo::{
            HyperliquidDataGates, HyperliquidDataHandleSlot, HyperliquidExecutionGates,
            HyperliquidExecutionHandle, HyperliquidExecutionHandleSlot,
        },
        websocket::client::HyperliquidWebSocketClient,
    };
    use nautilus_model::{
        identifiers::{AccountId, InstrumentId, Symbol},
        instruments::{CryptoPerpetual, InstrumentAny},
        types::{Currency, Price, Quantity},
    };
    use nautilus_network::websocket::TransportBackend;
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;
    use crate::extension::VenueExtension;

    #[tokio::test(start_paused = true)]
    async fn open_orders_share_depleted_quota_with_account_reads_at_multiplex_boundary() {
        use nautilus_hyperliquid::http::rate_limits::WeightedLimiter;
        for count in [36, 40, 41] {
            let limiter = WeightedLimiter::per_minute(1_200);
            limiter.acquire(1_200).await;
            let dexes: Vec<_> = std::iter::once(None)
                .chain((1..count).map(|i| Some(format!("dex{i}"))))
                .collect();
            let by_coin = Default::default();
            let orders =
                sweep_open_orders(&dexes, &by_coin, OrderSweep::default(), &|| {}, |_| async {
                    limiter.acquire_open_orders(20).await;
                    Ok(json!([]))
                });
            let account = timeout(Duration::from_secs(10), async {
                limiter.acquire(2).await;
                limiter.acquire(2).await;
                limiter.acquire(20).await;
            });
            let positions = async {
                limiter.acquire(20).await;
                for _ in &dexes {
                    limiter.acquire(2).await;
                }
            };
            let (orders, account, ()) = tokio::join!(orders, account, positions);
            account.expect("balance must not starve behind open orders");
            assert!(orders.unwrap().is_empty());
        }
    }

    #[test]
    fn duplicate_oid_requires_identical_source_and_fields_in_either_order() {
        let row = json!({"coin":"BTC", "oid":7, "side":"B", "sz":"0.01", "reduceOnly":false});
        for (field, value) in [
            ("reduceOnly", json!(true)),
            ("sz", json!("0.001")),
            ("coin", json!("ETH")),
            ("side", json!("A")),
            ("cloid", json!("0x1234")),
            ("triggerPx", json!("12")),
        ] {
            let mut changed = row.clone();
            changed[field] = value;
            for pair in [json!([row, changed]), json!([changed, row])] {
                assert!(matches!(
                    parse_frontend_open_orders(
                        pair,
                        &Default::default(),
                        None,
                        &mut Default::default()
                    ),
                    Err(VenueError::InvalidSnapshot { .. })
                ));
            }
        }
        let mut seen = Default::default();
        parse_frontend_open_orders(json!([row]), &Default::default(), None, &mut seen).unwrap();
        assert!(
            parse_frontend_open_orders(json!([row]), &Default::default(), Some("xyz"), &mut seen)
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn open_orders_cover_296_dexes_with_depleted_rest_budget() {
        use nautilus_hyperliquid::http::rate_limits::WeightedLimiter;

        let limiter = WeightedLimiter::per_minute(1_200);
        limiter.acquire(1_200).await;
        let dexes: Vec<_> = std::iter::once(None)
            .chain((1..296).map(|i| Some(format!("dex{i}"))))
            .collect();
        let start = tokio::time::Instant::now();
        let orders = sweep_open_orders(
            &dexes,
            &Default::default(),
            OrderSweep::default(),
            &|| {},
            |dex| {
                let limiter = &limiter;
                async move {
                    limiter.acquire(20).await;
                    let id = dex.map_or(0, |s| s[3..].parse::<u64>().unwrap());
                    Ok(json!([{"coin": "BTC", "oid": id + 1, "side": "B", "sz": "1"}]))
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(orders.len(), dexes.len());
        assert_eq!(orders.last().unwrap().venue_order_id, "296");
        assert!(start.elapsed() >= Duration::from_secs(296));
    }

    #[tokio::test(start_paused = true)]
    async fn cross_dex_conflict_latches_before_the_last_reply() {
        for reverse in [false, true] {
            let mut dexes = [None, Some("xyz".to_owned()), Some("slow".to_owned())];
            if reverse {
                dexes.swap(0, 1);
            }
            let blocked = AtomicBool::new(false);
            let notify = || blocked.store(true, Ordering::SeqCst);
            let by_coin = Default::default();
            let read = sweep_open_orders(
                &dexes,
                &by_coin,
                OrderSweep::default(),
                &notify,
                |dex| async move {
                    if dex == Some("slow") {
                        std::future::pending::<()>().await;
                    }
                    Ok(json!([{"coin":"BTC","oid":70001,"side":"B","sz":"1"}]))
                },
            );
            tokio::pin!(read);
            assert!(futures_util::poll!(&mut read).is_pending());
            assert!(blocked.load(Ordering::SeqCst));
            // The late timeout cannot overwrite the conflict.
            assert!(
                read.await
                    .unwrap_err()
                    .to_string()
                    .contains("Conflicting open orders")
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn open_orders_late_timeout_rejects_entire_sweep() {
        let dexes: Vec<_> = (0..49).map(|i| Some(format!("dex{i}"))).collect();
        let err = sweep_open_orders(&dexes, &Default::default(), OrderSweep::default(), &|| {}, |dex| async move {
            if dex == Some("dex48") {
                std::future::pending::<()>().await;
            }
            Ok(json!([{"coin": "BTC", "oid": 1 + dex.unwrap()[3..].parse::<u64>().unwrap(), "side": "B", "sz": "1"}]))
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("dex48"), "{err}");
    }

    #[test]
    fn parse_frontend_open_orders_deduplicates_calculates_fills_and_rejects_malformed_payloads() {
        let mut seen = std::collections::HashMap::new();
        let by_coin = std::collections::HashMap::new();
        let payload = json!([
            {
                "coin": "BTC",
                "oid": 123456,
                "side": "B",
                "sz": "0.004",
                "origSz": "0.010",
                "cloid": "0x0123456789abcdef0123456789abcdef",
                "reduceOnly": false
            },
            {
                "coin": "BTC",
                "oid": 123456,
                "side": "B",
                "sz": "0.004",
                "origSz": "0.010",
                "cloid": "0x0123456789abcdef0123456789abcdef",
                "reduceOnly": false
            },
            {
                "coin": "ETH",
                "oid": 789012,
                "side": "A",
                "sz": "0.25",
                "origSz": "0.25",
                "cloid": null,
                "reduceOnly": true
            }
        ]);

        let parsed = parse_frontend_open_orders(payload, &by_coin, None, &mut seen).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].venue_order_id, "123456");
        assert_eq!(parsed[0].side, OrderSide::Buy);
        assert_eq!(parsed[0].quantity, Decimal::new(10, 3));
        assert_eq!(parsed[0].filled_qty, Decimal::new(6, 3));
        assert_eq!(
            parsed[0].cloid.as_deref(),
            Some("0x0123456789abcdef0123456789abcdef")
        );
        assert!(!parsed[0].reduce_only);

        assert_eq!(parsed[1].venue_order_id, "789012");
        assert_eq!(parsed[1].side, OrderSide::Sell);
        assert_eq!(parsed[1].quantity, Decimal::new(25, 2));
        assert_eq!(parsed[1].filled_qty, Decimal::ZERO);
        assert_eq!(parsed[1].cloid, None);
        assert!(parsed[1].reduce_only);

        // Non-array error payload must fail closed with InvalidSnapshot.
        let err = parse_frontend_open_orders(
            json!({ "error": "simulated frontendOpenOrders outage" }),
            &by_coin,
            None,
            &mut std::collections::HashMap::new(),
        )
        .expect_err("non-array frontendOpenOrders response must error");
        assert!(matches!(err, VenueError::InvalidSnapshot { .. }));
    }

    fn make_perp(raw_coin: &str) -> InstrumentAny {
        let symbol = format!("{raw_coin}-USD-PERP");
        let id = InstrumentId::new(Symbol::from(symbol.as_str()), *HYPERLIQUID_VENUE);
        let base_code = raw_coin.split_once(':').map_or(raw_coin, |(_, base)| base);
        let base_currency = Currency::new(
            base_code,
            8,
            0,
            base_code,
            nautilus_model::enums::CurrencyType::Crypto,
        );
        let ts = get_atomic_clock_realtime().get_time_ns();
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::build_checked(
                id,
                Symbol::from(raw_coin),
                base_currency,
                Currency::USD(),
                Currency::USDC(),
                false,
                2,
                4,
                Price::from("0.01"),
                Quantity::from("0.0001"),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                ts,
                ts,
            )
            .unwrap(),
        )
    }

    struct MockInfoServer {
        delay: Duration,
        order_requests: Mutex<Vec<String>>,
        twap_requests: AtomicUsize,
        twap_saw_dex_param: AtomicBool,
        clearinghouse_requests: AtomicUsize,
        history_requests: AtomicUsize,
        active_inflight: AtomicUsize,
        max_inflight: AtomicUsize,
        fail_dex: Mutex<Option<String>>,
        active_hip3_dex: Mutex<Option<String>>,
        /// When `true`, the default (`dex: None`) clearinghouse returns BOTH a mapped `BTC`
        /// position (`szi: "0.25"`) AND an unmapped non-zero `UNKNOWN_COIN` position (`szi: "3.0"`).
        mixed_default_unmapped: AtomicBool,
    }

    impl MockInfoServer {
        fn new(delay: Duration) -> Self {
            Self {
                delay,
                order_requests: Mutex::new(Vec::new()),
                twap_requests: AtomicUsize::new(0),
                twap_saw_dex_param: AtomicBool::new(false),
                clearinghouse_requests: AtomicUsize::new(0),
                history_requests: AtomicUsize::new(0),
                active_inflight: AtomicUsize::new(0),
                max_inflight: AtomicUsize::new(0),
                fail_dex: Mutex::new(None),
                active_hip3_dex: Mutex::new(None),
                mixed_default_unmapped: AtomicBool::new(false),
            }
        }
    }

    fn ch_state_with_positions(positions: Vec<Value>) -> Value {
        json!({
            "assetPositions": positions,
            "crossMaintenanceMarginUsed": "0.0",
            "crossMarginSummary": {
                "accountValue": "10000.0",
                "totalMarginUsed": "100.0",
                "totalNtlPos": "500.0",
                "totalRawUsd": "10000.0"
            },
            "marginSummary": {
                "accountValue": "10000.0",
                "totalMarginUsed": "100.0",
                "totalNtlPos": "500.0",
                "totalRawUsd": "10000.0"
            },
            "time": 1_700_000_000_000u64,
            "withdrawable": "9900.0"
        })
    }

    fn one_way_pos(coin: &str, szi: &str, px: &str, pos_val: &str) -> Value {
        json!({
            "type": "oneWay",
            "position": {
                "coin": coin,
                "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                "entryPx": px,
                "leverage": { "type": "cross", "value": 5 },
                "liquidationPx": "50.0",
                "marginUsed": "100.0",
                "maxLeverage": 10,
                "positionValue": pos_val,
                "returnOnEquity": "0.0",
                "szi": szi,
                "unrealizedPnl": "0.0"
            }
        })
    }

    async fn spawn_mock_info_server(
        state: Arc<MockInfoServer>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(4096);
                    let mut tmp = [0u8; 2048];
                    let mut content_length: Option<usize> = None;
                    let mut header_end: Option<usize> = None;
                    while let Ok(n) = stream.read(&mut tmp).await {
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if header_end.is_none()
                            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                        {
                            header_end = Some(pos + 4);
                            let header_str = String::from_utf8_lossy(&buf[..pos]);
                            for line in header_str.lines() {
                                if let Some((k, v)) = line.split_once(':')
                                    && k.eq_ignore_ascii_case("content-length")
                                {
                                    content_length = v.trim().parse::<usize>().ok();
                                }
                            }
                        }
                        if let Some(hend) = header_end
                            && buf.len() >= hend + content_length.unwrap_or(0)
                        {
                            break;
                        }
                    }
                    let Some(hend) = header_end else {
                        return;
                    };
                    let body = &buf[hend..];
                    let req: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
                    let req_type = req.get("type").and_then(Value::as_str).unwrap_or("");

                    let current = state.active_inflight.fetch_add(1, Ordering::SeqCst) + 1;
                    state.max_inflight.fetch_max(current, Ordering::SeqCst);
                    if !state.delay.is_zero() {
                        tokio::time::sleep(state.delay).await;
                    }
                    state.active_inflight.fetch_sub(1, Ordering::SeqCst);

                    let (status_line, resp_json) = match req_type {
                        "allPerpMetas" => (
                            "HTTP/1.1 200 OK",
                            json!([{
                                "universe": [{"name":"BTC","szDecimals":3,"maxLeverage":50}],
                                "collateralToken":0
                            }]),
                        ),
                        "perpDexs" => {
                            let names = std::iter::once(Value::Null)
                                .chain((1..296).map(|i| json!({"name":format!("dex{i}")})));
                            ("HTTP/1.1 200 OK", Value::Array(names.collect()))
                        }
                        "frontendOpenOrders" => {
                            let dex = req["dex"].as_str().unwrap_or("");
                            state.order_requests.lock().unwrap().push(dex.to_owned());
                            let response = match dex {
                                _ if state.fail_dex.lock().unwrap().as_deref() == Some(dex) => {
                                    json!({"error":"unavailable"})
                                }
                                "" => json!([{"coin":"BTC","oid":1,"side":"B","sz":"1"}]),
                                "dex10" => {
                                    json!([{"coin":"dex10:ASSET","oid":10,"side":"A","sz":"2"}])
                                }
                                _ => json!([]),
                            };
                            ("HTTP/1.1 200 OK", response)
                        }
                        "twapHistory" => {
                            state.twap_requests.fetch_add(1, Ordering::SeqCst);
                            if req.get("dex").is_some() {
                                state.twap_saw_dex_param.store(true, Ordering::SeqCst);
                            }
                            let user = req
                                .get("user")
                                .and_then(Value::as_str)
                                .unwrap_or("0x0000000000000000000000000000000000000001");
                            (
                                "HTTP/1.1 200 OK",
                                json!([
                                    {
                                        "state": {
                                            "coin": "BTC",
                                            "user": user,
                                            "side": "B",
                                            "sz": "0.2",
                                            "executedSz": "0.0",
                                            "executedNtl": "0.0",
                                            "minutes": 5,
                                            "reduceOnly": false,
                                            "randomize": false,
                                            "timestamp": 1_700_000_000_000u64
                                        },
                                        "status": { "status": "activated", "description": "" },
                                        "time": 1_700_000_000_000u64,
                                        "twapId": 1001
                                    },
                                    {
                                        "state": {
                                            "coin": "dex07:ASSET",
                                            "user": user,
                                            "side": "B",
                                            "sz": "10.0",
                                            "executedSz": "0.0",
                                            "executedNtl": "0.0",
                                            "minutes": 10,
                                            "reduceOnly": false,
                                            "randomize": false,
                                            "timestamp": 1_700_000_001_000u64
                                        },
                                        "status": { "status": "activated", "description": "" },
                                        "time": 1_700_000_001_000u64,
                                        "twapId": 1002
                                    }
                                ]),
                            )
                        }
                        "historicalOrders" | "userFills" => {
                            state.history_requests.fetch_add(1, Ordering::SeqCst);
                            ("HTTP/1.1 200 OK", json!([]))
                        }
                        "clearinghouseState" => {
                            state.clearinghouse_requests.fetch_add(1, Ordering::SeqCst);
                            let req_dex = req.get("dex").and_then(Value::as_str);
                            let fail_dex = state.fail_dex.lock().unwrap().clone();
                            if fail_dex.as_deref() == req_dex && fail_dex.is_some() {
                                (
                                    "HTTP/1.1 200 OK",
                                    json!({ "error": "simulated dex clearinghouse error" }),
                                )
                            } else if req_dex.is_none()
                                && state.mixed_default_unmapped.load(Ordering::SeqCst)
                            {
                                (
                                    "HTTP/1.1 200 OK",
                                    ch_state_with_positions(vec![
                                        one_way_pos("BTC", "0.25", "50000.0", "12500.0"),
                                        one_way_pos("UNKNOWN_COIN", "3.0", "10.0", "30.0"),
                                    ]),
                                )
                            } else if let Some(active_dex) =
                                state.active_hip3_dex.lock().unwrap().clone()
                                && req_dex == Some(active_dex.as_str())
                            {
                                (
                                    "HTTP/1.1 200 OK",
                                    ch_state_with_positions(vec![one_way_pos(
                                        &format!("{active_dex}:ASSET"),
                                        "5.0",
                                        "100.0",
                                        "500.0",
                                    )]),
                                )
                            } else {
                                ("HTTP/1.1 200 OK", ch_state_with_positions(vec![]))
                            }
                        }
                        _ => ("HTTP/1.1 200 OK", json!([])),
                    };

                    let resp_body = serde_json::to_vec(&resp_json).unwrap();
                    let header = format!(
                        "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        resp_body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&resp_body).await;
                });
            }
        });
        (format!("http://{addr}/info"), task)
    }

    async fn spawn_mock_all_dexs_ws_server(
        states_payload: Arc<Mutex<Vec<Value>>>,
        reject_subscription: Arc<AtomicBool>,
        subscribe_count: Arc<AtomicUsize>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let states_payload = Arc::clone(&states_payload);
                let reject_subscription = Arc::clone(&reject_subscription);
                let subscribe_count = Arc::clone(&subscribe_count);
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    while let Some(Ok(msg)) = ws.next().await {
                        let Message::Text(text) = msg else {
                            continue;
                        };
                        let Ok(val) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        if val.get("method").and_then(Value::as_str) == Some("subscribe") {
                            let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                            if sub.get("type").and_then(Value::as_str)
                                == Some("allDexsClearinghouseState")
                            {
                                subscribe_count.fetch_add(1, Ordering::SeqCst);
                                if reject_subscription.load(Ordering::SeqCst) {
                                    let err_msg = json!({
                                        "channel": "error",
                                        "data": "simulated allDexsClearinghouseState unsupported"
                                    });
                                    let _ =
                                        ws.send(Message::Text(err_msg.to_string().into())).await;
                                    continue;
                                }
                                let ack = json!({
                                    "channel": "subscriptionResponse",
                                    "data": { "method": "subscribe", "subscription": sub }
                                });
                                let _ = ws.send(Message::Text(ack.to_string().into())).await;
                                let user = sub
                                    .get("user")
                                    .and_then(Value::as_str)
                                    .unwrap_or("0x0000000000000000000000000000000000000001")
                                    .to_ascii_uppercase();
                                let snap = json!({
                                    "channel": "allDexsClearinghouseState",
                                    "data": {
                                        "user": user,
                                        "clearinghouseStates": states_payload.lock().unwrap().clone(),
                                    }
                                });
                                let _ = ws.send(Message::Text(snap.to_string().into())).await;
                            }
                        }
                    }
                });
            }
        });
        (format!("ws://{addr}/ws"), task)
    }

    fn build_test_extension(info_url: &str, ws_url: &str) -> HyperliquidExtension {
        let mut http_client =
            HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 10, None).unwrap();
        http_client.set_base_info_url(info_url.to_owned());

        let exec_gates = HyperliquidExecutionGates::new();
        let data_gates = HyperliquidDataGates::new();
        let exec_slot = HyperliquidExecutionHandleSlot::new();
        let data_slot = HyperliquidDataHandleSlot::new();

        let account_id = AccountId::from("HYPERLIQUID-001");
        let ws_client = HyperliquidWebSocketClient::new(
            Some(ws_url.to_owned()),
            HyperliquidEnvironment::Testnet,
            Some(account_id),
            TransportBackend::default(),
            None,
        );
        let handle = HyperliquidExecutionHandle {
            ws_client,
            http_client: http_client.clone(),
            gates: exec_gates.clone(),
            account_address: "0x0000000000000000000000000000000000000001".to_owned(),
            account_id,
            environment: HyperliquidEnvironment::Testnet,
        };
        exec_slot.set(handle);

        HyperliquidExtension::from_slots(
            HyperliquidEnvironment::Testnet,
            exec_slot,
            data_slot,
            Some(exec_gates),
            data_gates,
            http_client,
        )
    }

    #[tokio::test]
    async fn open_orders_multiplex_discovered_dexes_and_only_backfill_gaps() {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::Message;

        for (partial, fail_rest) in [(false, false), (true, false), (true, true)] {
            let state = Arc::new(MockInfoServer::new(Duration::ZERO));
            if fail_rest {
                *state.fail_dex.lock().unwrap() = Some("dex13".to_owned());
            }
            let (http_url, http_server) = spawn_mock_info_server(state.clone()).await;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_url = format!("ws://{}/ws", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                let mut seen = HashSet::new();
                while seen.len() < 295 {
                    let msg = ws.next().await.unwrap().unwrap();
                    let request: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                    let sub = &request["subscription"];
                    assert_eq!(request["method"], "subscribe");
                    assert_eq!(sub["type"], "openOrders");
                    let dex = sub["dex"].as_str().unwrap();
                    assert!(!dex.is_empty() && seen.insert(dex.to_owned()));
                    let mut frame = json!({
                        "channel":"openOrders", "data":{
                            "dex":dex, "user":sub["user"].as_str().unwrap().to_uppercase(),
                            "orders":[]
                        }
                    });
                    if dex == "dex295" {
                        // A newer snapshot for this DEX arrives before the
                        // slowest subscription. It replaces the earlier one.
                        frame["data"]["orders"] = json!([{
                            "coin":"dex295:ASSET","oid":295,"side":"B","sz":"2"
                        }]);
                        ws.send(Message::Text(frame.to_string().into()))
                            .await
                            .unwrap();
                        frame["data"]["orders"] = json!([{
                            "coin":"dex295:ASSET","oid":295,"side":"B","sz":"1",
                            "cloid":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        }]);
                    } else if partial {
                        match dex {
                            "dex10" => frame["data"]["user"] = json!("wrong-user"),
                            "dex11" => frame["channel"] = json!("subscriptionResponse"),
                            "dex12" => frame["data"]["orders"] = Value::Null,
                            "dex13" => frame["data"]["dex"] = json!("dex999"),
                            _ => {}
                        }
                    }
                    ws.send(Message::Text(frame.to_string().into()))
                        .await
                        .unwrap();
                }
                ws.close(None).await.unwrap();
            });
            let ext = build_test_extension(&http_url, &ws_url);
            // Local cache only has BTC. All 295 named DEXes come from venue discovery.
            let started = Instant::now();
            let result = timeout(
                Duration::from_secs(10),
                ext.query_open_orders(&[make_perp("BTC")]),
            )
            .await
            .unwrap();
            server.await.unwrap();
            http_server.abort();
            if fail_rest {
                assert!(matches!(result, Err(VenueError::InvalidSnapshot { .. })));
                continue;
            }
            let rows = result.unwrap();
            let mut requests = state.order_requests.lock().unwrap().clone();
            requests.sort();
            assert_eq!(rows[0].venue_order_id, "1");
            assert_eq!(rows.last().unwrap().venue_order_id, "295");
            assert_eq!(
                rows.last().unwrap().cloid.as_deref(),
                Some("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            );
            if partial {
                assert_eq!(requests, ["", "dex10", "dex11", "dex12", "dex13"]);
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[1].venue_order_id, "10");
            } else {
                assert_eq!(requests, [""]);
                assert_eq!(rows.len(), 2);
                assert!(started.elapsed() < Duration::from_secs(5));
            }
        }
    }

    #[test]
    fn perp_dex_from_coin_parses_hip3_and_ignores_vault_tokens() {
        assert_eq!(perp_dex_from_coin("BTC"), None);
        assert_eq!(perp_dex_from_coin("xyz:TSLA").as_deref(), Some("xyz"));
        assert_eq!(perp_dex_from_coin("vntls:V1"), None);
        assert_eq!(perp_dex_from_coin(":EMPTY"), None);
    }

    #[tokio::test]
    async fn bounded_concurrent_executes_slow_items_within_budget_and_preserves_order() {
        let active = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let start = Instant::now();
        let items: Vec<usize> = (0..16).collect();
        let out = run_bounded_concurrent(items, 8, |i| {
            let active = Arc::clone(&active);
            let max_seen = Arc::clone(&max_seen);
            async move {
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_seen.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(80)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                i * 10
            }
        })
        .await;
        let elapsed = start.elapsed();

        assert_eq!(out, (0..16).map(|i| i * 10).collect::<Vec<_>>());
        assert!(
            max_seen.load(Ordering::SeqCst) <= 8,
            "must respect concurrency cap 8, saw {}",
            max_seen.load(Ordering::SeqCst)
        );
        assert!(
            max_seen.load(Ordering::SeqCst) >= 4,
            "must actually execute concurrently, saw max {}",
            max_seen.load(Ordering::SeqCst)
        );
        assert!(
            elapsed < Duration::from_millis(600),
            "16x80ms items with concurrency 8 should finish well under 600ms (serial=1280ms), took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn query_all_twap_history_issues_single_account_wide_request_covering_default_and_hip3() {
        let state = Arc::new(MockInfoServer::new(Duration::from_millis(120)));
        let (url, server) = spawn_mock_info_server(Arc::clone(&state)).await;
        let ext = build_test_extension(&url, "ws://127.0.0.1:1/ws");

        let mut instruments = vec![make_perp("BTC")];
        for i in 0..30 {
            instruments.push(make_perp(&format!("dex{i:02}:ASSET")));
        }

        let start = Instant::now();
        let rows = ext.query_all_twap_history(&instruments).await.unwrap();
        let elapsed = start.elapsed();

        assert_eq!(
            state.twap_requests.load(Ordering::SeqCst),
            1,
            "account-wide twapHistory must issue exactly 1 HTTP request across 31 dexes"
        );
        assert!(
            !state.twap_saw_dex_param.load(Ordering::SeqCst),
            "twapHistory must not send an undocumented dex parameter"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "31-dex twapHistory must finish in 1 RTT, took {elapsed:?}"
        );
        let ids: Vec<Option<u64>> = rows.iter().map(|r| r.twap_id).collect();
        assert!(
            ids.contains(&Some(1001)),
            "missing default BTC TWAP: {ids:?}"
        );
        assert!(
            ids.contains(&Some(1002)),
            "missing HIP-3 dex07:ASSET TWAP: {ids:?}"
        );

        server.abort();
    }

    #[tokio::test]
    async fn query_all_position_snapshots_handles_slow_multi_dex_concurrently_and_reports_failing_dex()
     {
        let state = Arc::new(MockInfoServer::new(Duration::from_millis(150)));
        *state.fail_dex.lock().unwrap() = Some("dex05".to_owned());
        let (url, server) = spawn_mock_info_server(Arc::clone(&state)).await;
        let ext = build_test_extension(&url, "ws://127.0.0.1:1/ws");

        // 12 dexes (<= threshold 16): sweeps all dexes directly with bounded concurrency (16).
        // Serial would take 12 * 150ms = 1800ms; bounded concurrency finishes in ~150ms.
        let mut instruments = vec![make_perp("BTC")];
        for i in 0..11 {
            instruments.push(make_perp(&format!("dex{i:02}:ASSET")));
        }

        let start = Instant::now();
        let snap = ext
            .query_all_position_snapshots(&instruments)
            .await
            .unwrap();
        let elapsed = start.elapsed();

        assert_eq!(state.clearinghouse_requests.load(Ordering::SeqCst), 12);
        assert_eq!(state.history_requests.load(Ordering::SeqCst), 0);
        assert!(
            elapsed < Duration::from_millis(1000),
            "12 slow dexes (150ms each) must run concurrently under 1s, took {elapsed:?}"
        );
        assert_eq!(snap.failed_clearinghouses.len(), 1);
        assert!(
            snap.failed_clearinghouses[0].starts_with("dex05 ("),
            "diagnostic must name exact failing dex, got: {:?}",
            snap.failed_clearinghouses
        );
        // Failed dex's instrument MUST NOT be marked covered (fail-closed!).
        assert!(
            !snap
                .covered_instruments
                .contains(&make_perp("dex05:ASSET").id()),
            "failed clearinghouse instrument must not be marked covered"
        );
        assert!(
            snap.covered_instruments.contains(&make_perp("BTC").id()),
            "healthy default clearinghouse instrument must be covered"
        );

        server.abort();
    }

    #[tokio::test]
    async fn query_all_position_snapshots_uses_all_dexs_ws_snapshot_above_threshold_and_falls_back_without_history_pruning()
     {
        let http_state = Arc::new(MockInfoServer::new(Duration::from_millis(80)));
        *http_state.active_hip3_dex.lock().unwrap() = Some("dex21".to_owned());
        let (http_url, http_server) = spawn_mock_info_server(Arc::clone(&http_state)).await;

        let mut instruments = vec![make_perp("BTC")];
        let mut ws_entries = vec![json!(["", ch_state_with_positions(vec![])])];
        for i in 0..30 {
            let dex = format!("dex{i:02}");
            instruments.push(make_perp(&format!("{dex}:ASSET")));
            let st = if dex == "dex21" {
                ch_state_with_positions(vec![one_way_pos("dex21:ASSET", "5.0", "100.0", "500.0")])
            } else {
                ch_state_with_positions(vec![])
            };
            ws_entries.push(json!([dex, st]));
        }

        let ws_states = Arc::new(Mutex::new(ws_entries));
        let reject_ws = Arc::new(AtomicBool::new(false));
        let ws_sub_count = Arc::new(AtomicUsize::new(0));
        let (ws_url, ws_server) = spawn_mock_all_dexs_ws_server(
            Arc::clone(&ws_states),
            Arc::clone(&reject_ws),
            Arc::clone(&ws_sub_count),
        )
        .await;
        let ext = build_test_extension(&http_url, &ws_url);

        // Sub-case A: Primary allDexsClearinghouseState WS path covers all 31 DEXes with 0 HTTP calls
        // and detects a brand-new position on previously idle `dex21` without touching history.
        let snap_ws = ext
            .query_all_position_snapshots(&instruments)
            .await
            .unwrap();
        assert_eq!(ws_sub_count.load(Ordering::SeqCst), 1);
        assert_eq!(
            http_state.clearinghouse_requests.load(Ordering::SeqCst),
            0,
            "complete allDexsClearinghouseState WS snapshot should require 0 HTTP clearinghouse calls"
        );
        assert_eq!(
            http_state.history_requests.load(Ordering::SeqCst),
            0,
            "position snapshots must NEVER call historicalOrders/userFills"
        );
        assert!(snap_ws.failed_clearinghouses.is_empty());
        assert_eq!(snap_ws.covered_instruments.len(), instruments.len());
        assert_eq!(snap_ws.positions.len(), 1);
        assert_eq!(
            snap_ws.positions[0].position.instrument_id,
            make_perp("dex21:ASSET").id()
        );

        // Sub-case B: Mixed mapped + unmapped position inside allDexsClearinghouseState WS snapshot
        // MUST preserve mapped positions while leaving the mixed DEX uncovered and flagged failed.
        {
            let mut entries = ws_states.lock().unwrap();
            entries[0] = json!([
                "",
                ch_state_with_positions(vec![
                    one_way_pos("BTC", "0.25", "50000.0", "12500.0"),
                    one_way_pos("UNMAPPED_PERP", "2.0", "10.0", "20.0"),
                ])
            ]);
        }
        let snap_ws_mixed = ext
            .query_all_position_snapshots(&instruments)
            .await
            .unwrap();
        assert_eq!(snap_ws_mixed.failed_clearinghouses.len(), 1);
        assert!(snap_ws_mixed.failed_clearinghouses[0].starts_with("default ("));
        assert!(
            !snap_ws_mixed
                .covered_instruments
                .contains(&make_perp("BTC").id()),
            "mixed DEX with unmapped nonzero position must NOT be marked covered"
        );
        assert!(
            snap_ws_mixed
                .positions
                .iter()
                .any(|p| p.position.instrument_id == make_perp("BTC").id()),
            "mapped BTC position on mixed DEX must be preserved alongside unmapped failure"
        );
        assert!(
            snap_ws_mixed
                .positions
                .iter()
                .any(|p| p.position.instrument_id == make_perp("dex21:ASSET").id()),
            "healthy HIP-3 position on other DEX must also be preserved"
        );

        // Sub-case C: WS error/rejection falls back to sweeping EVERY in-scope DEX via HTTP
        // (ZERO history-based pruning!) and still observes the newly active `dex21` position.
        reject_ws.store(true, Ordering::SeqCst);
        let start_fb = Instant::now();
        let snap_fb = ext
            .query_all_position_snapshots(&instruments)
            .await
            .unwrap();
        let elapsed_fb = start_fb.elapsed();
        assert_eq!(
            http_state.clearinghouse_requests.load(Ordering::SeqCst),
            31,
            "WS fallback must sweep ALL 31 in-scope clearinghouses authoritatively without history pruning"
        );
        assert_eq!(
            http_state.history_requests.load(Ordering::SeqCst),
            0,
            "WS fallback must NEVER call historicalOrders/userFills"
        );
        assert!(snap_fb.failed_clearinghouses.is_empty());
        assert_eq!(snap_fb.covered_instruments.len(), instruments.len());
        assert_eq!(snap_fb.positions.len(), 1);
        assert_eq!(
            snap_fb.positions[0].position.instrument_id,
            make_perp("dex21:ASSET").id()
        );
        assert!(
            elapsed_fb < Duration::from_millis(1200),
            "31x80ms HTTP fallback with concurrency 16 should finish in ~2 batches, took {elapsed_fb:?}"
        );

        ws_server.abort();
        http_server.abort();
    }

    #[tokio::test]
    async fn query_all_position_snapshots_preserves_mapped_positions_on_mixed_http_dex() {
        let state = Arc::new(MockInfoServer::new(Duration::ZERO));
        state.mixed_default_unmapped.store(true, Ordering::SeqCst);
        *state.active_hip3_dex.lock().unwrap() = Some("dex01".to_owned());
        let (url, server) = spawn_mock_info_server(Arc::clone(&state)).await;
        let ext = build_test_extension(&url, "ws://127.0.0.1:1/ws");

        let instruments = vec![make_perp("BTC"), make_perp("dex01:ASSET")];
        let snap = ext
            .query_all_position_snapshots(&instruments)
            .await
            .unwrap();

        assert_eq!(snap.failed_clearinghouses.len(), 1);
        assert!(snap.failed_clearinghouses[0].starts_with("default ("));
        assert!(
            !snap.covered_instruments.contains(&make_perp("BTC").id()),
            "default DEX containing an unmapped nonzero position must stay uncovered"
        );
        assert!(
            snap.covered_instruments
                .contains(&make_perp("dex01:ASSET").id()),
            "clean HIP-3 DEX must remain covered"
        );
        let btc_pos = snap
            .positions
            .iter()
            .find(|p| p.position.instrument_id == make_perp("BTC").id())
            .expect("mapped BTC position must be preserved on mixed DEX");
        assert_eq!(btc_pos.position.quantity.as_decimal(), Decimal::new(25, 2));
        assert!(
            snap.positions
                .iter()
                .any(|p| p.position.instrument_id == make_perp("dex01:ASSET").id()),
            "HIP-3 position must also be preserved"
        );

        server.abort();
    }
}
