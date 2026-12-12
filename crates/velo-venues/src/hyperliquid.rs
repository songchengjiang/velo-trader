//! Hyperliquid [`VenuePlugin`] and [`VenueExtension`] implementation.
//!
//! Bridges `vendor/nautilus-hyperliquid` into Velo's multi-venue plugin contract while
//! sharing the exact same WebSocket connection, 24-slot `ActionWriter`, and `OrderGate`s
//! between standard Nautilus `TradingCommand`s and Hyperliquid extension actions.

use std::{cmp::Reverse, collections::HashSet, num::NonZeroU32, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::stream::{self, StreamExt};
use nautilus_core::{string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_hyperliquid::{
    common::{
        consts::{HYPERLIQUID, HYPERLIQUID_VENUE},
        enums::{
            HyperliquidEnvironment, HyperliquidInfoRequestType, HyperliquidLeverageType,
            HyperliquidTwapStatus,
        },
        parse::millis_to_nanos,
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
    websocket::{OrderGate, messages::WsTwapHistoryData, parse::parse_ws_twap_history_row},
};
use nautilus_live::node::{LiveNodeBuilder, config::RoutingConfig};
use nautilus_model::{
    data::QuoteTick,
    enums::{AccountType, OmsType, OrderSide},
    identifiers::{AccountId, InstrumentId, Symbol, Venue},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money, Price, Quantity, fixed::FIXED_PRECISION, money::MoneyRaw},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::time::timeout;

use crate::{
    credentials::{VenueCredentials, VenueEnvironment},
    error::{VenueError, VenueResult},
    extension::{
        VenueActiveAssetData, VenueExtension, VenueFundingPayment, VenueMarginMode, VenueOpenOrder,
        VenuePositionDetails, VenuePositionProtectionKind, VenuePositionProtectionOrder,
        VenuePositionSnapshot, VenueTwapHistoryEntry, VenueTwapParams, VenueTwapStatus,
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
const DIRECT_OPEN_ORDERS_SWEEP_THRESHOLD: usize = 8;
const OPEN_ORDERS_HISTORY_CAP: usize = 2_000;
const OPEN_ORDERS_HISTORY_TIMEOUT: Duration = Duration::from_secs(4);
const OPEN_ORDERS_MAX_CONCURRENCY: usize = 16;
const OPEN_ORDERS_DEX_TIMEOUT: Duration = Duration::from_secs(6);
const HYPERLIQUID_MAKER_FEE: Decimal = Decimal::from_parts(15, 0, 0, false, 5); // 0.00015 (1.5 bps)
const HYPERLIQUID_TAKER_FEE: Decimal = Decimal::from_parts(5, 0, 0, false, 4); // 0.00050 (5.0 bps)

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
        if opts.default_leverage <= Decimal::ZERO {
            return Err(VenueError::invalid_input(
                "invalid_leverage",
                "Simulated default leverage must be positive",
            ));
        }
        Ok(SimulatedVenueConfig {
            venue: *HYPERLIQUID_VENUE,
            oms_type: OmsType::Netting,
            account_type: AccountType::Margin,
            book_type: opts.book_type,
            starting_balances: opts.starting_balances.clone(),
            base_currency: Some(Currency::USDC()),
            default_leverage: opts.default_leverage,
            maker_fee: HYPERLIQUID_MAKER_FEE,
            taker_fee: HYPERLIQUID_TAKER_FEE,
        })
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
        raw.as_str().split_once(':').map(|(dex, _)| dex.to_owned())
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
            handle.post_extension_action(&action).await,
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
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::TwapHistory,
            params: InfoRequestParams::OpenOrders(OpenOrdersParams {
                user: handle.account_address.clone(),
                dex: Self::dex_for_instrument(instrument),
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

        // Sweep EVERY distinct clearinghouse dex (default `None` + all HIP-3 dexes) so HIP-3
        // TWAPs are never omitted from account-wide reconciliation.
        let mut dexes: std::collections::BTreeSet<Option<String>> =
            std::collections::BTreeSet::new();
        let mut by_coin: std::collections::HashMap<ustr::Ustr, &InstrumentAny> =
            std::collections::HashMap::with_capacity(instruments.len());
        for inst in instruments {
            if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                dexes.insert(Self::dex_for_instrument(inst));
            }
            by_coin.insert(inst.raw_symbol().inner(), inst);
        }
        if dexes.is_empty() {
            dexes.insert(None);
        }

        let mut history = Vec::new();
        for dex in dexes {
            let request = InfoRequest {
                request_type: HyperliquidInfoRequestType::TwapHistory,
                params: InfoRequestParams::OpenOrders(OpenOrdersParams {
                    user: user.clone(),
                    dex,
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
            for row in &rows {
                if !row.state.user.eq_ignore_ascii_case(user) {
                    return Err(VenueError::InvalidSnapshot {
                        venue: *HYPERLIQUID_VENUE,
                        message: "The venue returned TWAP history for a different account"
                            .to_owned(),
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
                let quantity =
                    Quantity::from_decimal_dp(parsed.size, size_precision).map_err(|e| {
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
                        || {
                            InstrumentId::new(
                                Symbol::from(row.state.coin.as_str()),
                                *HYPERLIQUID_VENUE,
                            )
                        },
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
        let handle = self.require_exec_handle()?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();

        // Group all perpetual instruments by clearinghouse dex (`None` for default perps,
        // `Some(dex)` for every HIP-3 dex). Always include default `None` when any perp exists.
        let mut by_dex: std::collections::BTreeMap<Option<String>, Vec<&InstrumentAny>> =
            std::collections::BTreeMap::new();
        for inst in instruments {
            if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                by_dex
                    .entry(Self::dex_for_instrument(inst))
                    .or_default()
                    .push(inst);
            }
        }
        if by_dex.is_empty() {
            by_dex.insert(None, Vec::new());
        }

        let mut snapshot = VenuePositionSnapshot::default();
        for (dex, ch_instruments) in by_dex {
            let ch_label = dex.clone().unwrap_or_else(|| "default".to_owned());
            let raw_res = match dex.as_deref() {
                Some(d) => {
                    handle
                        .http_client
                        .info_clearinghouse_state_for_dex(&handle.account_address, Some(d))
                        .await
                }
                None => {
                    handle
                        .http_client
                        .info_clearinghouse_state(&handle.account_address)
                        .await
                }
            };
            let raw_state = match raw_res {
                Ok(v) => v,
                Err(_) => {
                    snapshot.failed_clearinghouses.push(ch_label);
                    continue;
                }
            };
            let state = match parse_valid_clearinghouse_state(raw_state) {
                Ok(s) => s,
                Err(_) => {
                    snapshot.failed_clearinghouses.push(ch_label);
                    continue;
                }
            };
            let ch_slice: Vec<InstrumentAny> = ch_instruments.iter().copied().cloned().collect();
            match parse_clearinghouse_position_details(
                &state,
                None,
                &ch_slice,
                handle.account_id,
                ts_init,
            ) {
                Ok((details, complete)) => {
                    snapshot.positions.extend(details);
                    if complete {
                        for inst in ch_instruments {
                            snapshot.covered_instruments.insert(inst.id());
                        }
                    } else {
                        snapshot.failed_clearinghouses.push(ch_label);
                    }
                }
                Err(_) => {
                    snapshot.failed_clearinghouses.push(ch_label);
                }
            }
        }

        Ok(snapshot)
    }

    async fn query_open_orders(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        let handle = self.require_exec_handle()?;

        let mut dexes: std::collections::BTreeSet<Option<String>> =
            std::collections::BTreeSet::new();
        let mut by_coin: std::collections::HashMap<ustr::Ustr, &InstrumentAny> =
            std::collections::HashMap::with_capacity(instruments.len());
        for inst in instruments {
            if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                dexes.insert(Self::dex_for_instrument(inst));
            }
            by_coin.insert(inst.raw_symbol().inner(), inst);
        }
        if dexes.is_empty() {
            dexes.insert(None);
        }

        let target_dexes = resolve_open_order_dexes(&handle, dexes).await;

        let mut results: Vec<(Option<String>, VenueResult<Value>)> =
            stream::iter(target_dexes.into_iter().map(|dex| {
                let handle = &handle;
                async move {
                    let dex_label = dex.clone().unwrap_or_else(|| "default".to_owned());
                    let res = match timeout(
                        OPEN_ORDERS_DEX_TIMEOUT,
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
        let mut seen_oids = HashSet::new();
        for (_dex, res) in results {
            let response = res?;
            let parsed = parse_frontend_open_orders(response, &by_coin, &mut seen_oids)?;
            open_orders.extend(parsed);
        }
        Ok(open_orders)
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

/// Discovers active Hyperliquid clearinghouse DEXes for `query_open_orders` when more than
/// [`DIRECT_OPEN_ORDERS_SWEEP_THRESHOLD`] DEXes are loaded.
///
/// Queries `historicalOrders` and `userFills` concurrently with per-request timeouts; ONLY prunes
/// untouched permissionless HIP-3 DEXes when BOTH succeed and return strictly `< 2_000` rows
/// (always keeping the default DEX `None` plus every DEX appearing in orders or fills). On any
/// transport error, timeout, or capped (`>= 2_000`) response, fails closed and sweeps all DEXes.
async fn resolve_open_order_dexes(
    handle: &HyperliquidExecutionHandle,
    all_dexes: std::collections::BTreeSet<Option<String>>,
) -> std::collections::BTreeSet<Option<String>> {
    if all_dexes.len() <= DIRECT_OPEN_ORDERS_SWEEP_THRESHOLD {
        return all_dexes;
    }

    let (hist_res, fills_res) = tokio::join!(
        timeout(
            OPEN_ORDERS_HISTORY_TIMEOUT,
            handle
                .http_client
                .info_historical_orders(&handle.account_address),
        ),
        timeout(
            OPEN_ORDERS_HISTORY_TIMEOUT,
            handle.http_client.info_user_fills(&handle.account_address),
        ),
    );

    let (Ok(Ok(historical_orders)), Ok(Ok(fills))) = (hist_res, fills_res) else {
        return all_dexes;
    };

    if historical_orders.len() >= OPEN_ORDERS_HISTORY_CAP || fills.len() >= OPEN_ORDERS_HISTORY_CAP
    {
        return all_dexes;
    }

    let mut active: std::collections::BTreeSet<Option<String>> = std::collections::BTreeSet::new();
    active.insert(None);
    for entry in &historical_orders {
        if let Some((dex, _)) = entry.order.coin.split_once(':')
            && !dex.is_empty()
        {
            active.insert(Some(dex.to_owned()));
        }
    }
    for fill in &fills {
        if let Some((dex, _)) = fill.coin.split_once(':')
            && !dex.is_empty()
        {
            active.insert(Some(dex.to_owned()));
        }
    }
    active
}

fn parse_frontend_open_orders(
    response: Value,
    by_coin: &std::collections::HashMap<ustr::Ustr, &InstrumentAny>,
    seen_oids: &mut HashSet<u64>,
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
        if !seen_oids.insert(oid) {
            continue;
        }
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

        orders.push(VenueOpenOrder {
            instrument_id,
            venue_order_id: oid.to_string(),
            cloid,
            side,
            quantity,
            filled_qty,
            reduce_only,
        });
    }
    Ok(orders)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_frontend_open_orders_deduplicates_calculates_fills_and_rejects_malformed_payloads() {
        let mut seen = HashSet::new();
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

        let parsed = parse_frontend_open_orders(payload, &by_coin, &mut seen).unwrap();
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
            &mut HashSet::new(),
        )
        .expect_err("non-array frontendOpenOrders response must error");
        assert!(matches!(err, VenueError::InvalidSnapshot { .. }));
    }
}
