//! Direct Hyperliquid adapter bridging `vendor/nautilus-hyperliquid` into `velod`.

mod twap;

pub use nautilus_hyperliquid::{
    http::rate_limits::critical,
    velo::{AccountSnapshot, StartupPhase, StartupProgress, StartupTwapEvidence, TwapCancelWatch},
    websocket::{HyperliquidWebSocketClient, messages::WsTwapSliceFillData},
};
pub use twap::{VenueTwap, VenueTwapRequest};

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Debug,
    num::NonZeroU32,
    sync::Arc,
    time::Duration,
};

use crate::models::{
    BookFeedMode, VenueActiveAssetData, VenueFundingPayment, VenueMarginMode, VenueOpenOrder,
    VenuePositionDetails, VenuePositionSnapshot,
};
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_hyperliquid::{
    common::{
        consts::{HYPERLIQUID, HYPERLIQUID_VENUE},
        converters::hyperliquid_time_in_force_to_nautilus,
        enums::{
            HyperliquidEnvironment, HyperliquidInfoRequestType, HyperliquidLeverageType,
            HyperliquidProductType, HyperliquidTimeInForce,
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
            HyperliquidExchangeResponse, RESPONSE_STATUS_OK,
        },
        parse::parse_position_status_report,
        query::{ActiveAssetDataParams, InfoRequest, InfoRequestParams, UserTimeRangeParams},
    },
    velo::{
        DEFAULT_WS_ACTION_LIMIT, HyperliquidDataGates, HyperliquidDataHandleSlot,
        HyperliquidDataVeloConfig, HyperliquidExecutionGates, HyperliquidExecutionHandle,
        HyperliquidExecutionHandleSlot, HyperliquidExecutionVeloConfig, MAX_LEVERAGE_INFO_KEY,
    },
    websocket::OrderGate,
};
use nautilus_live::node::{LiveNodeBuilder, config::RoutingConfig};
use nautilus_model::{
    data::QuoteTick,
    enums::{AccountType, OmsType, OrderSide, OrderType, TimeInForce},
    events::AccountState,
    identifiers::{AccountId, ClientId, InstrumentId, Symbol, Venue},
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{sync::RwLock, time::timeout};
use velo_venues_core::{
    SimulatedVenueConfig, SimulatedVenueOptions, build_hyperliquid_simulated_venue,
};

use crate::{
    credentials::{AccountProfile, VenueCredentials, VenueEnvironment},
    error::{VenueError, VenueResult},
};

/// Fresh data for a single sweep. Only the DEX names carry over to a
/// post-action read, never the balances, positions or orders.
pub struct OrderSweep {
    pub orders: Vec<VenueOpenOrder>,
    pub builders: Vec<String>,
    pub image: Option<Box<nautilus_model::reports::ExecutionMassStatus>>,
}

/// Zero disables scheduleCancel. A positive timeout requires venue confirmation.
pub const DEFAULT_DMS_TIMEOUT_SECS: u64 = 0;
pub const MIN_DMS_TIMEOUT_SECS: u64 = 15;

const MAX_DEX_QUERY_CONCURRENCY: usize = 16;
const PER_DEX_QUERY_TIMEOUT: Duration = Duration::from_secs(6);
const VAULT_TOKEN_PREFIX: &str = "vntls:";

#[derive(Clone, Debug)]
pub struct HyperliquidLiveOptions {
    pub perp_dex_scope: PerpDexScope,
    pub environment: VenueEnvironment,
    pub account_id: Option<AccountId>,
    pub account_profile: AccountProfile,
    pub connect_execution: bool,
    pub ws_action_limit: usize,
    pub book_feed: BookFeedMode,
    pub base_url_http: Option<String>,
    pub base_url_ws: Option<String>,
    pub base_url_exchange: Option<String>,
    pub ws_post_timeout_secs: u64,
    pub normalize_prices: bool,
    pub include_builder_attribution: bool,
    pub include_outcomes: bool,
    pub auto_open_recovery_on_connect: bool,
    pub scheduled_cancel_timeout_secs: Option<u64>,
    pub default_order_ttl_ms: Option<u64>,
}

impl Default for HyperliquidLiveOptions {
    fn default() -> Self {
        Self {
            environment: VenueEnvironment::Testnet,
            account_id: None,
            account_profile: AccountProfile::default(),
            connect_execution: true,
            perp_dex_scope: PerpDexScope::AutoAll,
            ws_action_limit: DEFAULT_WS_ACTION_LIMIT,
            book_feed: BookFeedMode::default(),
            base_url_http: None,
            base_url_ws: None,
            base_url_exchange: None,
            ws_post_timeout_secs: 10,
            normalize_prices: false,
            include_builder_attribution: false,
            include_outcomes: false,
            auto_open_recovery_on_connect: false,
            scheduled_cancel_timeout_secs: None,
            default_order_ttl_ms: None,
        }
    }
}

pub struct HyperliquidLiveRegistration {
    pub builder: LiveNodeBuilder,
    pub adapter: Arc<HyperliquidAdapter>,
    pub account_id: AccountId,
    pub account_address: Option<String>,
    pub connection_gate: Option<OrderGate>,
    pub recovery_gate: Option<OrderGate>,
    pub opening_gate: Option<OrderGate>,
    pub market_gate: Option<OrderGate>,
}

impl Debug for HyperliquidLiveRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HyperliquidLiveRegistration")
            .field("account_id", &self.account_id)
            .field("account_address", &self.account_address)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct HyperliquidAdapter {
    environment: HyperliquidEnvironment,
    exec_handle_slot: HyperliquidExecutionHandleSlot,
    data_handle_slot: HyperliquidDataHandleSlot,
    exec_gates: Option<HyperliquidExecutionGates>,
    data_gates: HyperliquidDataGates,
    fallback_http: HyperliquidHttpClient,
    perp_dexs_cache: Arc<RwLock<Option<Vec<Option<String>>>>>,
    user_abstraction_cache: Arc<RwLock<Option<String>>>,
}

impl HyperliquidAdapter {
    #[must_use]
    pub fn venue_id() -> Venue {
        *HYPERLIQUID_VENUE
    }
    #[must_use]
    pub const fn default_oms_type() -> OmsType {
        OmsType::Netting
    }
    #[must_use]
    pub const fn default_account_type() -> AccountType {
        AccountType::Margin
    }

    pub fn build_simulated_venue(
        opts: &SimulatedVenueOptions,
    ) -> VenueResult<SimulatedVenueConfig> {
        build_hyperliquid_simulated_venue(opts)
            .map_err(|error| VenueError::invalid_input("invalid_leverage", error.to_string()))
    }

    pub fn register_live_clients(
        builder: LiveNodeBuilder,
        creds: Option<&VenueCredentials>,
        opts: &HyperliquidLiveOptions,
    ) -> VenueResult<HyperliquidLiveRegistration> {
        let hl_env = match opts.environment {
            VenueEnvironment::Mainnet => HyperliquidEnvironment::Mainnet,
            VenueEnvironment::Testnet | VenueEnvironment::Paper => HyperliquidEnvironment::Testnet,
        };
        let account_id = opts
            .account_id
            .unwrap_or_else(|| AccountId::from("HYPERLIQUID-001"));
        let (data_gates, data_handle_slot) = (
            HyperliquidDataGates::new(),
            HyperliquidDataHandleSlot::new(),
        );
        let book_feed = match opts.book_feed {
            BookFeedMode::Snapshot => HyperliquidBookFeed::L2Book,
            BookFeedMode::Compact => HyperliquidBookFeed::L2,
        };
        let mut product_types = vec![HyperliquidProductType::Perp, HyperliquidProductType::Spot];
        if opts.include_outcomes {
            product_types.push(HyperliquidProductType::Outcome);
        }
        let data_cfg = HyperliquidDataClientConfig::builder()
            .product_types(product_types.clone())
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
            Box::new(HyperliquidVeloDataClientFactory::new(
                HyperliquidDataVeloConfig {
                    gates: data_gates.clone(),
                    handle_slot: data_handle_slot.clone(),
                },
            )),
            Box::new(data_cfg),
            routing.clone(),
        )?;

        let (mut exec_gates, exec_handle_slot) = (
            HyperliquidExecutionGates::new().with_market_gate(data_gates.market.clone()),
            HyperliquidExecutionHandleSlot::new(),
        );
        exec_gates.startup_progress = data_gates.startup_progress.clone();
        let mut resolved_account_address = None;
        if opts.connect_execution {
            let creds = creds.ok_or_else(|| VenueError::Credentials {
                venue: *HYPERLIQUID_VENUE,
                message: "Hyperliquid live execution requires credentials".to_owned(),
            })?;
            resolved_account_address = creds.account_address.clone();
            let derived_exchange_url = opts.base_url_exchange.clone().or_else(|| {
                opts.base_url_http.as_deref().map(|http| {
                    let t = http.trim_end_matches('/');
                    format!("{}/exchange", t.strip_suffix("/info").unwrap_or(t))
                })
            });
            let exec_cfg = HyperliquidExecutionClientConfig::builder()
                .product_types(product_types)
                .account_id(account_id)
                .environment(hl_env)
                .private_key(SecretString::from(creds.api_secret.clone()))
                .normalize_prices(opts.normalize_prices)
                .include_builder_attribution(opts.include_builder_attribution)
                .ws_post_timeout_secs(opts.ws_post_timeout_secs)
                .maybe_scheduled_cancel_timeout_secs(
                    opts.scheduled_cancel_timeout_secs.filter(|&s| s != 0),
                )
                .maybe_account_address(creds.account_address.clone())
                .maybe_vault_address(creds.vault_address.clone())
                .maybe_base_url_http(opts.base_url_http.clone())
                .maybe_base_url_ws(opts.base_url_ws.clone())
                .maybe_base_url_exchange(derived_exchange_url)
                .build();
            let exec_velo = HyperliquidExecutionVeloConfig {
                perp_dex_scope: opts.perp_dex_scope.clone(),
                action_limit: opts.ws_action_limit,
                gates: exec_gates.clone(),
                handle_slot: exec_handle_slot.clone(),
                auto_open_recovery_on_connect: opts.auto_open_recovery_on_connect,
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
        let adapter = Arc::new(Self::from_slots(
            hl_env,
            exec_handle_slot,
            data_handle_slot,
            opts.connect_execution.then(|| exec_gates.clone()),
            data_gates.clone(),
            fallback_http,
        ));
        Ok(HyperliquidLiveRegistration {
            builder,
            adapter,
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
            perp_dexs_cache: Arc::new(RwLock::new(None)),
            user_abstraction_cache: Arc::new(RwLock::new(None)),
        }
    }

    #[must_use]
    pub fn venue(&self) -> Venue {
        *HYPERLIQUID_VENUE
    }
    #[must_use]
    pub const fn environment(&self) -> HyperliquidEnvironment {
        self.environment
    }
    #[must_use]
    pub fn execution_handle(&self) -> Option<HyperliquidExecutionHandle> {
        self.exec_handle_slot.get()
    }
    /// Local snapshot of the live account's gates and action allowance. No network I/O.
    #[must_use]
    pub fn execution_health(&self) -> Option<serde_json::Value> {
        self.exec_gates
            .as_ref()
            .map(HyperliquidExecutionGates::execution_health)
    }
    #[must_use]
    pub fn account_address(&self) -> Option<String> {
        self.exec_handle_slot.get().map(|h| h.account_address)
    }
    #[must_use]
    pub fn account_activity(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.exec_gates
            .as_ref()
            .map(|g| Arc::clone(&g.account_activity))
    }
    #[must_use]
    pub fn connection_gate(&self) -> Option<OrderGate> {
        self.exec_gates.as_ref().map(|g| g.connection.clone())
    }
    #[must_use]
    pub fn recovery_gate(&self) -> Option<OrderGate> {
        self.exec_gates.as_ref().map(|g| g.recovery.clone())
    }
    #[must_use]
    pub fn opening_gate(&self) -> Option<OrderGate> {
        self.exec_gates.as_ref().map(|g| g.opening.clone())
    }
    #[must_use]
    pub fn latest_equity_usdc(&self) -> Option<Decimal> {
        self.exec_gates
            .as_ref()
            .and_then(HyperliquidExecutionGates::latest_equity_usdc)
    }
    #[must_use]
    pub fn startup_progress(&self) -> StartupProgress {
        self.data_gates.startup_progress.clone()
    }

    #[must_use]
    pub fn quote_confirmed(&self, coin: &str) -> bool {
        self.data_gates.quote_confirmed(coin)
    }

    #[must_use]
    pub fn market_gate(&self) -> Option<OrderGate> {
        Some(self.data_gates.market.clone())
    }
    #[must_use]
    pub fn instrument_market_gate(&self, id: InstrumentId) -> Option<OrderGate> {
        Some(self.data_gates.instrument_gate(id))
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
        self.exec_handle_slot
            .get()
            .map(|h| h.http_client)
            .or_else(|| self.data_handle_slot.get().map(|h| h.http_client))
            .unwrap_or_else(|| self.fallback_http.clone())
    }

    fn asset_index(handle: &HyperliquidExecutionHandle, inst: &InstrumentAny) -> VenueResult<u32> {
        handle
            .http_client
            .get_asset_index(inst.id().symbol.as_str())
            .or_else(|| {
                inst.info()?
                    .get_u64(nautilus_hyperliquid::common::consts::ASSET_INDEX_INFO_KEY)?
                    .try_into()
                    .ok()
            })
            .ok_or_else(|| {
                VenueError::invalid_input(
                    "asset_not_found",
                    format!("Asset index unavailable for {}", inst.id()),
                )
            })
    }

    pub async fn cached_perp_dexs(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<Option<String>>> {
        let required: BTreeSet<Option<String>> = std::iter::once(None)
            .chain(
                instruments
                    .iter()
                    .filter(|i| matches!(i, InstrumentAny::CryptoPerpetual(_)))
                    .map(|i| perp_dex_from_coin(i.raw_symbol().as_str())),
            )
            .collect();
        if let Some(cached) = self.perp_dexs_cache.read().await.as_ref()
            && required.iter().all(|dex| cached.contains(dex))
        {
            return Ok(cached.clone());
        }
        self.refresh_perp_dexs(instruments).await
    }

    pub async fn refresh_perp_dexs(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<Option<String>>> {
        let authoritative = timeout(
            PER_DEX_QUERY_TIMEOUT,
            self.http_client().info_authoritative_perp_dex_names(),
        )
        .await
        .map_err(|_| transport_err("Hyperliquid perpDexs metadata fetch timed out"))?
        .map_err(map_transport_error)?;
        let mut merged: BTreeSet<Option<String>> = authoritative.into_iter().collect();
        merged.insert(None);
        for inst in instruments
            .iter()
            .filter(|i| matches!(i, InstrumentAny::CryptoPerpetual(_)))
        {
            merged.insert(perp_dex_from_coin(inst.raw_symbol().as_str()));
        }
        let result: Vec<Option<String>> = merged.into_iter().collect();
        *self.perp_dexs_cache.write().await = Some(result.clone());
        Ok(result)
    }

    pub async fn cached_user_abstraction(&self) -> VenueResult<String> {
        if let Some(cached) = self.user_abstraction_cache.read().await.as_ref() {
            return Ok(cached.clone());
        }
        let handle = self.require_exec_handle()?;
        let raw = handle
            .send_info_request_raw(&InfoRequest::user_abstraction(&handle.account_address))
            .await
            .map_err(map_transport_error)?;
        let value = raw
            .as_str()
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| raw.to_string());
        *self.user_abstraction_cache.write().await = Some(value.clone());
        Ok(value)
    }

    pub async fn query_account_state(&self) -> VenueResult<AccountState> {
        let h = self.require_exec_handle()?;
        let (state, equity) = h
            .http_client
            .request_account_state_with_equity(&h.account_address)
            .await
            .map_err(map_transport_error)?;
        if let Some(eq) = equity {
            h.gates.set_latest_equity_usdc(eq);
        }
        Ok(state)
    }

    pub async fn query_order_status(&self, id: &str) -> VenueResult<Option<OrderStatusReport>> {
        let h = self.require_exec_handle()?;
        h.http_client
            .request_order_status_by_key(&h.account_address, id)
            .await
            .map_err(map_order_query_error)
    }

    pub async fn query_order_history(
        &self,
        instrument: Option<InstrumentId>,
    ) -> VenueResult<Vec<OrderStatusReport>> {
        let h = self.require_exec_handle()?;
        h.http_client
            .request_historical_order_status_reports(&h.account_address, instrument)
            .await
            .map_err(map_order_query_error)
    }

    pub async fn query_fills(
        &self,
        instrument: Option<InstrumentId>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> VenueResult<Vec<FillReport>> {
        let h = self.require_exec_handle()?;
        h.http_client
            .request_query_fill_rows(&h.account_address, instrument, start_ms, end_ms)
            .await
            .map_err(map_transport_error)
    }

    pub async fn set_leverage(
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
        let action = HyperliquidExchangeAction::UpdateLeverage {
            asset: Self::asset_index(&handle, instrument)?,
            is_cross: cross,
            leverage,
        };
        let resp = post_action_response(
            handle.post_extension_action(&action).await,
            "default",
            "margin_update_rejected",
            "margin_update_outcome_unknown",
            "No definitive Hyperliquid margin update result. Check positions before retrying.",
        )?;
        if resp == json!({"type": "default"}) {
            Ok(())
        } else {
            Err(VenueError::outcome_unknown(
                "margin_update_outcome_unknown",
                "Unexpected Hyperliquid margin update response.",
            ))
        }
    }

    pub async fn query_active_asset_data(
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
        let lev = &response["leverage"];
        let mode = match lev["type"].as_str() {
            Some("cross") => VenueMarginMode::Cross,
            Some("isolated") => VenueMarginMode::Isolated,
            other => {
                return Err(invalid_snapshot(format!(
                    "Unexpected leverage mode: {other:?}"
                )));
            }
        };
        let leverage = lev["value"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .filter(|&v| v > 0)
            .ok_or_else(|| invalid_snapshot("Missing or invalid leverage in activeAssetData"))?;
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

    pub async fn query_funding_history(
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
        let Value::Array(rows) = handle
            .send_info_request_raw(&request)
            .await
            .map_err(map_transport_error)?
        else {
            return Err(invalid_snapshot(
                "Hyperliquid funding response is not an array",
            ));
        };
        let target_coin = instrument.map(Instrument::raw_symbol);
        let mut payments = Vec::new();
        for row in rows {
            let ts_ms = row["time"]
                .as_u64()
                .ok_or_else(|| invalid_snapshot("Funding entry missing timestamp"))?;
            let delta = &row["delta"];
            if let Some(target) = target_coin
                && delta["coin"].as_str().unwrap_or_default() != target.as_str()
            {
                continue;
            }
            let amount = Money::from_decimal(
                parse_decimal_field(&delta["usdc"], "funding usdc")?,
                Currency::USDC(),
            )
            .map_err(|e| invalid_snapshot(format!("Invalid funding amount: {e}")))?;
            payments.push(VenueFundingPayment {
                ts_ms,
                instrument_id: instrument.map(Instrument::id),
                amount,
                position_size: parse_decimal_field(&delta["szi"], "funding szi")?,
                funding_rate: parse_decimal_field(&delta["fundingRate"], "fundingRate")?,
            });
        }
        Ok(payments)
    }

    pub async fn query_position_details(
        &self,
        instrument: Option<&InstrumentAny>,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenuePositionDetails>> {
        if let Some(inst) = instrument {
            let handle = self.require_exec_handle()?;
            let dex = perp_dex_from_coin(inst.raw_symbol().as_str());
            let raw = fetch_clearinghouse_state(&handle, dex.as_deref()).await?;
            let state = parse_valid_clearinghouse_state(raw).map_err(invalid_snapshot)?;
            let ts_init = get_atomic_clock_realtime().get_time_ns();
            return parse_clearinghouse_position_details(
                &state,
                Some(inst),
                instruments,
                handle.account_id,
                ts_init,
            )
            .map(|(d, _)| d);
        }
        let snapshot = self.query_all_position_snapshots(instruments).await?;
        if !snapshot.failed_clearinghouses.is_empty() {
            return Err(transport_err(format!(
                "Incomplete position snapshot; failed clearinghouses: {}",
                snapshot.failed_clearinghouses.join(", ")
            )));
        }
        Ok(snapshot.positions)
    }

    pub async fn query_all_position_snapshots(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<VenuePositionSnapshot> {
        let handle = self.require_exec_handle()?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut by_dex: BTreeMap<Option<String>, Vec<InstrumentAny>> =
            BTreeMap::from([(None, Vec::new())]);
        for inst in instruments
            .iter()
            .filter(|i| matches!(i, InstrumentAny::CryptoPerpetual(_)))
        {
            by_dex
                .entry(perp_dex_from_coin(inst.raw_symbol().as_str()))
                .or_default()
                .push(inst.clone());
        }
        let account_id = handle.account_id;
        let outcomes = run_bounded_concurrent(
            by_dex.into_iter().collect(),
            MAX_DEX_QUERY_CONCURRENCY,
            |(dex, insts)| {
                let handle = handle.clone();
                async move {
                    let label = dex.clone().unwrap_or_else(|| "default".to_owned());
                    match timeout(
                        PER_DEX_QUERY_TIMEOUT,
                        fetch_clearinghouse_state(&handle, dex.as_deref()),
                    )
                    .await
                    {
                        Ok(Ok(raw)) => evaluate_dex_clearinghouse_state(
                            &label, raw, &insts, account_id, ts_init,
                        ),
                        Ok(Err(err)) => DexPositionOutcome::failed(format!("{label} ({err})")),
                        Err(_) => DexPositionOutcome::failed(format!(
                            "{label} (timed out after {}s)",
                            PER_DEX_QUERY_TIMEOUT.as_secs()
                        )),
                    }
                }
            },
        )
        .await;
        let mut snapshot = VenuePositionSnapshot::default();
        for o in outcomes {
            snapshot.positions.extend(o.positions);
            snapshot.covered_instruments.extend(o.covered);
            if let Some(f) = o.failure {
                snapshot.failed_clearinghouses.push(f);
            }
        }
        Ok(snapshot)
    }

    pub async fn query_open_orders(
        &self,
        instruments: &[InstrumentAny],
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        self.query_scoped_open_orders(instruments, None).await
    }

    pub async fn query_scoped_open_orders(
        &self,
        instruments: &[InstrumentAny],
        scope: Option<InstrumentId>,
    ) -> VenueResult<Vec<VenueOpenOrder>> {
        HyperliquidWebSocketClient::observe_snapshot(self.query_order_sweep(
            instruments,
            scope,
            None,
        ))
        .await
        .map(|sweep| sweep.orders)
    }

    // Ordinary cancellation does not need positions. A force sweep may
    // carry a clean discovery image up to the first write or evidence change.
    pub async fn query_order_sweep(
        &self,
        instruments: &[InstrumentAny],
        scope: Option<InstrumentId>,
        close_client: Option<ClientId>,
    ) -> VenueResult<OrderSweep> {
        let handle = self.require_exec_handle()?;
        let started = get_atomic_clock_realtime().get_time_ns();
        // One REST request per builder DEX exhausts the shared budget before an
        // emergency sweep can finish. Use the same reader as account recovery.
        // Only actual snapshots count. Backfill every missing DEX over REST.
        let (snapshots, states) = if let Some(id) = scope {
            let inst = instruments
                .iter()
                .find(|i| i.id() == id)
                .ok_or_else(|| invalid_snapshot(format!("Missing instrument {id}")))?;
            let (dex, include_spot) = scoped_market(inst);
            if let Some(client) = close_client {
                let scoped = Box::pin(handle.verify_scoped_execution_snapshot(
                    client,
                    dex.as_deref(),
                    include_spot,
                ))
                .await
                .map_err(|e| invalid_snapshot(format!("venue_positions_incomplete: {e}")))?;
                let reports = scoped.mass.order_reports();
                // Even a sibling order on the DEX prevents reuse, but it
                // must never become a cancellation target of this sweep.
                let empty = reports.is_empty();
                let orders = reports
                    .into_values()
                    .filter(|r| r.instrument_id == id && !r.order_status.is_closed())
                    .map(scoped_open_order)
                    .collect::<VenueResult<_>>()?;
                return Ok(OrderSweep {
                    orders,
                    builders: dex.into_iter().collect(),
                    image: empty.then(|| Box::new(scoped.mass)),
                });
            }
            HyperliquidWebSocketClient::scoped_progress();
            let payload = timeout(
                PER_DEX_QUERY_TIMEOUT,
                handle.frontend_open_orders(dex.as_deref()),
            )
            .await
            .map_err(|_| transport_err("frontendOpenOrders timed out"))?
            .map_err(map_transport_error)?;
            (BTreeMap::from([(dex, payload)]), BTreeMap::new())
        } else {
            handle
                .http_client
                .mirror_rows(&handle.account_address, &handle.ws_client, &[], &[])
                .await
                .map_err(|e| invalid_snapshot(format!("venue_positions_incomplete: {e}")))?
        };
        let by_coin: HashMap<ustr::Ustr, &InstrumentAny> = instruments
            .iter()
            .map(|i| (i.raw_symbol().inner(), i))
            .collect();
        let builders = snapshots.keys().flatten().cloned().collect();
        if scope.is_none()
            && snapshots.keys().any(Option::is_some)
            && let Some(client_id) = close_client
            && snapshots.iter().all(|(dex, rows)| {
                states.contains_key(dex) && rows.as_array().is_some_and(Vec::is_empty)
            })
        {
            let image = handle
                .http_client
                .execution_snapshot_from_sweep(
                    &handle.account_address,
                    &handle.ws_client,
                    client_id,
                    started,
                    snapshots,
                    states,
                )
                .await
                .map_err(|e| invalid_snapshot(format!("venue_positions_incomplete: {e}")))?;
            return Ok(OrderSweep {
                orders: Vec::new(),
                builders,
                image: Some(Box::new(image)),
            });
        }
        let (mut seen, mut all_orders) = (HashMap::new(), Vec::new());
        for (dex, payload) in snapshots {
            all_orders.extend(parse_frontend_open_orders(
                payload,
                &by_coin,
                dex.as_deref(),
                &mut seen,
            )?);
        }
        all_orders.retain(|order| scope.is_none_or(|id| order.instrument_id == id));
        Ok(OrderSweep {
            orders: all_orders,
            builders,
            image: None,
        })
    }

    pub async fn cancel_venue_order(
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
        let action = HyperliquidExchangeAction::Cancel {
            cancels: vec![HyperliquidExchangeCancelOrderRequest {
                asset: Self::asset_index(&handle, instrument)?,
                oid,
            }],
            fast: None,
        };
        let response = post_action_response(
            handle.post_extension_action(&action).await,
            "cancel",
            "cancel_rejected",
            "cancel_outcome_unknown",
            "No definitive Hyperliquid order cancellation result. Check open orders before retrying.",
        )?;
        let first = &response["data"]["statuses"][0];
        if first == "success" {
            return Ok(());
        }
        if let Some(msg) = first["error"].as_str().filter(|m| !m.is_empty()) {
            return Err(VenueError::rejected("cancel_rejected", msg));
        }
        Err(VenueError::outcome_unknown(
            "cancel_outcome_unknown",
            "No definitive Hyperliquid order cancellation result. Check open orders before retrying.",
        ))
    }

    pub async fn query_quote(&self, instrument: &InstrumentAny) -> VenueResult<QuoteTick> {
        let book = self
            .http_client()
            .info_l2_book(instrument.raw_symbol().as_str())
            .await
            .map_err(map_transport_error)?;
        let bid = book.levels[0].first().ok_or_else(|| {
            invalid_snapshot(format!(
                "No bid level in L2 snapshot for {}",
                instrument.id()
            ))
        })?;
        let ask = book.levels[1].first().ok_or_else(|| {
            invalid_snapshot(format!(
                "No ask level in L2 snapshot for {}",
                instrument.id()
            ))
        })?;
        let ts_event = millis_to_nanos(book.time).map_err(|e| invalid_snapshot(e.to_string()))?;
        let (pp, sp) = (instrument.price_precision(), instrument.size_precision());
        Ok(QuoteTick::new(
            instrument.id(),
            Price::from_decimal_dp(bid.px, pp)
                .map_err(|e| invalid_snapshot(format!("Price precision error: {e}")))?,
            Price::from_decimal_dp(ask.px, pp)
                .map_err(|e| invalid_snapshot(format!("Price precision error: {e}")))?,
            Quantity::from_decimal_dp(bid.sz, sp)
                .map_err(|e| invalid_snapshot(format!("Quantity precision error: {e}")))?,
            Quantity::from_decimal_dp(ask.sz, sp)
                .map_err(|e| invalid_snapshot(format!("Quantity precision error: {e}")))?,
            ts_event,
            get_atomic_clock_realtime().get_time_ns(),
        ))
    }

    pub async fn query_mark_price(&self, instrument: &InstrumentAny) -> VenueResult<Option<Price>> {
        if let Ok(data) = self.query_active_asset_data(instrument).await
            && data.mark_price.is_some()
        {
            return Ok(data.mark_price);
        }
        let q = self.query_quote(instrument).await?;
        let mid = (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO;
        Ok(Price::from_decimal_dp(mid, instrument.price_precision()).ok())
    }
}

async fn fetch_clearinghouse_state(
    handle: &HyperliquidExecutionHandle,
    dex: Option<&str>,
) -> VenueResult<Value> {
    match dex {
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
    }
    .map_err(map_transport_error)
}

fn build_fallback_http(
    env: HyperliquidEnvironment,
    base_url: Option<&str>,
) -> VenueResult<HyperliquidHttpClient> {
    let mut client = HyperliquidHttpClient::new(env, 10, None)
        .map_err(|e| transport_err(format!("Failed to construct Hyperliquid HTTP client: {e}")))?;
    if let Some(url) = base_url {
        client.set_base_info_url(url.to_owned());
    }
    Ok(client)
}

fn checked_leverage(inst: &dyn Instrument, leverage: NonZeroU32) -> VenueResult<u32> {
    let lev = leverage.get();
    if let Some(max) = inst
        .info()
        .and_then(|i| i.get_u64(MAX_LEVERAGE_INFO_KEY))
        .filter(|&m| u64::from(lev) > m)
    {
        return Err(VenueError::invalid_input(
            "invalid_leverage",
            format!("{} maximum leverage is {max}x", inst.raw_symbol()),
        ));
    }
    Ok(lev)
}

fn post_action_response(
    result: Result<HyperliquidExchangeResponse, HyperliquidError>,
    action_type: &str,
    rejection_code: &'static str,
    unknown_code: &'static str,
    unknown_msg: &'static str,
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
        Err(HyperliquidError::OrderNotSent(d)) => Err(VenueError::OrderNotSent(d)),
        Err(HyperliquidError::BadRequest(m)) if m.starts_with("API error: ") => {
            Err(VenueError::rejected(rejection_code, m))
        }
        Err(HyperliquidError::Auth(_)) => Err(VenueError::rejected(
            rejection_code,
            "Hyperliquid rejected authorization",
        )),
        Err(err @ (HyperliquidError::RateLimit { .. } | HyperliquidError::NonceWindow(_))) => {
            Err(VenueError::rejected(rejection_code, err.to_string()))
        }
        _ => Err(VenueError::outcome_unknown(unknown_code, unknown_msg)),
    }
}

fn parse_valid_clearinghouse_state(raw_state: Value) -> Result<ClearinghouseState, String> {
    let obj = raw_state
        .as_object()
        .ok_or("clearinghouseState response is not a JSON object")?;
    if let Some(err) = obj.get("error") {
        return Err(format!("clearinghouseState returned venue error: {err}"));
    }
    if !obj.get("assetPositions").is_some_and(Value::is_array) {
        return Err("clearinghouseState response missing assetPositions array".to_owned());
    }
    serde_json::from_value(raw_state).map_err(|e| format!("Malformed clearinghouseState: {e}"))
}

#[cfg(test)]
fn missing_order_snapshots(
    directory: Vec<Option<String>>,
    clearinghouses: impl Iterator<Item = Option<String>>,
    snapshots: &BTreeMap<Option<String>, Value>,
) -> Vec<Option<String>> {
    directory
        .into_iter()
        .chain(clearinghouses)
        .chain([None])
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|dex| !snapshots.contains_key(dex))
        .collect()
}

pub fn scoped_market(inst: &InstrumentAny) -> (Option<String>, bool) {
    match inst {
        InstrumentAny::CryptoPerpetual(_) => {
            (perp_dex_from_coin(inst.raw_symbol().as_str()), false)
        }
        _ => (None, true),
    }
}

fn scoped_open_order(row: OrderStatusReport) -> VenueResult<VenueOpenOrder> {
    Ok(VenueOpenOrder {
        instrument_id: row.instrument_id,
        venue_order_id: row.venue_order_id.to_string(),
        cloid: row.client_order_id.map(|id| id.to_string()),
        side: row
            .order_side
            .ok_or_else(|| invalid_snapshot("Missing open order side"))?,
        quantity: row.quantity.as_decimal(),
        filled_qty: row.filled_qty.as_decimal(),
        order_type: row.order_type,
        time_in_force: row.time_in_force,
        post_only: row.post_only,
        ts_accepted: row.ts_accepted,
        limit_price: row.price.map(|p| p.as_decimal()),
        trigger_price: row.trigger_price.map(|p| p.as_decimal()),
        reduce_only: row.reduce_only,
    })
}

fn parse_frontend_open_orders(
    response: Value,
    by_coin: &HashMap<ustr::Ustr, &InstrumentAny>,
    source: Option<&str>,
    seen_oids: &mut HashMap<u64, (Option<String>, Value)>,
) -> VenueResult<Vec<VenueOpenOrder>> {
    let Value::Array(rows) = response else {
        return Err(invalid_snapshot(
            "Hyperliquid frontendOpenOrders response is not an array",
        ));
    };
    let mut orders = Vec::with_capacity(rows.len());
    for row in rows {
        let coin = row["coin"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid_snapshot("Hyperliquid open order is missing coin"))?;
        let oid = row["oid"].as_u64().filter(|&id| id != 0).ok_or_else(|| {
            invalid_snapshot(format!(
                "Hyperliquid open order on {coin} is missing a valid oid"
            ))
        })?;
        let side = match row["side"].as_str() {
            Some("B") => OrderSide::Buy,
            Some("A") => OrderSide::Sell,
            _ => {
                return Err(invalid_snapshot(format!(
                    "Hyperliquid open order {oid} has an invalid side"
                )));
            }
        };
        let remaining_sz = parse_decimal_field(&row["sz"], "sz")?.abs();
        let orig_sz = row
            .get("origSz")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str_exact(s).ok())
            .map(|d| d.abs())
            .unwrap_or(remaining_sz);
        let quantity = orig_sz.max(remaining_sz);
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
                .map_or(OrderType::Limit, |(k, m)| parse_trigger_order_type(m, &k)),
        };
        let instrument_id = by_coin
            .get(&ustr::Ustr::from(coin))
            .map(|i| i.id())
            .unwrap_or_else(|| InstrumentId::new(Symbol::from(coin), *HYPERLIQUID_VENUE));
        let opt_pos = |k: &str| {
            row[k]
                .as_str()
                .and_then(|s| Decimal::from_str_exact(s).ok())
                .filter(|v| *v > Decimal::ZERO)
        };
        let order = VenueOpenOrder {
            instrument_id,
            venue_order_id: oid.to_string(),
            cloid: row
                .get("cloid")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            side,
            quantity,
            filled_qty: (quantity - remaining_sz).max(Decimal::ZERO),
            order_type,
            time_in_force: tif.map_or(TimeInForce::Gtc, hyperliquid_time_in_force_to_nautilus),
            post_only: matches!(tif, Some(HyperliquidTimeInForce::Alo)),
            ts_accepted: UnixNanos::from(
                row["timestamp"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_mul(1_000_000),
            ),
            limit_price: opt_pos("limitPx"),
            trigger_price: opt_pos("triggerPx"),
            reduce_only: row
                .get("reduceOnly")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        };
        if let Some((dex, orig)) = seen_oids.get(&oid) {
            if dex.as_deref() != source || *orig != row {
                return Err(invalid_snapshot(format!(
                    "Conflicting open orders for oid {oid}"
                )));
            }
            continue;
        }
        seen_oids.insert(oid, (source.map(str::to_owned), row));
        orders.push(order);
    }
    Ok(orders)
}

fn parse_clearinghouse_position_details(
    state: &ClearinghouseState,
    instrument: Option<&InstrumentAny>,
    instruments: &[InstrumentAny],
    account_id: AccountId,
    ts_init: UnixNanos,
) -> VenueResult<(Vec<VenuePositionDetails>, bool)> {
    let (mut details, mut complete) = (Vec::new(), true);
    for asset_pos in &state.asset_positions {
        let pos = &asset_pos.position;
        let matched = instrument
            .filter(|i| i.raw_symbol().as_str() == pos.coin)
            .or_else(|| {
                instruments
                    .iter()
                    .find(|i| i.raw_symbol().as_str() == pos.coin)
            });
        let Some(inst) = matched else {
            if instrument.is_none() && !pos.szi.is_zero() {
                complete = false;
            }
            continue;
        };
        if instrument.is_some() && inst.raw_symbol().as_str() != pos.coin {
            continue;
        }
        let json_val = serde_json::to_value(asset_pos)
            .map_err(|e| invalid_snapshot(format!("Could not serialize position snapshot: {e}")))?;
        let position = parse_position_status_report(&json_val, inst, account_id, ts_init)
            .map_err(|e| invalid_snapshot(format!("Could not parse position report: {e}")))?;
        let mode = match pos.leverage.leverage_type {
            HyperliquidLeverageType::Cross => Some(VenueMarginMode::Cross),
            HyperliquidLeverageType::Isolated => Some(VenueMarginMode::Isolated),
            HyperliquidLeverageType::Unknown => None,
        };
        let mark_price = (!pos.szi.is_zero())
            .then(|| (pos.position_value / pos.szi.abs()).normalize())
            .and_then(|px| Price::from_decimal_dp(px, inst.price_precision()).ok());
        details.push(VenuePositionDetails {
            position,
            mark_price,
            unrealized_pnl: Money::from_decimal(pos.unrealized_pnl, Currency::USDC()).ok(),
            margin_used: Money::from_decimal(pos.margin_used, Currency::USDC()).ok(),
            leverage: Some(pos.leverage.value),
            mode,
        });
    }
    Ok((details, complete))
}

struct DexPositionOutcome {
    positions: Vec<VenuePositionDetails>,
    covered: Vec<InstrumentId>,
    failure: Option<String>,
}
impl DexPositionOutcome {
    fn failed(msg: String) -> Self {
        Self {
            positions: Vec::new(),
            covered: Vec::new(),
            failure: Some(msg),
        }
    }
}

fn evaluate_dex_clearinghouse_state(
    label: &str,
    raw: Value,
    insts: &[InstrumentAny],
    account_id: AccountId,
    ts_init: UnixNanos,
) -> DexPositionOutcome {
    let state = match parse_valid_clearinghouse_state(raw) {
        Ok(s) => s,
        Err(e) => return DexPositionOutcome::failed(format!("{label} ({e})")),
    };
    match parse_clearinghouse_position_details(&state, None, insts, account_id, ts_init) {
        Ok((positions, true)) => DexPositionOutcome {
            positions,
            covered: insts.iter().map(Instrument::id).collect(),
            failure: None,
        },
        Ok((positions, false)) => DexPositionOutcome {
            failure: Some(format!(
                "{label} (unknown non-zero position; parsed {} known)",
                positions.len()
            )),
            positions,
            covered: Vec::new(),
        },
        Err(e) => DexPositionOutcome::failed(format!("{label} ({e})")),
    }
}

fn invalid_snapshot(m: impl Into<String>) -> VenueError {
    VenueError::InvalidSnapshot {
        venue: *HYPERLIQUID_VENUE,
        message: m.into(),
    }
}
fn transport_err(m: impl Into<String>) -> VenueError {
    VenueError::Transport {
        venue: *HYPERLIQUID_VENUE,
        message: m.into(),
    }
}
fn map_order_query_error(e: HyperliquidError) -> VenueError {
    match e {
        HyperliquidError::Decode(m) => invalid_snapshot(m),
        o => map_transport_error(o),
    }
}
fn map_transport_error(e: HyperliquidError) -> VenueError {
    match e {
        HyperliquidError::OrderNotSent(d) => VenueError::OrderNotSent(d),
        o => transport_err(o.to_string()),
    }
}
fn parse_decimal_field(v: &Value, label: &str) -> VenueResult<Decimal> {
    let s = v
        .as_str()
        .ok_or_else(|| invalid_snapshot(format!("Missing decimal string for {label}")))?;
    Decimal::from_str_exact(s)
        .map_err(|e| invalid_snapshot(format!("Invalid decimal for {label}: {e}")))
}
pub fn perp_dex_from_coin(coin: &str) -> Option<String> {
    if coin.starts_with(VAULT_TOKEN_PREFIX) {
        return None;
    }
    let (dex, _) = coin.split_once(':')?;
    (!dex.is_empty()).then(|| dex.to_owned())
}

async fn run_bounded_concurrent<T, R, F, Fut>(items: Vec<T>, max_concurrency: usize, f: F) -> Vec<R>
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
    let mut in_flight: Vec<(usize, std::pin::Pin<Box<Fut>>)> = pending
        .by_ref()
        .take(limit)
        .map(|(i, x)| (i, Box::pin(f(x))))
        .collect();
    let mut results: Vec<Option<R>> = (0..total).map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut i = 0;
        while i < in_flight.len() {
            match in_flight[i].1.as_mut().poll(cx) {
                std::task::Poll::Ready(val) => {
                    let (idx, _) = in_flight.swap_remove(i);
                    results[idx] = Some(val);
                    if let Some((ni, nx)) = pending.next() {
                        in_flight.push((ni, Box::pin(f(nx))));
                    }
                }
                std::task::Poll::Pending => i += 1,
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
        .map(|slot| slot.expect("bounded-concurrent result"))
        .collect()
}

pub use nautilus_hyperliquid::velo::{
    MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS, PerpDexScope, parse_perp_dex_scope, resolve_perp_dex_scope,
};

pub use nautilus_hyperliquid::{
    http::client::ScopedExecutionSnapshot, websocket::client::MirrorStatus,
};

#[cfg(test)]
mod tests {
    use super::*;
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
        instruments::CryptoPerpetual,
        types::{Currency, Price, Quantity},
    };
    use nautilus_network::websocket::TransportBackend;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    fn make_perp(raw_coin: &str) -> InstrumentAny {
        let id = InstrumentId::new(
            Symbol::from(format!("{raw_coin}-USD-PERP").as_str()),
            *HYPERLIQUID_VENUE,
        );
        let base_code = raw_coin.split_once(':').map_or(raw_coin, |(_, b)| b);
        let base = Currency::new(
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
                base,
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

    fn build_test_adapter(info_url: &str, ws_url: &str) -> HyperliquidAdapter {
        let mut http =
            HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 10, None).unwrap();
        http.set_base_info_url(info_url.to_owned());
        let (exec_gates, data_gates, exec_slot) = (
            HyperliquidExecutionGates::new(),
            HyperliquidDataGates::new(),
            HyperliquidExecutionHandleSlot::new(),
        );
        let account_id = AccountId::from("HYPERLIQUID-001");
        http.set_account_id(account_id);
        let ws = HyperliquidWebSocketClient::new(
            Some(ws_url.to_owned()),
            HyperliquidEnvironment::Testnet,
            Some(account_id),
            TransportBackend::default(),
            None,
        );
        exec_slot.set(HyperliquidExecutionHandle {
            perp_dex_scope: PerpDexScope::AutoAll,
            ws_client: ws,
            http_client: http.clone(),
            gates: exec_gates.clone(),
            account_address: "0x0000000000000000000000000000000000000001".to_owned(),
            account_id,
            environment: HyperliquidEnvironment::Testnet,
        });
        HyperliquidAdapter::from_slots(
            HyperliquidEnvironment::Testnet,
            exec_slot,
            HyperliquidDataHandleSlot::new(),
            Some(exec_gates),
            data_gates,
            http,
        )
    }

    #[test]
    fn perp_dex_from_coin_parses_hip3_and_ignores_vault_tokens() {
        assert_eq!(perp_dex_from_coin("BTC"), None);
        assert_eq!(perp_dex_from_coin("xyz:TSLA").as_deref(), Some("xyz"));
        assert_eq!(perp_dex_from_coin("vntls:V1"), None);
        assert_eq!(perp_dex_from_coin(":EMPTY"), None);
    }

    #[tokio::test]
    async fn cached_perp_dexs_and_user_abstraction_fetch_once_and_refresh_on_unknown_coin() {
        let (perp_dex_hits, abstraction_hits) =
            (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (p_hits, a_hits) = (Arc::clone(&perp_dex_hits), Arc::clone(&abstraction_hits));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let (p_hits, a_hits) = (Arc::clone(&p_hits), Arc::clone(&a_hits));
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = match stream.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let req: Value =
                        serde_json::from_str(req_str.split("\r\n\r\n").nth(1).unwrap_or(""))
                            .unwrap_or_default();
                    let resp = match req["type"].as_str().unwrap_or("") {
                        "allPerpMetas" => {
                            json!([{"universe": [{"name": "BTC", "szDecimals": 3, "maxLeverage": 50}], "collateralToken": 0}])
                        }
                        "perpDexs" => {
                            p_hits.fetch_add(1, Ordering::SeqCst);
                            json!([null])
                        }
                        "userAbstraction" => {
                            a_hits.fetch_add(1, Ordering::SeqCst);
                            json!("default")
                        }
                        _ => json!([]),
                    };
                    let bytes = serde_json::to_vec(&resp).unwrap();
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        bytes.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&bytes).await;
                });
            }
        });
        let adapter = build_test_adapter(&format!("http://{addr}/info"), "ws://127.0.0.1:1/ws");
        let btc = vec![make_perp("BTC")];
        assert_eq!(
            adapter.cached_perp_dexs(&btc).await.unwrap(),
            adapter.cached_perp_dexs(&btc).await.unwrap()
        );
        assert_eq!(perp_dex_hits.load(Ordering::SeqCst), 1);
        let with_hip3 = vec![make_perp("BTC"), make_perp("xyz:TSLA")];
        assert!(
            adapter
                .cached_perp_dexs(&with_hip3)
                .await
                .unwrap()
                .contains(&Some("xyz".to_owned()))
        );
        assert_eq!(perp_dex_hits.load(Ordering::SeqCst), 2);
        let _ = adapter.cached_perp_dexs(&with_hip3).await.unwrap();
        assert_eq!(perp_dex_hits.load(Ordering::SeqCst), 2);
        assert_eq!(adapter.cached_user_abstraction().await.unwrap(), "default");
        assert_eq!(adapter.cached_user_abstraction().await.unwrap(), "default");
        assert_eq!(abstraction_hits.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn scoped_builder_dex_nuke_queries_only_target_builder_dex() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter = build_test_adapter(
            &format!("http://{}/info", listener.local_addr().unwrap()),
            "ws://127.0.0.1:1/ws",
        );
        let handle = adapter.execution_handle().unwrap();
        let inst = make_perp("d0:ETH");
        handle.http_client.cache_instrument(&inst);
        let server = tokio::spawn(async move {
            let mut calls = Vec::new();
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let request: Value = loop {
                    let n = stream.read_buf(&mut buf).await.unwrap();
                    assert_ne!(n, 0);
                    if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                        && let Ok(req) = serde_json::from_slice(&buf[i + 4..])
                    {
                        break req;
                    }
                };
                assert_eq!(request["dex"], "d0");
                let kind = request["type"].as_str().unwrap();
                let data=match kind {
                    "frontendOpenOrders"=>json!([]),
                    "clearinghouseState"=>json!({"assetPositions":[{"type":"oneWay","position":{
                        "coin":"d0:ETH","szi":"1","entryPx":"42","positionValue":"42","marginUsed":"1",
                        "unrealizedPnl":"0","returnOnEquity":"0","leverage":{"type":"cross","value":1},
                        "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
                    }}]}),
                    _=>panic!("unexpected {request}"),
                }.to_string();
                calls.push(kind.to_string());
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",data.len()).as_bytes()).await.unwrap();
            }
            calls.sort();
            calls
        });
        let sweep = adapter
            .query_order_sweep(std::slice::from_ref(&inst), Some(inst.id()), None)
            .await
            .unwrap();
        assert!(sweep.orders.is_empty() && sweep.image.is_none());
        let image = handle
            .verify_scoped_execution_snapshot(ClientId::from("HYPERLIQUID"), Some("d0"), false)
            .await
            .unwrap();
        assert_eq!(image.dex.as_deref(), Some("d0"));
        assert!(image.mass.reports_complete());
        assert_eq!(
            image.mass.position_reports()[&inst.id()][0].signed_decimal_qty,
            Decimal::ONE
        );
        assert_eq!(handle.ws_client.mirror_status(), MirrorStatus::Disconnected);
        assert_eq!(
            server.await.unwrap(),
            [
                "clearinghouseState",
                "frontendOpenOrders",
                "frontendOpenOrders"
            ]
        );
    }

    #[tokio::test]
    async fn snapshot_rounds_reuse_one_connection_and_drain_data_before_pong() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter = build_test_adapter(
            "http://127.0.0.1:1/info",
            &format!("ws://{}/ws", ws.local_addr().unwrap()),
        );
        let server = tokio::spawn(async move {
            let mut socket = accept_async(ws.accept().await.unwrap().0).await.unwrap();
            let mut user = Value::Null;
            for round in 1..=2 {
                if round == 1 {
                    for kind in [
                        "allDexsClearinghouseState",
                        "userTwapHistory",
                        "userTwapSliceFills",
                        "openOrders",
                    ] {
                        let msg = socket.next().await.unwrap().unwrap();
                        let req: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                        assert_eq!(req["method"], "subscribe");
                        assert_eq!(req["subscription"]["type"], kind);
                        user = req["subscription"]["user"].clone();
                    }
                } else {
                    let msg = socket.next().await.unwrap().unwrap();
                    let req: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                    assert_eq!(req["method"], "ping");
                }
                for frame in [
                    json!({"channel":"openOrders","data":{"user":user,"dex":"d0","orders":[{"oid":round}]}}),
                    json!({"channel":"allDexsClearinghouseState","data":{"user":user,"clearinghouseStates":[["",{"time":round,"assetPositions":[]}]]}}),
                ] {
                    socket.send(Message::text(frame.to_string())).await.unwrap();
                }
                if round == 1 {
                    let msg = socket.next().await.unwrap().unwrap();
                    let req: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                    assert_eq!(req["method"], "ping");
                }
                socket
                    .send(Message::text(json!({"channel":"pong"}).to_string()))
                    .await
                    .unwrap();
            }
            let _ = socket.next().await;
        });
        let handle = adapter.execution_handle().unwrap();
        for round in 1..=2 {
            let client = handle.ws_client.clone();
            let (orders, states) = timeout(
                Duration::from_secs(3),
                client.mirror_barrier_read(
                    &handle.account_address,
                    &BTreeSet::from(["d0".to_owned()]),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(orders[&Some("d0".to_string())][0]["oid"], round);
            assert_eq!(states[&None]["time"], round);
        }
        drop(handle);
        drop(adapter);
        timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn recovery_queries_only_account_snapshots_and_backfills_only_missing_dexes() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        const NAMED: usize = 295;
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter = build_test_adapter(
            &format!("http://{}/info", http.local_addr().unwrap()),
            &format!("ws://{}/ws", ws.local_addr().unwrap()),
        );
        let handle = adapter.execution_handle().unwrap();
        handle.http_client.cache_instrument(&make_perp("BTC"));
        handle.http_client.cache_instrument(&make_perp("d0:ETH"));
        let http_task = tokio::spawn(async move {
            let mut calls = Vec::new();
            while let Ok((mut socket, _)) = http.accept().await {
                let mut data = Vec::new();
                let mut buf = [0; 2048];
                let req: Value = loop {
                    let n = socket.read(&mut buf).await.unwrap();
                    assert_ne!(n, 0);
                    data.extend_from_slice(&buf[..n]);
                    if let Some(i) = data.windows(4).position(|s| s == b"\r\n\r\n")
                        && let Ok(req) = serde_json::from_slice(&data[i + 4..])
                    {
                        break req;
                    }
                };
                let kind = req["type"].as_str().unwrap();
                let dex = req["dex"].as_str().unwrap_or("");
                calls.push(format!("{kind}:{dex}"));
                let body = match (kind, dex) {
                    ("perpDexs", _) => Value::Array(
                        std::iter::once(Value::Null)
                            .chain((0..NAMED).map(|i| json!({"name": format!("d{i}")})))
                            .collect(),
                    ),
                    ("frontendOpenOrders", "") => json!([]),
                    ("frontendOpenOrders","d0")=>json!([{"coin":"d0:ETH","oid":7,"side":"B","sz":"1","origSz":"1","timestamp":1700000000000u64,"limitPx":"42"}]),
                    ("frontendOpenOrders", "d1"|"d2") => json!([]),
                    ("clearinghouseState","")=>json!({"crossMarginSummary":{
                            "accountValue":"100","totalRawUsd":"100","totalMarginUsed":"1","totalNtlPos":"1"
                        },"withdrawable":"99","assetPositions":[{"type":"oneWay","position":{
                            "coin":"BTC","szi":"0.01","entryPx":"100","positionValue":"1","marginUsed":"1",
                            "unrealizedPnl":"0","returnOnEquity":"0","leverage":{"type":"cross","value":1},
                            "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
                        }}]}),
                    ("spotClearinghouseState", "") => json!({"balances":[]}),
                    ("userAbstraction", "") => json!("disabled"),
                    ("clearinghouseState", "d0"|"d1"|"d2") => json!({"assetPositions":[]}),
                    _ => panic!("unexpected account request {kind} {dex}"),
                }
                .to_string();
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
                if calls.len() == 11 {
                    return calls;
                }
            }
            calls
        });
        let account_address = handle.account_address.clone();
        drop(handle);
        let ws_task = tokio::spawn(async move {
            let mut socket = accept_async(ws.accept().await.unwrap().0).await.unwrap();
            for _ in 0..NAMED + 3 {
                let msg = socket.next().await.unwrap().unwrap();
                let sub: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                let sub = &sub["subscription"];
                let user = &sub["user"];
                assert_eq!(user, &account_address);
                let frame = match sub["type"].as_str().unwrap() {
                    "userTwapHistory" => {
                        json!({"channel":"userTwapHistory","data":{"user":user,"history":[],"isSnapshot":true}})
                    }
                    "userTwapSliceFills" => {
                        json!({"channel":"userTwapSliceFills","data":{"user":user,"twapSliceFills":[],"isSnapshot":true}})
                    }
                    "allDexsClearinghouseState" => {
                        let mut states = vec![json!(["",{"crossMarginSummary":{
                            "accountValue":"100","totalRawUsd":"100","totalMarginUsed":"1","totalNtlPos":"1"
                        },"withdrawable":"99","assetPositions":[{"type":"oneWay","position":{
                            "coin":"BTC","szi":"0.01","entryPx":"100","positionValue":"1","marginUsed":"1",
                            "unrealizedPnl":"0","returnOnEquity":"0","leverage":{"type":"cross","value":1},
                            "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"}
                        }}]}])];
                        states.extend(
                            (0..NAMED)
                                .filter(|&i| i != 2)
                                .map(|i| json!([format!("d{i}"),{"assetPositions":[]}])),
                        );
                        json!({"channel":"allDexsClearinghouseState","data":{"user":user,"clearinghouseStates":states}})
                    }
                    "openOrders" => {
                        let dex = sub["dex"].as_str().unwrap();
                        let rows = if dex == "d0" {
                            json!([{"coin":"d0:ETH","oid":7,"side":"B","sz":"1","origSz":"1",
                                "timestamp":1700000000000u64,"limitPx":"42"}])
                        } else {
                            json!([])
                        };
                        if dex == "d1" {
                            continue;
                        }
                        let owner = user;
                        json!({"channel":"openOrders","data":{"user":owner,"dex":dex,"orders":rows}})
                    }
                    _ => panic!("unexpected subscription"),
                };
                socket.send(Message::text(frame.to_string())).await.unwrap();
            }
            let msg = socket.next().await.unwrap().unwrap();
            let req: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(req["method"], "ping");
            socket
                .send(Message::text(json!({"channel":"pong"}).to_string()))
                .await
                .unwrap();
            let _ = socket.next().await;
        });
        let handle = adapter.execution_handle().unwrap();
        let snapshot = timeout(
            Duration::from_secs(10),
            handle.reconnect_snapshot(nautilus_model::identifiers::ClientId::from("HYPERLIQUID")),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(snapshot.marks.len(), 1);
        assert_eq!(snapshot.marks[0].value.as_decimal(), Decimal::from(100));
        assert_eq!(snapshot.equity, Decimal::from(100));
        assert_eq!(snapshot.account.balances.len(), 1);
        assert_eq!(snapshot.account.ts_event, snapshot.mass.ts_init);
        let mass = snapshot.mass;
        assert_eq!(mass.order_reports().len(), 1);
        assert_eq!(
            mass.order_reports()
                .values()
                .next()
                .unwrap()
                .venue_order_id
                .as_str(),
            "7"
        );
        assert_eq!(mass.position_reports().len(), 1);
        assert!(mass.position_reports().contains_key(&make_perp("BTC").id()));
        assert!(mass.fill_reports().is_empty());
        drop(handle);
        drop(adapter);
        timeout(Duration::from_secs(3), ws_task)
            .await
            .unwrap()
            .unwrap();
        let mut calls = timeout(Duration::from_secs(1), http_task)
            .await
            .unwrap()
            .unwrap();
        calls.sort();
        assert_eq!(
            calls,
            [
                "clearinghouseState:",
                "clearinghouseState:d0",
                "clearinghouseState:d1",
                "clearinghouseState:d2",
                "frontendOpenOrders:",
                "frontendOpenOrders:d0",
                "frontendOpenOrders:d1",
                "frontendOpenOrders:d2",
                "perpDexs:",
                "spotClearinghouseState:",
                "userAbstraction:"
            ]
        );
    }

    #[test]
    fn emergency_order_snapshot_backfills_default_missing_and_new_dexes() {
        let named = |name: &str| Some(name.to_owned());
        let snapshots = BTreeMap::from([(named("received"), json!([]))]);
        assert_eq!(
            missing_order_snapshots(
                vec![None, named("received"), named("missing")],
                [None, named("received"), named("new")].into_iter(),
                &snapshots,
            ),
            vec![None, named("missing"), named("new")]
        );
    }

    #[test]
    fn parse_frontend_open_orders_deduplicates_and_rejects_malformed() {
        let (mut seen, by_coin) = (HashMap::new(), HashMap::new());
        let payload = json!([
            {"coin": "BTC", "oid": 123456, "side": "B", "sz": "0.004", "origSz": "0.010", "cloid": "0x0123456789abcdef0123456789abcdef", "reduceOnly": false},
            {"coin": "ETH", "oid": 789012, "side": "A", "sz": "0.25", "origSz": "0.25", "reduceOnly": true}
        ]);
        let parsed = parse_frontend_open_orders(payload, &by_coin, None, &mut seen).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].filled_qty, Decimal::new(6, 3));
        assert!(parsed[1].reduce_only);
        assert!(matches!(
            parse_frontend_open_orders(
                json!({"error": "outage"}),
                &by_coin,
                None,
                &mut HashMap::new()
            ),
            Err(VenueError::InvalidSnapshot { .. })
        ));
    }
}
