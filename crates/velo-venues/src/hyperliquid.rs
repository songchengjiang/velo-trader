//! Direct Hyperliquid adapter bridging `vendor/nautilus-hyperliquid` into `velod`.
//!
//! Shares a single WebSocket connection, `ActionWriter`, and `OrderGate`s between standard
//! Nautilus `TradingCommand`s and direct Hyperliquid actions, while caching static venue
//! metadata (`perpDexs`, `userAbstraction`).

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Debug,
    num::NonZeroU32,
    sync::Arc,
    time::Duration,
};

use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_hyperliquid::{
    common::{
        consts::{HYPERLIQUID, HYPERLIQUID_VENUE},
        converters::hyperliquid_time_in_force_to_nautilus,
        enums::{
            HyperliquidEnvironment, HyperliquidInfoRequestType, HyperliquidLeverageType,
            HyperliquidTimeInForce,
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
    identifiers::{AccountId, InstrumentId, Symbol, Venue},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{sync::RwLock, time::timeout};
use velo_venues_core::{
    BookFeedMode, SimulatedVenueConfig, SimulatedVenueOptions, VenueActiveAssetData,
    VenueFundingPayment, VenueMarginMode, VenueOpenOrder, VenuePositionDetails,
    VenuePositionSnapshot, build_hyperliquid_simulated_venue,
};

use crate::{
    credentials::{AccountProfile, VenueCredentials, VenueEnvironment},
    error::{VenueError, VenueResult},
};

/// Default account-wide Hyperliquid Dead-Man's Switch (`scheduleCancel`) timeout in seconds.
pub const DEFAULT_DMS_TIMEOUT_SECS: u64 = 30;
/// Minimum allowed Hyperliquid Dead-Man's Switch (`scheduleCancel`) timeout in seconds.
pub const MIN_DMS_TIMEOUT_SECS: u64 = 15;

const MAX_DEX_QUERY_CONCURRENCY: usize = 16;
const PER_DEX_QUERY_TIMEOUT: Duration = Duration::from_secs(6);
const VAULT_TOKEN_PREFIX: &str = "vntls:";

/// Options controlling how [`HyperliquidAdapter`] registers live clients into [`LiveNodeBuilder`].
#[derive(Clone, Debug)]
pub struct HyperliquidLiveOptions {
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
            ws_action_limit: DEFAULT_WS_ACTION_LIMIT,
            book_feed: BookFeedMode::Snapshot,
            base_url_http: None,
            base_url_ws: None,
            base_url_exchange: None,
            ws_post_timeout_secs: 10,
            normalize_prices: false,
            include_builder_attribution: false,
            auto_open_recovery_on_connect: false,
            scheduled_cancel_timeout_secs: Some(DEFAULT_DMS_TIMEOUT_SECS),
            default_order_ttl_ms: None,
        }
    }
}

/// Result returned by [`HyperliquidAdapter::register_live_clients`].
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

/// Direct Hyperliquid exchange adapter used by `velod`.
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

    pub fn build_simulated_venue(opts: &SimulatedVenueOptions) -> VenueResult<SimulatedVenueConfig> {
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
            let derived_exchange_url = opts.base_url_exchange.clone().or_else(|| {
                opts.base_url_http.as_deref().map(|http| {
                    let trimmed = http.trim_end_matches('/');
                    match trimmed.strip_suffix("/info") {
                        Some(prefix) => format!("{prefix}/exchange"),
                        None => format!("{trimmed}/exchange"),
                    }
                })
            });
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
                .maybe_base_url_exchange(derived_exchange_url)
                .build();
            let exec_velo = HyperliquidExecutionVeloConfig {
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
            connection_gate: opts.connect_execution.then(|| exec_gates.connection.clone()),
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
    pub fn venue(&self) -> Venue { *HYPERLIQUID_VENUE }
    #[must_use]
    pub const fn environment(&self) -> HyperliquidEnvironment { self.environment }
    #[must_use]
    pub fn execution_handle(&self) -> Option<HyperliquidExecutionHandle> { self.exec_handle_slot.get() }
    #[must_use]
    pub fn account_address(&self) -> Option<String> { self.exec_handle_slot.get().map(|h| h.account_address) }
    #[must_use]
    pub fn account_activity(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.exec_gates.as_ref().map(|g| Arc::clone(&g.account_activity))
    }
    #[must_use]
    pub fn connection_gate(&self) -> Option<OrderGate> { self.exec_gates.as_ref().map(|g| g.connection.clone()) }
    #[must_use]
    pub fn recovery_gate(&self) -> Option<OrderGate> { self.exec_gates.as_ref().map(|g| g.recovery.clone()) }
    #[must_use]
    pub fn opening_gate(&self) -> Option<OrderGate> { self.exec_gates.as_ref().map(|g| g.opening.clone()) }
    #[must_use]
    pub fn market_gate(&self) -> Option<OrderGate> { Some(self.data_gates.market.clone()) }
    #[must_use]
    pub fn instrument_market_gate(&self, instrument_id: InstrumentId) -> Option<OrderGate> {
        Some(self.data_gates.instrument_gate(instrument_id))
    }

    fn require_exec_handle(&self) -> VenueResult<HyperliquidExecutionHandle> {
        self.exec_handle_slot.get().ok_or_else(|| VenueError::NotConnected {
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

    fn asset_index(handle: &HyperliquidExecutionHandle, instrument: &InstrumentAny) -> VenueResult<u32> {
        handle
            .http_client
            .get_asset_index(instrument.id().symbol.as_str())
            .or_else(|| {
                instrument
                    .info()
                    .and_then(|info| info.get_u64(nautilus_hyperliquid::common::consts::ASSET_INDEX_INFO_KEY))
                    .and_then(|v| u32::try_from(v).ok())
            })
            .ok_or_else(|| {
                VenueError::invalid_input("asset_not_found", format!("Asset index unavailable for {}", instrument.id()))
            })
    }

    /// Returns cached Hyperliquid perp DEX names, fetching once and refreshing only on unknown coin/DEX.
    pub async fn cached_perp_dexs(&self, instruments: &[InstrumentAny]) -> VenueResult<Vec<Option<String>>> {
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

    pub async fn refresh_perp_dexs(&self, instruments: &[InstrumentAny]) -> VenueResult<Vec<Option<String>>> {
        let http = self.http_client();
        let authoritative = timeout(PER_DEX_QUERY_TIMEOUT, http.info_authoritative_perp_dex_names())
            .await
            .map_err(|_| transport_err("Hyperliquid perpDexs metadata fetch timed out"))?
            .map_err(map_transport_error)?;
        let mut merged: BTreeSet<Option<String>> = authoritative.into_iter().collect();
        merged.insert(None);
        for inst in instruments.iter().filter(|i| matches!(i, InstrumentAny::CryptoPerpetual(_))) {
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
        let value = raw.as_str().map(ToOwned::to_owned).unwrap_or_else(|| raw.to_string());
        *self.user_abstraction_cache.write().await = Some(value.clone());
        Ok(value)
    }

    pub async fn query_account_state(&self) -> VenueResult<AccountState> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_account_state(&handle.account_address)
            .await
            .map_err(map_transport_error)
    }

    pub async fn query_order_status(&self, id: &str) -> VenueResult<Option<OrderStatusReport>> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_order_status_by_key(&handle.account_address, id)
            .await
            .map_err(map_order_query_error)
    }

    pub async fn query_order_history(&self, instrument: Option<InstrumentId>) -> VenueResult<Vec<OrderStatusReport>> {
        let handle = self.require_exec_handle()?;
        handle
            .http_client
            .request_historical_order_status_reports(&handle.account_address, instrument)
            .await
            .map_err(map_order_query_error)
    }

    pub async fn query_fills(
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

    pub async fn set_leverage(&self, instrument: &InstrumentAny, leverage: NonZeroU32, cross: bool) -> VenueResult<()> {
        if !matches!(instrument, InstrumentAny::CryptoPerpetual(_)) {
            return Err(VenueError::invalid_input("unsupported_market", "Leverage requires a perpetual instrument"));
        }
        let leverage = checked_leverage(instrument, leverage)?;
        let handle = self.require_exec_handle()?;
        let asset = Self::asset_index(&handle, instrument)?;
        let action = HyperliquidExchangeAction::UpdateLeverage {
            asset,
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

    pub async fn query_active_asset_data(&self, instrument: &InstrumentAny) -> VenueResult<VenueActiveAssetData> {
        if !matches!(instrument, InstrumentAny::CryptoPerpetual(_)) {
            return Err(VenueError::invalid_input("unsupported_market", "Active asset data requires a perpetual instrument"));
        }
        let handle = self.require_exec_handle()?;
        let request = InfoRequest {
            request_type: HyperliquidInfoRequestType::ActiveAssetData,
            params: InfoRequestParams::ActiveAssetData(ActiveAssetDataParams {
                user: handle.account_address.clone(),
                coin: instrument.raw_symbol().to_string(),
            }),
        };
        let response = handle.send_info_request_raw(&request).await.map_err(map_transport_error)?;
        let lev = &response["leverage"];
        let mode = match lev["type"].as_str() {
            Some("cross") => VenueMarginMode::Cross,
            Some("isolated") => VenueMarginMode::Isolated,
            other => return Err(invalid_snapshot(format!("Unexpected leverage mode: {other:?}"))),
        };
        let leverage = lev["value"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .filter(|v| *v > 0)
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
        let Value::Array(rows) = handle.send_info_request_raw(&request).await.map_err(map_transport_error)? else {
            return Err(invalid_snapshot("Hyperliquid funding response is not an array"));
        };
        let target_coin = instrument.map(Instrument::raw_symbol);
        let mut payments = Vec::new();
        for row in rows {
            let ts_ms = row["time"].as_u64().ok_or_else(|| invalid_snapshot("Funding entry missing timestamp"))?;
            let delta = &row["delta"];
            if let Some(target) = target_coin
                && delta["coin"].as_str().unwrap_or_default() != target.as_str()
            {
                continue;
            }
            let usdc = parse_decimal_field(&delta["usdc"], "funding usdc")?;
            let amount = Money::from_decimal(usdc, Currency::USDC())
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
            return parse_clearinghouse_position_details(&state, Some(inst), instruments, handle.account_id, ts_init)
                .map(|(details, _)| details);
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

    pub async fn query_all_position_snapshots(&self, instruments: &[InstrumentAny]) -> VenueResult<VenuePositionSnapshot> {
        let handle = self.require_exec_handle()?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut by_dex: BTreeMap<Option<String>, Vec<InstrumentAny>> = BTreeMap::new();
        by_dex.entry(None).or_default();
        for inst in instruments.iter().filter(|i| matches!(i, InstrumentAny::CryptoPerpetual(_))) {
            by_dex.entry(perp_dex_from_coin(inst.raw_symbol().as_str())).or_default().push(inst.clone());
        }
        let account_id = handle.account_id;
        let outcomes = run_bounded_concurrent(by_dex.into_iter().collect(), MAX_DEX_QUERY_CONCURRENCY, |(dex, insts)| {
            let handle = handle.clone();
            async move {
                let label = dex.clone().unwrap_or_else(|| "default".to_owned());
                match timeout(PER_DEX_QUERY_TIMEOUT, fetch_clearinghouse_state(&handle, dex.as_deref())).await {
                    Ok(Ok(raw)) => evaluate_dex_clearinghouse_state(&label, raw, &insts, account_id, ts_init),
                    Ok(Err(err)) => DexPositionOutcome::failed(format!("{label} ({err})")),
                    Err(_) => DexPositionOutcome::failed(format!("{label} (timed out after {}s)", PER_DEX_QUERY_TIMEOUT.as_secs())),
                }
            }
        })
        .await;
        let mut snapshot = VenuePositionSnapshot::default();
        for outcome in outcomes {
            snapshot.positions.extend(outcome.positions);
            snapshot.covered_instruments.extend(outcome.covered);
            if let Some(failure) = outcome.failure {
                snapshot.failed_clearinghouses.push(failure);
            }
        }
        Ok(snapshot)
    }

    pub async fn query_open_orders(&self, instruments: &[InstrumentAny]) -> VenueResult<Vec<VenueOpenOrder>> {
        let handle = self.require_exec_handle()?;
        let dexes = self.cached_perp_dexs(instruments).await?;
        let by_coin: HashMap<ustr::Ustr, &InstrumentAny> =
            instruments.iter().map(|i| (i.raw_symbol().inner(), i)).collect();
        let results = run_bounded_concurrent(dexes, MAX_DEX_QUERY_CONCURRENCY, |dex| {
            let handle = handle.clone();
            async move {
                let label = dex.clone().unwrap_or_else(|| "default".to_owned());
                let payload = timeout(PER_DEX_QUERY_TIMEOUT, handle.frontend_open_orders(dex.as_deref()))
                    .await
                    .map_err(|_| transport_err(format!("frontendOpenOrders timed out for dex '{label}'")))?
                    .map_err(map_transport_error)?;
                Ok::<_, VenueError>((dex, payload))
            }
        })
        .await;
        let mut seen = HashMap::new();
        let mut all_orders = Vec::new();
        for res in results {
            let (dex, payload) = res?;
            all_orders.extend(parse_frontend_open_orders(payload, &by_coin, dex.as_deref(), &mut seen)?);
        }
        Ok(all_orders)
    }

    pub async fn cancel_venue_order(&self, instrument: &InstrumentAny, venue_order_id: &str) -> VenueResult<()> {
        let handle = self.require_exec_handle()?;
        let oid: u64 = venue_order_id.parse().map_err(|_| {
            VenueError::invalid_input("invalid_order_id", format!("Invalid Hyperliquid numeric order ID: {venue_order_id}"))
        })?;
        let asset = Self::asset_index(&handle, instrument)?;
        let action = HyperliquidExchangeAction::Cancel {
            cancels: vec![HyperliquidExchangeCancelOrderRequest { asset, oid }],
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

    /// Sends an atomic Hyperliquid `batchModify` WS action for multiple orders on `instrument`
    /// in a single rate-limit token through the shared guarded `ActionWriter`.
    pub async fn batch_modify_orders(
        &self,
        instrument: &InstrumentAny,
        legs: Vec<(OrderAny, Option<Price>, Option<Quantity>)>,
        ttl_ms: Option<u64>,
    ) -> VenueResult<()> {
        use nautilus_hyperliquid::{
            common::parse::order_to_hyperliquid_request_with_asset,
            http::models::{HyperliquidExchangeModifyOrderRequest, HyperliquidExchangeModifyTarget},
        };
        if legs.is_empty() {
            return Ok(());
        }
        let handle = self.require_exec_handle()?;
        let asset = Self::asset_index(&handle, instrument)?;
        let price_decimals = instrument.price_precision();
        let mut modifies = Vec::with_capacity(legs.len());
        for (order, new_price, new_remaining_qty) in legs {
            let oid = if let Some(cloid) = handle
                .http_client
                .unique_cached_client_order_id_cloid(&order.client_order_id())
            {
                HyperliquidExchangeModifyTarget::Cloid(cloid)
            } else if let Some(voi) = order.venue_order_id() {
                HyperliquidExchangeModifyTarget::from_venue_order_id(&voi)
                    .map_err(|e| VenueError::invalid_input("invalid_order_id", e.to_string()))?
            } else {
                return Err(VenueError::invalid_input(
                    "order_not_accepted",
                    format!(
                        "Order {} has no venue_order_id or cached CLOID",
                        order.client_order_id()
                    ),
                ));
            };
            let mut req = order_to_hyperliquid_request_with_asset(
                &order,
                asset,
                price_decimals,
                false,
                50,
            )
            .map_err(|e| VenueError::invalid_input("invalid_modify", e.to_string()))?;
            if let Some(p) = new_price {
                req.price = p.as_decimal().normalize();
            }
            if let Some(q) = new_remaining_qty {
                req.size = q.as_decimal().normalize();
            }
            modifies.push(HyperliquidExchangeModifyOrderRequest { oid, order: req });
        }
        let expires_after = ttl_ms.map(|ms| {
            let now_ms = get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000;
            now_ms.saturating_add(ms)
        });
        let _ = handle
            .batch_modify_orders(modifies, expires_after)
            .await
            .map_err(map_transport_error)?;
        Ok(())
    }

    pub async fn query_quote(&self, instrument: &InstrumentAny) -> VenueResult<QuoteTick> {
        let book = self
            .http_client()
            .info_l2_book(instrument.raw_symbol().as_str())
            .await
            .map_err(map_transport_error)?;
        let bid = book.levels[0]
            .first()
            .ok_or_else(|| invalid_snapshot(format!("No bid level in L2 snapshot for {}", instrument.id())))?;
        let ask = book.levels[1]
            .first()
            .ok_or_else(|| invalid_snapshot(format!("No ask level in L2 snapshot for {}", instrument.id())))?;
        let ts_event = millis_to_nanos(book.time).map_err(|e| invalid_snapshot(e.to_string()))?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        Ok(QuoteTick::new(
            instrument.id(),
            Price::from_decimal_dp(bid.px, instrument.price_precision())
                .map_err(|e| invalid_snapshot(format!("Price precision error: {e}")))?,
            Price::from_decimal_dp(ask.px, instrument.price_precision())
                .map_err(|e| invalid_snapshot(format!("Price precision error: {e}")))?,
            Quantity::from_decimal_dp(bid.sz, instrument.size_precision())
                .map_err(|e| invalid_snapshot(format!("Quantity precision error: {e}")))?,
            Quantity::from_decimal_dp(ask.sz, instrument.size_precision())
                .map_err(|e| invalid_snapshot(format!("Quantity precision error: {e}")))?,
            ts_event,
            ts_init,
        ))
    }

    pub async fn query_mark_price(&self, instrument: &InstrumentAny) -> VenueResult<Option<Price>> {
        if let Ok(data) = self.query_active_asset_data(instrument).await
            && data.mark_price.is_some()
        {
            return Ok(data.mark_price);
        }
        let quote = self.query_quote(instrument).await?;
        let mid = (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO;
        Ok(Price::from_decimal_dp(mid, instrument.price_precision()).ok())
    }
}

async fn fetch_clearinghouse_state(handle: &HyperliquidExecutionHandle, dex: Option<&str>) -> VenueResult<Value> {
    match dex {
        Some(d) => handle.http_client.info_clearinghouse_state_for_dex(&handle.account_address, Some(d)).await,
        None => handle.http_client.info_clearinghouse_state(&handle.account_address).await,
    }
    .map_err(map_transport_error)
}

fn build_fallback_http(environment: HyperliquidEnvironment, base_url_http: Option<&str>) -> VenueResult<HyperliquidHttpClient> {
    let mut client = HyperliquidHttpClient::new(environment, 10, None)
        .map_err(|e| transport_err(format!("Failed to construct Hyperliquid HTTP client: {e}")))?;
    if let Some(url) = base_url_http {
        client.set_base_info_url(url.to_owned());
    }
    Ok(client)
}

fn checked_leverage(instrument: &dyn Instrument, leverage: NonZeroU32) -> VenueResult<u32> {
    let maximum = instrument.info().and_then(|info| info.get_u64(MAX_LEVERAGE_INFO_KEY));
    let leverage = leverage.get();
    if let Some(maximum) = maximum.filter(|&m| u64::from(leverage) > m) {
        return Err(VenueError::invalid_input(
            "invalid_leverage",
            format!("{} maximum leverage is {maximum}x", instrument.raw_symbol()),
        ));
    }
    Ok(leverage)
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
        Ok(HyperliquidExchangeResponse::Error { error }) => Err(VenueError::rejected(rejection_code, error)),
        Err(HyperliquidError::OrderNotSent(denial)) => Err(VenueError::OrderNotSent(denial)),
        Err(HyperliquidError::BadRequest(msg)) if msg.starts_with("API error: ") => {
            Err(VenueError::rejected(rejection_code, msg))
        }
        Err(HyperliquidError::Auth(_)) => {
            Err(VenueError::rejected(rejection_code, "Hyperliquid rejected authorization"))
        }
        Err(err @ (HyperliquidError::RateLimit { .. } | HyperliquidError::NonceWindow(_))) => {
            Err(VenueError::rejected(rejection_code, err.to_string()))
        }
        _ => Err(VenueError::outcome_unknown(unknown_code, unknown_msg)),
    }
}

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

fn parse_frontend_open_orders(
    response: Value,
    by_coin: &HashMap<ustr::Ustr, &InstrumentAny>,
    source: Option<&str>,
    seen_oids: &mut HashMap<u64, (Option<String>, Value)>,
) -> VenueResult<Vec<VenueOpenOrder>> {
    let Value::Array(rows) = response else {
        return Err(invalid_snapshot("Hyperliquid frontendOpenOrders response is not an array"));
    };
    let mut orders = Vec::with_capacity(rows.len());
    for row in rows {
        let coin = row["coin"].as_str().filter(|s| !s.is_empty())
            .ok_or_else(|| invalid_snapshot("Hyperliquid open order is missing coin"))?;
        let oid = row["oid"].as_u64().filter(|&id| id != 0)
            .ok_or_else(|| invalid_snapshot(format!("Hyperliquid open order on {coin} is missing a valid oid")))?;
        let side = match row["side"].as_str() {
            Some("B") => OrderSide::Buy,
            Some("A") => OrderSide::Sell,
            _ => return Err(invalid_snapshot(format!("Hyperliquid open order {oid} has an invalid side"))),
        };
        let remaining_sz = parse_decimal_field(&row["sz"], "sz")?.abs();
        let orig_sz = row.get("origSz").and_then(Value::as_str).and_then(|s| Decimal::from_str_exact(s).ok())
            .map(|d| d.abs()).unwrap_or(remaining_sz);
        let quantity = orig_sz.max(remaining_sz);
        let tif = row["tif"].as_str().and_then(|s| serde_json::from_value::<HyperliquidTimeInForce>(json!(s)).ok());
        let order_type = match row["orderType"].as_str() {
            Some("Market") => OrderType::Market,
            label => label
                .and_then(parse_trigger_order_type_label)
                .or_else(|| Some((serde_json::from_value(row["tpsl"].clone()).ok()?, row["isMarket"].as_bool()?)))
                .map_or(OrderType::Limit, |(kind, market)| parse_trigger_order_type(market, &kind)),
        };
        let instrument_id = by_coin
            .get(&ustr::Ustr::from(coin))
            .map(|inst| inst.id())
            .unwrap_or_else(|| InstrumentId::new(Symbol::from(coin), *HYPERLIQUID_VENUE));
        let order = VenueOpenOrder {
            instrument_id,
            venue_order_id: oid.to_string(),
            cloid: row.get("cloid").and_then(Value::as_str).filter(|s| !s.is_empty()).map(ToOwned::to_owned),
            side,
            quantity,
            filled_qty: (quantity - remaining_sz).max(Decimal::ZERO),
            order_type,
            time_in_force: tif.map_or(TimeInForce::Gtc, hyperliquid_time_in_force_to_nautilus),
            post_only: matches!(tif, Some(HyperliquidTimeInForce::Alo)),
            ts_accepted: UnixNanos::from(row["timestamp"].as_u64().unwrap_or(0).saturating_mul(1_000_000)),
            limit_price: row["limitPx"].as_str().and_then(|s| Decimal::from_str_exact(s).ok()).filter(|v| *v > Decimal::ZERO),
            trigger_price: row["triggerPx"].as_str().and_then(|s| Decimal::from_str_exact(s).ok()).filter(|v| *v > Decimal::ZERO),
            reduce_only: row.get("reduceOnly").and_then(Value::as_bool).unwrap_or(false),
        };
        if let Some((dex, original)) = seen_oids.get(&oid) {
            if dex.as_deref() != source || *original != row {
                return Err(invalid_snapshot(format!("Conflicting open orders for oid {oid}")));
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
    let mut details = Vec::new();
    let mut complete = true;
    for asset_pos in &state.asset_positions {
        let pos = &asset_pos.position;
        let matched = instrument
            .filter(|i| i.raw_symbol().as_str() == pos.coin)
            .or_else(|| instruments.iter().find(|i| i.raw_symbol().as_str() == pos.coin));
        let Some(inst) = matched else {
            if instrument.is_none() && !pos.szi.is_zero() {
                complete = false;
            }
            continue;
        };
        if instrument.is_some() && inst.raw_symbol().as_str() != pos.coin {
            continue;
        }
        let asset_pos_json = serde_json::to_value(asset_pos)
            .map_err(|e| invalid_snapshot(format!("Could not serialize position snapshot: {e}")))?;
        let report = parse_position_status_report(&asset_pos_json, inst, account_id, ts_init)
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
            position: report,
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
        Self { positions: Vec::new(), covered: Vec::new(), failure: Some(msg) }
    }
}

fn evaluate_dex_clearinghouse_state(
    ch_label: &str,
    raw_state: Value,
    ch_instruments: &[InstrumentAny],
    account_id: AccountId,
    ts_init: UnixNanos,
) -> DexPositionOutcome {
    let state = match parse_valid_clearinghouse_state(raw_state) {
        Ok(s) => s,
        Err(err) => return DexPositionOutcome::failed(format!("{ch_label} ({err})")),
    };
    match parse_clearinghouse_position_details(&state, None, ch_instruments, account_id, ts_init) {
        Ok((details, true)) => DexPositionOutcome {
            positions: details,
            covered: ch_instruments.iter().map(Instrument::id).collect(),
            failure: None,
        },
        Ok((details, false)) => DexPositionOutcome {
            failure: Some(format!("{ch_label} (unknown non-zero position; parsed {} known)", details.len())),
            positions: details,
            covered: Vec::new(),
        },
        Err(err) => DexPositionOutcome::failed(format!("{ch_label} ({err})")),
    }
}

fn invalid_snapshot(message: impl Into<String>) -> VenueError {
    VenueError::InvalidSnapshot { venue: *HYPERLIQUID_VENUE, message: message.into() }
}

fn transport_err(message: impl Into<String>) -> VenueError {
    VenueError::Transport { venue: *HYPERLIQUID_VENUE, message: message.into() }
}

fn map_order_query_error(error: HyperliquidError) -> VenueError {
    match error {
        HyperliquidError::Decode(message) => invalid_snapshot(message),
        other => map_transport_error(other),
    }
}

fn map_transport_error(error: HyperliquidError) -> VenueError {
    match error {
        HyperliquidError::OrderNotSent(denial) => VenueError::OrderNotSent(denial),
        other => transport_err(other.to_string()),
    }
}

fn parse_decimal_field(value: &Value, label: &str) -> VenueResult<Decimal> {
    let s = value.as_str().ok_or_else(|| invalid_snapshot(format!("Missing decimal string for {label}")))?;
    Decimal::from_str_exact(s).map_err(|e| invalid_snapshot(format!("Invalid decimal for {label}: {e}")))
}

fn perp_dex_from_coin(coin: &str) -> Option<String> {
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
                std::task::Poll::Pending => i += 1,
            }
        }
        if in_flight.is_empty() { std::task::Poll::Ready(()) } else { std::task::Poll::Pending }
    })
    .await;
    results.into_iter().map(|slot| slot.expect("bounded-concurrent result")).collect()
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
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
    use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener};
    use super::*;

    fn make_perp(raw_coin: &str) -> InstrumentAny {
        let id = InstrumentId::new(Symbol::from(format!("{raw_coin}-USD-PERP").as_str()), *HYPERLIQUID_VENUE);
        let base_code = raw_coin.split_once(':').map_or(raw_coin, |(_, b)| b);
        let base = Currency::new(base_code, 8, 0, base_code, nautilus_model::enums::CurrencyType::Crypto);
        let ts = get_atomic_clock_realtime().get_time_ns();
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::build_checked(
                id, Symbol::from(raw_coin), base, Currency::USD(), Currency::USDC(), false, 2, 4,
                Price::from("0.01"), Quantity::from("0.0001"),
                None, None, None, None, None, None, None, None, None, None, None, None, ts, ts,
            )
            .unwrap(),
        )
    }

    fn build_test_adapter(info_url: &str) -> HyperliquidAdapter {
        let mut http = HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 10, None).unwrap();
        http.set_base_info_url(info_url.to_owned());
        let exec_gates = HyperliquidExecutionGates::new();
        let data_gates = HyperliquidDataGates::new();
        let exec_slot = HyperliquidExecutionHandleSlot::new();
        let account_id = AccountId::from("HYPERLIQUID-001");
        let ws = HyperliquidWebSocketClient::new(
            Some("ws://127.0.0.1:1/ws".to_owned()),
            HyperliquidEnvironment::Testnet,
            Some(account_id),
            TransportBackend::default(),
            None,
        );
        exec_slot.set(HyperliquidExecutionHandle {
            ws_client: ws,
            http_client: http.clone(),
            gates: exec_gates.clone(),
            account_address: "0x0000000000000000000000000000000000000001".to_owned(),
            account_id,
            environment: HyperliquidEnvironment::Testnet,
        });
        HyperliquidAdapter::from_slots(
            HyperliquidEnvironment::Testnet, exec_slot, HyperliquidDataHandleSlot::new(),
            Some(exec_gates), data_gates, http,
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
        let perp_dex_hits = Arc::new(AtomicUsize::new(0));
        let abstraction_hits = Arc::new(AtomicUsize::new(0));
        let p_hits = Arc::clone(&perp_dex_hits);
        let a_hits = Arc::clone(&abstraction_hits);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let p_hits = Arc::clone(&p_hits);
                let a_hits = Arc::clone(&a_hits);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = match stream.read(&mut buf).await { Ok(n) if n > 0 => n, _ => return };
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let req: Value = serde_json::from_str(req_str.split("\r\n\r\n").nth(1).unwrap_or("")).unwrap_or_default();
                    let resp = match req["type"].as_str().unwrap_or("") {
                        "allPerpMetas" => json!([{"universe": [{"name": "BTC", "szDecimals": 3, "maxLeverage": 50}], "collateralToken": 0}]),
                        "perpDexs" => { p_hits.fetch_add(1, Ordering::SeqCst); json!([null]) }
                        "userAbstraction" => { a_hits.fetch_add(1, Ordering::SeqCst); json!("default") }
                        _ => json!([]),
                    };
                    let bytes = serde_json::to_vec(&resp).unwrap();
                    let hdr = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", bytes.len());
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&bytes).await;
                });
            }
        });

        let adapter = build_test_adapter(&format!("http://{addr}/info"));
        let btc = vec![make_perp("BTC")];
        assert_eq!(adapter.cached_perp_dexs(&btc).await.unwrap(), adapter.cached_perp_dexs(&btc).await.unwrap());
        assert_eq!(perp_dex_hits.load(Ordering::SeqCst), 1);

        let with_hip3 = vec![make_perp("BTC"), make_perp("xyz:TSLA")];
        assert!(adapter.cached_perp_dexs(&with_hip3).await.unwrap().contains(&Some("xyz".to_owned())));
        assert_eq!(perp_dex_hits.load(Ordering::SeqCst), 2);
        let _ = adapter.cached_perp_dexs(&with_hip3).await.unwrap();
        assert_eq!(perp_dex_hits.load(Ordering::SeqCst), 2);

        assert_eq!(adapter.cached_user_abstraction().await.unwrap(), "default");
        assert_eq!(adapter.cached_user_abstraction().await.unwrap(), "default");
        assert_eq!(abstraction_hits.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[test]
    fn parse_frontend_open_orders_deduplicates_and_rejects_malformed() {
        let mut seen = HashMap::new();
        let by_coin = HashMap::new();
        let payload = json!([
            {"coin": "BTC", "oid": 123456, "side": "B", "sz": "0.004", "origSz": "0.010", "cloid": "0x0123456789abcdef0123456789abcdef", "reduceOnly": false},
            {"coin": "ETH", "oid": 789012, "side": "A", "sz": "0.25", "origSz": "0.25", "reduceOnly": true}
        ]);
        let parsed = parse_frontend_open_orders(payload, &by_coin, None, &mut seen).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].filled_qty, Decimal::new(6, 3));
        assert!(parsed[1].reduce_only);
        assert!(matches!(
            parse_frontend_open_orders(json!({"error": "outage"}), &by_coin, None, &mut HashMap::new()),
            Err(VenueError::InvalidSnapshot { .. })
        ));
    }
}
