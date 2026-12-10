use std::{error::Error, fmt, io, time::Duration};

use nautilus_core::uuid::UUID4;
use nautilus_hyperliquid::{
    common::{
        credential::Secrets,
        enums::{HyperliquidEnvironment, HyperliquidInfoRequestType},
        parse::{
            clamp_price_to_precision, derive_limit_from_trigger, derive_market_order_limit_price,
            derive_market_order_price, normalize_or_validate_wire_price,
        },
    },
    http::{
        HyperliquidHttpClient,
        client::HyperliquidRawHttpClient,
        error::Error as ExchangeError,
        models::{AssetId, Cloid},
        query::{InfoRequest, InfoRequestParams, SpotClearinghouseStateParams},
    },
    websocket::{HyperliquidWebSocketClient, NautilusWsMessage},
};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce, TriggerType},
    identifiers::{AccountId, ClientOrderId},
    instruments::{Instrument, InstrumentAny},
    reports::OrderStatusReport,
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;

use super::{HTTP_TIMEOUT_SECS, TestnetMarketCatalog, WS_INIT_TIMEOUT, info_step, init_step};
use super::{OrderDenial, OrderGate, OrderGuard};
use nautilus_hyperliquid::websocket::{ExecutionReport, SocketState, SocketStateSink};

#[cfg(feature = "recovery-fixture")]
mod recovery_fixture;
#[cfg(test)]
pub(super) mod tests;

/// Computes Hyperliquid's price bound using supplied quote and market metadata.
pub fn market_order_price(
    instrument: &dyn Instrument,
    quote: &QuoteTick,
    side: OrderSide,
    slippage_bps: Option<u32>,
    default_slippage_bps: u32,
) -> Result<Price, Box<dyn Error + Send + Sync>> {
    if quote.instrument_id != instrument.id()
        || !quote.bid_price.is_positive()
        || !quote.ask_price.is_positive()
        || quote.bid_price > quote.ask_price
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid quote for the selected instrument",
        )
        .into());
    }
    let is_buy = side == OrderSide::Buy;
    let precision = instrument.price_precision();
    let Some(slippage_bps) = slippage_bps else {
        let price = Price::from_decimal(derive_market_order_price(
            quote,
            is_buy,
            precision,
            default_slippage_bps,
        ))?;
        return Ok(instrument.try_normalize_price(price)?);
    };

    let best = if is_buy {
        quote.ask_price
    } else {
        quote.bid_price
    };
    let cap = derive_limit_from_trigger(best.as_decimal(), is_buy, slippage_bps);
    if !cap.is_sign_positive() || cap.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Market slippage must leave a positive execution price",
        )
        .into());
    }
    let magnitude = cap.mantissa().unsigned_abs().ilog10() as i32 - cap.scale() as i32;
    // Integer prices are always legal. At lower prices up to five significant digits can be used.
    let precision = precision.min((4 - magnitude).max(0) as u8);
    // A buy may spend less than its cap and a sell may accept more than its floor.
    let price = Price::from_decimal(clamp_price_to_precision(cap, precision, !is_buy))?;
    let price = instrument.try_normalize_price(price)?;
    if (is_buy && price < best) || (!is_buy && price > best) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "The requested market slippage is too small to reach the best quote at a valid price",
        )
        .into());
    }
    Ok(price)
}

const POST_TIMEOUT: Duration = Duration::from_secs(8);
pub const DEFAULT_WS_ACTION_LIMIT: u16 = 24;
pub const MAX_WS_ACTION_LIMIT: u16 = nautilus_hyperliquid::common::consts::INFLIGHT_MAX as u16;

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct OrderIdentity {
    pub client_order_id: ClientOrderId,
    pub cloid: String,
}

/// Private execution reports and reconnect notifications from the order socket.
pub struct TestnetExecutionEvents {
    socket: HyperliquidWebSocketClient,
}

pub enum TestnetExecutionEvent {
    Reports(Vec<ExecutionReport>),
    Reconnected,
}

impl TestnetExecutionEvents {
    pub async fn next_event(&mut self) -> Option<TestnetExecutionEvent> {
        while let Some(message) = self.socket.next_event().await {
            match message {
                NautilusWsMessage::Reconnected => return Some(TestnetExecutionEvent::Reconnected),
                NautilusWsMessage::ExecutionReports(reports) => {
                    return Some(TestnetExecutionEvent::Reports(reports));
                }
                _ => {}
            }
        }
        None
    }
}

pub struct TestnetOrder {
    pub side: OrderSide,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub quantity: Quantity,
    pub price: Option<Price>,
    pub trigger_price: Option<Price>,
    pub reduce_only: bool,
}

impl TestnetOrder {
    pub fn validate_form(&self) -> Result<(), SubmitError> {
        match (
            self.order_type,
            self.time_in_force,
            self.post_only,
            self.price,
            self.trigger_price,
        ) {
            (OrderType::Market, TimeInForce::Ioc, false, Some(_), None)
            | (OrderType::Limit, TimeInForce::Gtc, _, Some(_), None)
            | (OrderType::Limit, TimeInForce::Ioc, false, Some(_), None)
            | (
                OrderType::StopMarket | OrderType::MarketIfTouched,
                TimeInForce::Gtc,
                false,
                None,
                Some(_),
            )
            | (
                OrderType::StopLimit | OrderType::LimitIfTouched,
                TimeInForce::Gtc,
                false,
                Some(_),
                Some(_),
            ) => Ok(()),
            _ => Err(SubmitError::invalid(
                "Invalid order prices, time in force, or post-only instruction",
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub struct SubmitError {
    pub code: &'static str,
    pub message: String,
    venue_rejection: bool,
}

impl SubmitError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            venue_rejection: false,
        }
    }

    pub(super) fn venue_rejected(message: impl Into<String>) -> Self {
        Self {
            venue_rejection: true,
            ..Self::new("order_rejected", message)
        }
    }

    pub fn is_confirmed_venue_rejection(&self) -> bool {
        self.venue_rejection
    }

    pub(super) fn not_sent(denial: OrderDenial) -> Self {
        Self::new(denial.code(), denial.to_string())
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_order", message)
    }
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl Error for SubmitError {}

#[derive(Clone)]
pub struct TestnetExecution {
    network: HyperliquidEnvironment,
    pub(super) signer: HyperliquidHttpClient,
    pub(super) account_address: String,
    pub(super) account_id: AccountId,
    instrument: InstrumentAny,
    pub(super) socket: HyperliquidWebSocketClient,
    connection_gate: OrderGate,
    order_guard: Option<OrderGuard>,
    #[cfg(feature = "recovery-fixture")]
    pub(super) recovery_fixture_info: Option<HyperliquidRawHttpClient>,
}

impl TestnetExecution {
    pub async fn connect(
        private_key: String,
        configured_address: String,
    ) -> Result<(Self, TestnetExecutionEvents, TestnetMarketCatalog), Box<dyn Error + Send + Sync>>
    {
        Self::connect_for(
            HyperliquidEnvironment::Testnet,
            private_key,
            configured_address,
        )
        .await
    }

    pub async fn connect_for(
        network: HyperliquidEnvironment,
        private_key: String,
        configured_address: String,
    ) -> Result<(Self, TestnetExecutionEvents, TestnetMarketCatalog), Box<dyn Error + Send + Sync>>
    {
        Self::connect_with_action_limit(
            network,
            private_key,
            configured_address,
            DEFAULT_WS_ACTION_LIMIT,
        )
        .await
    }

    pub async fn connect_with_action_limit(
        network: HyperliquidEnvironment,
        private_key: String,
        configured_address: String,
        action_limit: u16,
    ) -> Result<(Self, TestnetExecutionEvents, TestnetMarketCatalog), Box<dyn Error + Send + Sync>>
    {
        let signer = execution_signer(network, &private_key, Some(configured_address))?;
        drop(private_key);
        let account_address = signer.get_account_address()?;
        let account_id = AccountId::new_checked("HYPERLIQUID-001")?;

        let signer_address = signer.get_user_address()?;
        let (_, markets) = tokio::try_join!(
            verify_signer_account(network, signer_address, &account_address),
            TestnetMarketCatalog::load_for(network),
        )?;
        let instrument = markets.resolve("BTC")?.clone();
        for market in markets.instruments() {
            signer.cache_instrument(market);
        }
        if signer
            .get_asset_index(instrument.id().symbol.as_str())
            .is_none()
        {
            return Err(
                io::Error::other("Default BTC perpetual asset index is unavailable").into(),
            );
        }

        let (mut socket, connection_gate) =
            watch_execution_socket(HyperliquidWebSocketClient::new(
                None,
                network,
                Some(account_id),
                Default::default(),
                None,
            ));
        socket = socket.with_action_limit(action_limit.into(), connection_gate.clone())?;
        socket.cache_instruments(markets.instruments().to_vec());
        socket.set_post_timeout(POST_TIMEOUT);
        connect_execution_socket(&mut socket, network).await?;
        let subscriptions = socket.clone();
        let subscription_address = account_address.clone();
        tokio::spawn(async move {
            if let Err(error) = subscriptions
                .subscribe_all_user_channels(&subscription_address)
                .await
            {
                eprintln!(
                    "Hyperliquid {network} account update subscriptions unavailable: {error}"
                );
            }
        });
        Ok((
            Self {
                network,
                signer,
                account_address,
                account_id,
                instrument,
                socket: socket.clone(),
                connection_gate,
                order_guard: None,
                #[cfg(feature = "recovery-fixture")]
                recovery_fixture_info: None,
            },
            TestnetExecutionEvents { socket },
            markets,
        ))
    }

    pub fn network(&self) -> HyperliquidEnvironment {
        self.network
    }

    pub fn account_address(&self) -> &str {
        &self.account_address
    }

    pub fn account_id(&self) -> AccountId {
        self.account_id
    }

    pub fn execution_connected(&self) -> bool {
        self.socket.is_active()
    }

    pub fn private_execution_ready(&self) -> bool {
        self.execution_connected() && self.socket.subscription_count() >= 2
    }

    pub fn connection_gate(&self) -> OrderGate {
        self.connection_gate.clone()
    }

    pub fn with_order_guard(mut self, guard: OrderGuard) -> Self {
        self.socket = self.socket.with_order_guard(guard.clone());
        self.order_guard = Some(guard);
        self
    }

    pub fn with_opening_guard(mut self, guard: Result<OrderGuard, OrderDenial>) -> Self {
        self.socket = self.socket.with_opening_guard(guard);
        self
    }

    pub fn with_action_guard(mut self, guard: OrderGuard) -> Self {
        self.socket = self.socket.with_action_guard(guard);
        self
    }

    pub fn submission_guard(&self) -> Option<&OrderGuard> {
        self.order_guard.as_ref()
    }

    pub(super) fn check_order_guard(&self) -> Result<(), SubmitError> {
        if let Some(guard) = &self.order_guard {
            guard.check().map_err(SubmitError::not_sent)?;
            if !self.socket.is_active() {
                return Err(SubmitError::not_sent(OrderDenial::Disconnected));
            }
        }
        Ok(())
    }

    pub fn instrument(&self) -> &InstrumentAny {
        &self.instrument
    }

    pub fn for_instrument(&self, instrument: &InstrumentAny) -> Self {
        let mut execution = self.clone();
        execution.instrument = instrument.clone();
        execution
    }

    pub fn is_perpetual(&self) -> bool {
        matches!(self.instrument, InstrumentAny::CryptoPerpetual(_))
    }

    pub fn dex(&self) -> Option<&str> {
        match &self.instrument {
            InstrumentAny::CryptoPerpetual(perp) => {
                perp.raw_symbol.as_str().split_once(':').map(|(dex, _)| dex)
            }
            _ => None,
        }
    }

    pub fn collateral_currency(&self) -> Currency {
        self.instrument.settlement_currency()
    }

    pub(super) fn asset_index(&self) -> Result<AssetId, SubmitError> {
        self.signer
            .get_asset_index(self.instrument.id().symbol.as_str())
            .ok_or_else(|| {
                SubmitError::new(
                    "execution_unavailable",
                    "The selected Hyperliquid market's asset index is unavailable",
                )
            })
    }

    pub fn market_price(
        &self,
        quote: &QuoteTick,
        side: OrderSide,
    ) -> Result<Price, Box<dyn Error + Send + Sync>> {
        self.market_price_with_slippage(quote, side, None)
    }

    /// Prices a prepared order at the price the adapter includes in the exchange action.
    pub fn order_wire_price(&self, order: &TestnetOrder) -> Result<Decimal, SubmitError> {
        if let Some(price) = order.price {
            return Ok(self.exact_venue_price(price, "Order price")?.as_decimal());
        }
        let trigger = order
            .trigger_price
            .ok_or_else(|| SubmitError::invalid("Order price is missing"))?;
        let trigger = self.exact_venue_price(trigger, "Trigger price")?;
        let precision = self
            .signer
            .get_price_precision(self.instrument.id().symbol.as_str())
            .unwrap_or(2);
        Ok(derive_market_order_limit_price(
            trigger.as_decimal(),
            order.side == OrderSide::Buy,
            precision,
            self.signer.market_order_slippage_bps(),
        ))
    }

    /// Computes the price bound for an IOC market order at the given best quote.
    pub fn market_price_with_slippage(
        &self,
        quote: &QuoteTick,
        side: OrderSide,
        slippage_bps: Option<u32>,
    ) -> Result<Price, Box<dyn Error + Send + Sync>> {
        market_order_price(
            &self.instrument,
            quote,
            side,
            slippage_bps,
            self.signer.market_order_slippage_bps(),
        )
    }

    /// Allocates both order identifiers before any exchange dispatch.
    pub fn new_order_identity(&self) -> Result<OrderIdentity, SubmitError> {
        let client_order_id = ClientOrderId::new_checked(UUID4::new().to_string())
            .map_err(|_| SubmitError::new("internal", "Could not create an order ID"))?;
        Ok(OrderIdentity {
            client_order_id,
            cloid: Cloid::from_client_order_id(client_order_id).to_hex(),
        })
    }

    #[cfg(test)]
    async fn submit(&self, order: TestnetOrder) -> Result<OrderStatusReport, SubmitError> {
        self.submit_with_identity(order, &self.new_order_identity()?)
            .await
    }

    pub async fn submit_with_identity(
        &self,
        order: TestnetOrder,
        identity: &OrderIdentity,
    ) -> Result<OrderStatusReport, SubmitError> {
        order.validate_form()?;
        let quantity = self
            .instrument
            .try_normalize_qty(order.quantity)
            .map_err(|error| SubmitError::invalid(error.to_string()))?;
        if !quantity.is_positive() {
            return Err(SubmitError::invalid("Quantity must be positive"));
        }
        let price = order
            .price
            .map(|value| self.exact_venue_price(value, "Order price"))
            .transpose()?;
        let trigger_price = order
            .trigger_price
            .map(|value| self.exact_venue_price(value, "Trigger price"))
            .transpose()?;
        self.check_order_guard()?;
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Testnet order WebSocket is disconnected",
            ));
        }

        let OrderIdentity {
            client_order_id,
            cloid,
        } = identity;
        let result = self
            .socket
            .submit_order(
                &self.signer,
                self.instrument.id(),
                *client_order_id,
                order.side,
                order.order_type,
                quantity,
                order.time_in_force,
                price,
                trigger_price,
                order.post_only,
                order.reduce_only,
            )
            .await;

        match result {
            Err(ExchangeError::OrderNotSent(denial)) => Err(SubmitError::not_sent(denial)),
            Ok(Some(report)) => {
                let mut report = report
                    .with_reduce_only(order.reduce_only)
                    .with_post_only(order.post_only);
                if trigger_price.is_some() {
                    report = report.with_trigger_type(TriggerType::MarkPrice);
                }
                // The post reply's `filled` status includes partial IOC executions.
                if order.time_in_force == TimeInForce::Ioc
                    && matches!(
                        report.order_status,
                        OrderStatus::Filled | OrderStatus::PartiallyFilled
                    )
                    && report.filled_qty < report.quantity
                {
                    report.order_status = OrderStatus::Canceled;
                    report = report.with_cancel_reason("Unfilled remainder canceled".to_owned());
                }
                Ok(report)
            }
            // The adapter's POST response validator prefixes venue verdicts.
            // Other BadRequest values can come from its local preparation.
            Err(ref error @ ExchangeError::BadRequest(ref reason))
                if reason.starts_with("Order submission rejected: ")
                    || reason.starts_with("Order submission failed: ")
                    || reason.starts_with("API error: ") =>
            {
                Err(SubmitError::venue_rejected(format!(
                    "{error} (client order ID {client_order_id}, CLOID {cloid})"
                )))
            }
            Err(
                error @ (ExchangeError::BadRequest(_)
                | ExchangeError::RateLimit { .. }
                | ExchangeError::NonceWindow(_)),
            ) => Err(SubmitError::new(
                "order_rejected",
                format!("{error} (client order ID {client_order_id}, CLOID {cloid})",),
            )),
            Err(ExchangeError::Auth(_)) => Err(SubmitError::new(
                "order_rejected",
                format!(
                    "Hyperliquid rejected authorization (client order ID {client_order_id}, CLOID {cloid})",
                ),
            )),
            // The public adapter API does not distinguish transport errors before vs after dispatch.
            Ok(None) | Err(_) => Err(SubmitError::new(
                "order_outcome_unknown",
                format!(
                    "No definitive Hyperliquid order result (client order ID {client_order_id}, CLOID {cloid}). Query the order before resubmitting.",
                ),
            )),
        }
    }

    pub(super) fn exact_venue_price(
        &self,
        price: Price,
        label: &str,
    ) -> Result<Price, SubmitError> {
        validate_order_price(
            &self.instrument,
            price,
            label,
            self.signer
                .get_price_precision(self.instrument.id().symbol.as_str()),
        )
    }
}

/// Applies the instrument's price increment and Hyperliquid's wire price constraints.
pub fn validate_order_price(
    instrument: &dyn Instrument,
    price: Price,
    label: &str,
    wire_precision: Option<u8>,
) -> Result<Price, SubmitError> {
    let price = instrument
        .try_normalize_price(price)
        .map_err(|error| SubmitError::invalid(error.to_string()))?;
    if !price.is_positive() {
        return Err(SubmitError::invalid("Price must be positive"));
    }
    normalize_or_validate_wire_price(price.as_decimal(), label, wire_precision, false)
        .map_err(|error| SubmitError::invalid(error.to_string()))?;
    Ok(price)
}

fn watch_execution_socket(
    socket: HyperliquidWebSocketClient,
) -> (HyperliquidWebSocketClient, OrderGate) {
    let gate = OrderGate::new(OrderDenial::Disconnected);
    let observer = gate.clone();
    let socket = socket.with_state_sink(SocketStateSink::new(move |state| match state {
        SocketState::Connected => observer.open(observer.state().generation),
        SocketState::Disconnected => observer.close(),
    }));
    (socket, gate)
}

fn execution_signer(
    network: HyperliquidEnvironment,
    private_key: &str,
    account_address: Option<String>,
) -> Result<HyperliquidHttpClient, Box<dyn Error + Send + Sync>> {
    let (key_field, account_field) = match network {
        HyperliquidEnvironment::Testnet => {
            ("HYPERLIQUID_TESTNET_PK", "HYPERLIQUID_ACCOUNT_ADDRESS")
        }
        HyperliquidEnvironment::Mainnet => {
            ("HYPERLIQUID_PK", "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS")
        }
    };
    let secrets = Secrets::from_private_key(private_key, None, network)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("Invalid {key_field}")))?;
    let mut signer = HyperliquidHttpClient::with_secrets(&secrets, HTTP_TIMEOUT_SECS, None)
        .map_err(|_| {
            io::Error::other(format!(
                "Could not initialize the Hyperliquid {network} signer"
            ))
        })?;
    if let Some(address) = account_address {
        signer.set_account_address(Some(address)).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Invalid {account_field}"),
            )
        })?;
    }
    signer.set_account_id(AccountId::new_checked("HYPERLIQUID-001")?);
    signer.set_include_builder_attribution(false);
    // Validate exact wire prices instead of rounding a user's limit or stop.
    signer.set_normalize_prices(false);
    Ok(signer)
}

async fn connect_execution_socket(
    socket: &mut HyperliquidWebSocketClient,
    network: HyperliquidEnvironment,
) -> io::Result<()> {
    init_step(
        &format!("Hyperliquid {network} execution WebSocket handshake"),
        WS_INIT_TIMEOUT,
        socket.connect(),
    )
    .await
}

async fn verify_signer_account(
    network: HyperliquidEnvironment,
    signer_address: String,
    account_address: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let http = HyperliquidRawHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
    let request = InfoRequest {
        request_type: HyperliquidInfoRequestType::UserRole,
        // The userRole request takes the same single user field.
        params: InfoRequestParams::SpotClearinghouseState(SpotClearinghouseStateParams {
            user: signer_address.clone(),
        }),
    };
    let role = info_step(
        network,
        &format!("Hyperliquid {network} signer account verification (userRole)"),
        http.send_info_request_raw(&request),
    )
    .await?;
    let matches_account = match role["role"].as_str() {
        Some("user") => signer_address.eq_ignore_ascii_case(account_address),
        Some("agent") => role["data"]["user"]
            .as_str()
            .is_some_and(|owner| owner.eq_ignore_ascii_case(account_address)),
        _ => false,
    };
    if !matches_account {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "Hyperliquid {network} signer does not belong to the configured trading account"
            ),
        )
        .into());
    }
    Ok(())
}
