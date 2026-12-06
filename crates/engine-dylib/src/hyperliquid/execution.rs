use std::{error::Error, fmt, io, time::Duration};

use nautilus_core::uuid::UUID4;
use nautilus_hyperliquid::{
    common::{
        credential::Secrets,
        enums::{HyperliquidEnvironment, HyperliquidInfoRequestType},
        parse::{clamp_price_to_precision, derive_limit_from_trigger, derive_market_order_price},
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

use super::{
    HTTP_TIMEOUT_SECS, TestnetMarketCatalog, WS_INIT_TIMEOUT, init_step, testnet_info_step,
};

#[cfg(feature = "recovery-fixture")]
mod recovery_fixture;
#[cfg(test)]
pub(super) mod tests;

const POST_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct OrderIdentity {
    pub client_order_id: ClientOrderId,
    pub cloid: String,
}

/// Reconnect notifications from the WebSocket used to submit testnet orders.
pub struct TestnetExecutionEvents {
    socket: HyperliquidWebSocketClient,
}

impl TestnetExecutionEvents {
    pub async fn next_reconnect(&mut self) -> Option<()> {
        while let Some(message) = self.socket.next_event().await {
            if matches!(message, NautilusWsMessage::Reconnected) {
                return Some(());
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

#[derive(Debug)]
pub struct SubmitError {
    pub code: &'static str,
    pub message: String,
}

impl SubmitError {
    pub(super) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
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
    pub(super) signer: HyperliquidHttpClient,
    pub(super) account_address: String,
    pub(super) account_id: AccountId,
    instrument: InstrumentAny,
    pub(super) socket: HyperliquidWebSocketClient,
    #[cfg(feature = "recovery-fixture")]
    pub(super) recovery_fixture_info: Option<HyperliquidRawHttpClient>,
}

impl TestnetExecution {
    pub async fn connect(
        private_key: String,
        configured_address: String,
    ) -> Result<(Self, TestnetExecutionEvents, TestnetMarketCatalog), Box<dyn Error + Send + Sync>>
    {
        let environment = HyperliquidEnvironment::Testnet;
        let secrets = Secrets::from_private_key(&private_key, None, environment).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "Invalid HYPERLIQUID_TESTNET_PK",
            )
        })?;
        drop(private_key);
        let mut signer = HyperliquidHttpClient::with_secrets(&secrets, HTTP_TIMEOUT_SECS, None)
            .map_err(|_| io::Error::other("Could not initialize the Hyperliquid testnet signer"))?;
        drop(secrets);
        signer
            .set_account_address(Some(configured_address))
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Invalid HYPERLIQUID_ACCOUNT_ADDRESS",
                )
            })?;
        let account_address = signer.get_account_address()?;
        let account_id = AccountId::new_checked("HYPERLIQUID-001")?;
        signer.set_account_id(account_id);
        signer.set_include_builder_attribution(false);
        // Validate exact wire prices instead of rounding a user's limit or stop.
        signer.set_normalize_prices(false);

        let signer_address = signer.get_user_address()?;
        let (_, markets) = tokio::try_join!(
            verify_signer_account(signer_address, &account_address),
            TestnetMarketCatalog::load(),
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

        let mut socket =
            HyperliquidWebSocketClient::new(None, environment, None, Default::default(), None);
        socket.set_post_timeout(POST_TIMEOUT);
        connect_execution_socket(&mut socket).await?;
        Ok((
            Self {
                signer,
                account_address,
                account_id,
                instrument,
                socket: socket.clone(),
                #[cfg(feature = "recovery-fixture")]
                recovery_fixture_info: None,
            },
            TestnetExecutionEvents { socket },
            markets,
        ))
    }

    pub fn account_address(&self) -> &str {
        &self.account_address
    }

    pub fn execution_connected(&self) -> bool {
        self.socket.is_active()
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
                    "The selected market's testnet asset index is unavailable",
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

    /// Computes the price bound for an IOC market order at the given best quote.
    pub fn market_price_with_slippage(
        &self,
        quote: &QuoteTick,
        side: OrderSide,
        slippage_bps: Option<u32>,
    ) -> Result<Price, Box<dyn Error + Send + Sync>> {
        if quote.instrument_id != self.instrument.id()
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
        let precision = self.instrument.price_precision();
        let Some(slippage_bps) = slippage_bps else {
            let price = Price::from_decimal(derive_market_order_price(
                quote,
                is_buy,
                precision,
                self.signer.market_order_slippage_bps(),
            ))?;
            return Ok(self.instrument.try_normalize_price(price)?);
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
        let price = self.instrument.try_normalize_price(price)?;
        if (is_buy && price < best) || (!is_buy && price > best) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "The requested market slippage is too small to reach the best quote at a valid price").into());
        }
        Ok(price)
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
        match (
            order.order_type,
            order.time_in_force,
            order.post_only,
            order.price,
            order.trigger_price,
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
            ) => {}
            _ => {
                return Err(SubmitError::invalid(
                    "Invalid order prices, time in force, or post-only instruction",
                ));
            }
        }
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
                    "Hyperliquid rejected the testnet authorization (client order ID {client_order_id}, CLOID {cloid})",
                ),
            )),
            // The public adapter API does not distinguish transport errors before vs after dispatch.
            Ok(None) | Err(_) => Err(SubmitError::new(
                "order_outcome_unknown",
                format!(
                    "No definitive testnet order result (client order ID {client_order_id}, CLOID {cloid}). Query the order before resubmitting.",
                ),
            )),
        }
    }

    pub(super) fn exact_price(&self, price: Price) -> Result<Price, SubmitError> {
        let price = self
            .instrument
            .try_normalize_price(price)
            .map_err(|error| SubmitError::invalid(error.to_string()))?;
        if !price.is_positive() {
            return Err(SubmitError::invalid("Price must be positive"));
        }
        Ok(price)
    }

    pub(super) fn exact_venue_price(
        &self,
        price: Price,
        label: &str,
    ) -> Result<Price, SubmitError> {
        let price = self.exact_price(price)?;
        let decimal = price.as_decimal().normalize();
        if !decimal.fract().is_zero() && decimal.mantissa().unsigned_abs().ilog10() >= 5 {
            return Err(SubmitError::invalid(format!(
                "{label} must follow Hyperliquid's five-significant-digit price rule"
            )));
        }
        Ok(price)
    }
}

async fn connect_execution_socket(socket: &mut HyperliquidWebSocketClient) -> io::Result<()> {
    init_step(
        "Hyperliquid testnet execution WebSocket handshake",
        WS_INIT_TIMEOUT,
        socket.connect(),
    )
    .await
}

async fn verify_signer_account(
    signer_address: String,
    account_address: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let http =
        HyperliquidRawHttpClient::new(HyperliquidEnvironment::Testnet, HTTP_TIMEOUT_SECS, None)?;
    let request = InfoRequest {
        request_type: HyperliquidInfoRequestType::UserRole,
        // The userRole request takes the same single user field.
        params: InfoRequestParams::SpotClearinghouseState(SpotClearinghouseStateParams {
            user: signer_address.clone(),
        }),
    };
    let role = testnet_info_step(
        "Hyperliquid testnet signer account verification (userRole)",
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
            "Testnet signer does not belong to HYPERLIQUID_ACCOUNT_ADDRESS",
        )
        .into());
    }
    Ok(())
}
