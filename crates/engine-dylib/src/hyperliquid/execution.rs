use std::{error::Error, fmt, io, time::Duration};

use nautilus_core::uuid::UUID4;
use nautilus_hyperliquid::{
    common::{
        credential::Secrets,
        enums::{HyperliquidEnvironment, HyperliquidInfoRequestType},
        parse::derive_market_order_price,
    },
    http::{
        HyperliquidHttpClient,
        client::HyperliquidRawHttpClient,
        error::Error as ExchangeError,
        models::Cloid,
        query::{InfoRequest, InfoRequestParams, SpotClearinghouseStateParams},
    },
    websocket::{HyperliquidWebSocketClient, NautilusWsMessage},
};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderType, TimeInForce},
    identifiers::{AccountId, ClientOrderId},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};

use super::{
    HTTP_INIT_TIMEOUT, HTTP_TIMEOUT_SECS, WS_INIT_TIMEOUT, init_step, load_testnet_btc_perpetual,
};

#[cfg(test)]
mod tests;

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

pub struct TestnetExecution {
    pub(super) signer: HyperliquidHttpClient,
    pub(super) account_address: String,
    pub(super) account_id: AccountId,
    instrument: CryptoPerpetual,
    pub(super) socket: HyperliquidWebSocketClient,
}

impl TestnetExecution {
    pub async fn connect(
        private_key: String,
        configured_address: String,
    ) -> Result<(Self, TestnetExecutionEvents), Box<dyn Error + Send + Sync>> {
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
        let (_, instrument) = tokio::try_join!(
            verify_signer_account(signer_address, &account_address),
            load_testnet_btc_perpetual(&signer),
        )?;
        signer.cache_instrument(&InstrumentAny::CryptoPerpetual(instrument.clone()));
        if signer
            .get_asset_index(instrument.id.symbol.as_str())
            .is_none()
        {
            return Err(
                io::Error::other("BTC perpetual testnet asset index is unavailable").into(),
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
            },
            TestnetExecutionEvents { socket },
        ))
    }

    pub fn account_address(&self) -> &str {
        &self.account_address
    }

    pub fn instrument(&self) -> &CryptoPerpetual {
        &self.instrument
    }

    pub fn market_price(
        &self,
        quote: &QuoteTick,
        side: OrderSide,
    ) -> Result<Price, Box<dyn Error + Send + Sync>> {
        if quote.instrument_id != self.instrument.id()
            || !quote.bid_price.is_positive()
            || !quote.ask_price.is_positive()
            || quote.bid_price > quote.ask_price
        {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "Invalid BTC quote").into());
        }
        let price = Price::from_decimal(derive_market_order_price(
            quote,
            side == OrderSide::Buy,
            self.instrument.price_precision(),
            self.signer.market_order_slippage_bps(),
        ))?;
        Ok(self.instrument.try_normalize_price(price)?)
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
        let time_in_force = match (order.order_type, order.price, order.trigger_price) {
            (OrderType::Market, Some(_), None) => TimeInForce::Ioc,
            (OrderType::Limit, Some(_), None) | (OrderType::StopMarket, None, Some(_)) => {
                TimeInForce::Gtc
            }
            _ => {
                return Err(SubmitError::invalid(
                    "Invalid market, limit, or stop order parameters",
                ));
            }
        };
        let quantity = self
            .instrument
            .try_normalize_qty(order.quantity)
            .map_err(|error| SubmitError::invalid(error.to_string()))?;
        if !quantity.is_positive() {
            return Err(SubmitError::invalid("Quantity must be positive"));
        }
        let price = order
            .price
            .map(|value| self.exact_price(value))
            .transpose()?;
        let trigger_price = order
            .trigger_price
            .map(|value| self.exact_price(value))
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
                time_in_force,
                price,
                trigger_price,
                false,
                order.reduce_only,
            )
            .await;

        match result {
            Ok(Some(report)) => Ok(report.with_reduce_only(order.reduce_only)),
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

    fn exact_price(&self, price: Price) -> Result<Price, SubmitError> {
        let price = self
            .instrument
            .try_normalize_price(price)
            .map_err(|error| SubmitError::invalid(error.to_string()))?;
        if !price.is_positive() {
            return Err(SubmitError::invalid("Price must be positive"));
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
    let role = init_step(
        "Hyperliquid testnet signer account verification (userRole)",
        HTTP_INIT_TIMEOUT,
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
