use std::time::Duration;

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::http::{
    error::Error as ExchangeError,
    models::{
        AssetId, Cloid, HyperliquidExchangeAction, HyperliquidExchangeLimitParams,
        HyperliquidExchangeModifyOrderRequest, HyperliquidExchangeModifyStatus,
        HyperliquidExchangeModifyTarget, HyperliquidExchangeOrderKind,
        HyperliquidExchangeOrderStatus, HyperliquidExchangePlaceOrderRequest,
        HyperliquidExchangeResponse, HyperliquidExchangeResponseData, HyperliquidExchangeTif,
        RESPONSE_STATUS_OK,
    },
};
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    instruments::Instrument,
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use serde_json::Value;
use tokio::time::timeout;

use super::execution::{OrderIdentity, SubmitError, TestnetExecution};

const OPEN_ORDERS_TIMEOUT: Duration = Duration::from_secs(4);

/// The exact replacement order built from the venue's open-order response.
pub struct PreparedAmend<'a> {
    execution: &'a TestnetExecution,
    modify: HyperliquidExchangeModifyOrderRequest,
    price: Price,
    quantity: Quantity,
    requested_order_id: String,
    replacement_cloid: String,
}

impl PreparedAmend<'_> {
    pub fn price(&self) -> Price {
        self.price
    }

    pub fn quantity(&self) -> Quantity {
        self.quantity
    }

    pub fn reduce_only(&self) -> bool {
        self.modify.order.reduce_only
    }
}

impl TestnetExecution {
    /// Replaces a selected-market limit order's price, remaining size, or both using a new CLOID.
    /// Returns the price and size sent in the venue-confirmed modify request.
    pub async fn amend_limit(
        &self,
        order_id: &str,
        price: Option<Price>,
        quantity: Option<Quantity>,
        identity: &OrderIdentity,
    ) -> Result<(Price, Quantity), SubmitError> {
        let amend = self
            .prepare_amend_limit(order_id, price, quantity, identity)
            .await?;
        self.submit_amend(amend).await
    }

    /// Resolves the venue target and normalizes the replacement without sending an action.
    pub async fn prepare_amend_limit(
        &self,
        order_id: &str,
        price: Option<Price>,
        quantity: Option<Quantity>,
        identity: &OrderIdentity,
    ) -> Result<PreparedAmend<'_>, SubmitError> {
        if price.is_none() && quantity.is_none() {
            return Err(SubmitError::new(
                "invalid_order",
                "Supply a new limit price or remaining quantity",
            ));
        }
        let oid = order_id.parse::<u64>().ok();
        let cloid = if oid.is_none() {
            Some(Cloid::from_hex(order_id).map_err(|_| {
                SubmitError::new(
                    "invalid_order_id",
                    "Expected a numeric Hyperliquid order ID or a 0x-prefixed 32-character CLOID",
                )
            })?)
        } else {
            None
        };
        let price = price
            .map(|price| self.exact_venue_price(price, "Limit price"))
            .transpose()?;
        let quantity = quantity
            .map(|quantity| {
                if !quantity.is_positive() {
                    return Err(SubmitError::new(
                        "invalid_order",
                        "Remaining quantity must be positive",
                    ));
                }
                self.instrument()
                    .try_normalize_qty(quantity)
                    .map_err(|error| SubmitError::new("invalid_order", error.to_string()))
            })
            .transpose()?;
        self.check_order_guard()?;
        if !self.socket.is_active() {
            return Err(execution_unavailable(
                "Hyperliquid order WebSocket is disconnected",
            ));
        }
        let asset = self.asset_index()?;
        let open_orders = timeout(OPEN_ORDERS_TIMEOUT, self.selected_open_order_rows())
            .await
            .map_err(|_| SubmitError::new("amend_query_timeout", "Open order lookup timed out"))?
            .map_err(|error| SubmitError::new("amend_query_failed", error.to_string()))?;
        let order = open_orders
            .into_iter()
            .find(|order| {
                oid.is_some_and(|oid| order["oid"].as_u64() == Some(oid))
                    || cloid.is_some_and(|cloid| {
                        order["cloid"]
                            .as_str()
                            .and_then(|id| Cloid::from_hex(id).ok())
                            == Some(cloid)
                    })
            })
            .ok_or_else(|| {
                SubmitError::new(
                    "order_not_open",
                    "No open order in the selected instrument matches this ID",
                )
            })?;
        check_amend_target(&order)?;
        let report = self
            .open_order_report(order, get_atomic_clock_realtime().get_time_ns())
            .map_err(|error| SubmitError::new("invalid_amend_order", error.to_string()))?;
        let (modify, price, quantity) = limit_change(asset, &report, price, quantity, identity)?;
        Ok(PreparedAmend {
            execution: self,
            modify,
            price,
            quantity,
            requested_order_id: order_id.to_owned(),
            replacement_cloid: identity.cloid.clone(),
        })
    }

    /// Sends an already prepared replacement and returns its venue-confirmed price and quantity.
    pub async fn submit_amend(
        &self,
        amend: PreparedAmend<'_>,
    ) -> Result<(Price, Quantity), SubmitError> {
        if !std::ptr::eq(self, amend.execution) {
            return Err(SubmitError::new(
                "invalid_amend_order",
                "The replacement belongs to a different execution context",
            ));
        }
        let PreparedAmend {
            modify,
            price,
            quantity,
            requested_order_id,
            replacement_cloid,
            ..
        } = amend;
        let action = HyperliquidExchangeAction::Modify { modify };
        let result = match self.socket.post_action_exec(&self.signer, &action).await {
            Err(ExchangeError::OrderNotSent(denial)) => Err(SubmitError::not_sent(denial)),
            Ok(response) => check_amend_response(response),
            Err(ExchangeError::BadRequest(message)) if message.starts_with("API error: ") => {
                Err(rejected(message))
            }
            Err(ExchangeError::Auth(_)) => Err(rejected("Hyperliquid rejected authorization")),
            Err(error @ (ExchangeError::RateLimit { .. } | ExchangeError::NonceWindow(_))) => {
                Err(rejected(error.to_string()))
            }
            Err(_) => Err(unknown()),
        };
        result.map(|()| (price, quantity)).map_err(|error| {
            if error.code == "amend_outcome_unknown" {
                SubmitError::new(
                    error.code,
                    format!(
                        "{} Check original order {requested_order_id} and replacement CLOID {replacement_cloid}.",
                        error.message
                    ),
                )
            } else {
                error
            }
        })
    }
}

fn check_amend_target(order: &Value) -> Result<(), SubmitError> {
    let has_children = match &order["children"] {
        Value::Null => false,
        Value::Array(children) => !children.is_empty(),
        _ => {
            return Err(SubmitError::new(
                "invalid_amend_order",
                "Malformed order children",
            ));
        }
    };
    let unsupported_type = order["orderType"]
        .as_str()
        .is_some_and(|label| label != "Limit");
    if has_children
        || unsupported_type
        || order["isTrigger"] == true
        || order["isPositionTpsl"] == true
    {
        return Err(SubmitError::new(
            "unsupported_amend_order",
            "Only open limit orders without attached protection can be amended",
        ));
    }
    Ok(())
}

fn limit_change(
    asset: AssetId,
    report: &OrderStatusReport,
    price: Option<Price>,
    quantity: Option<Quantity>,
    identity: &OrderIdentity,
) -> Result<(HyperliquidExchangeModifyOrderRequest, Price, Quantity), SubmitError> {
    if report.order_type != OrderType::Limit
        || report
            .trigger_price
            .is_some_and(|price| price.is_positive())
        || report.time_in_force != TimeInForce::Gtc
    {
        return Err(SubmitError::new(
            "unsupported_amend_order",
            "Only open GTC or post-only limit orders can be amended",
        ));
    }
    let side = report
        .order_side
        .ok_or_else(|| SubmitError::new("invalid_amend_order", "Open order side is missing"))?;
    let price = price
        .or(report.price)
        .filter(|price| price.is_positive())
        .ok_or_else(|| {
            SubmitError::new(
                "invalid_amend_order",
                "The original limit price is missing or invalid",
            )
        })?;
    let remaining = report.quantity.as_decimal() - report.filled_qty.as_decimal();
    if remaining <= 0.into() {
        return Err(SubmitError::new(
            "order_not_open",
            "The order has no remaining quantity",
        ));
    }
    let quantity = match quantity {
        Some(quantity) => quantity,
        None => Quantity::from_decimal_dp(remaining, report.quantity.precision)
            .map_err(|error| SubmitError::new("invalid_amend_order", error.to_string()))?,
    };
    let oid = HyperliquidExchangeModifyTarget::from_venue_order_id(&report.venue_order_id)
        .map_err(|_| SubmitError::new("invalid_order_id", "Invalid venue order ID format"))?;
    let tif = if report.post_only {
        HyperliquidExchangeTif::Alo
    } else {
        HyperliquidExchangeTif::Gtc
    };
    let cloid = Cloid::from_client_order_id(identity.client_order_id);
    if cloid.to_hex() != identity.cloid
        || report
            .client_order_id
            .and_then(|id| Cloid::from_hex(id.as_str()).ok())
            == Some(cloid)
    {
        return Err(SubmitError::new(
            "invalid_order_id",
            "The replacement must use a new matching CLOID",
        ));
    }
    let modify = HyperliquidExchangeModifyOrderRequest {
        oid,
        order: HyperliquidExchangePlaceOrderRequest {
            asset,
            is_buy: side == OrderSide::Buy,
            price: price.as_decimal().normalize(),
            size: quantity.as_decimal().normalize(),
            reduce_only: report.reduce_only,
            kind: HyperliquidExchangeOrderKind::Limit {
                limit: HyperliquidExchangeLimitParams { tif },
            },
            cloid: Some(cloid),
        },
    };
    Ok((modify, price, quantity))
}

fn check_amend_response(response: HyperliquidExchangeResponse) -> Result<(), SubmitError> {
    let result = match response {
        HyperliquidExchangeResponse::Status { status, response }
            if status == RESPONSE_STATUS_OK =>
        {
            response
        }
        HyperliquidExchangeResponse::Error { error } => return Err(rejected(error)),
        _ => return Err(unknown()),
    };
    match serde_json::from_value::<HyperliquidExchangeResponseData>(result) {
        Ok(HyperliquidExchangeResponseData::Default) => Ok(()),
        Ok(HyperliquidExchangeResponseData::Modify { data }) => match data.statuses.as_slice() {
            [HyperliquidExchangeModifyStatus::Success(status)] if status == "success" => Ok(()),
            [HyperliquidExchangeModifyStatus::Error { error }] => Err(rejected(error)),
            _ => Err(unknown()),
        },
        Ok(HyperliquidExchangeResponseData::Order { data }) => match data.statuses.as_slice() {
            [
                HyperliquidExchangeOrderStatus::Resting { .. }
                | HyperliquidExchangeOrderStatus::Filled { .. },
            ] => Ok(()),
            [HyperliquidExchangeOrderStatus::Error { error }] => Err(rejected(error)),
            _ => Err(unknown()),
        },
        _ => Err(unknown()),
    }
}

fn execution_unavailable(message: &'static str) -> SubmitError {
    SubmitError::new("execution_unavailable", message)
}

fn rejected(reason: impl Into<String>) -> SubmitError {
    SubmitError::new("amend_rejected", reason)
}

fn unknown() -> SubmitError {
    SubmitError::new(
        "amend_outcome_unknown",
        "No definitive Hyperliquid amend result",
    )
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::OrderStatus,
        identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
    };
    use serde_json::json;

    use super::*;

    #[test]
    fn reprice_preserves_open_quantity_and_limit_order_flags() {
        let report = OrderStatusReport::new(
            AccountId::from("HYPERLIQUID-001"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            None,
            VenueOrderId::new("12345"),
            Some(OrderSide::Sell),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::PartiallyFilled,
            Quantity::from("0.007"),
            Quantity::from("0.004"),
            1.into(),
            2.into(),
            3.into(),
            None,
        )
        .with_post_only(true)
        .with_reduce_only(true)
        .with_price(Price::from("44000"));
        let client_order_id = ClientOrderId::from("amend-test");
        let identity = OrderIdentity {
            client_order_id,
            cloid: Cloid::from_client_order_id(client_order_id).to_hex(),
        };
        let (modify, price, quantity) =
            limit_change(0, &report, Some(Price::from("45001")), None, &identity).unwrap();
        assert_eq!(price, Price::from("45001"));
        assert_eq!(quantity, Quantity::from("0.003"));
        assert_eq!(
            serde_json::to_value(HyperliquidExchangeAction::Modify { modify }).unwrap(),
            json!({
                "type": "modify", "oid": 12345,
                "order": {
                    "a": 0, "b": false, "p": "45001", "s": "0.003", "r": true,
                    "t": {"limit": {"tif": "Alo"}}, "c": identity.cloid
                },
            })
        );

        let (modify, price, quantity) =
            limit_change(0, &report, None, Some(Quantity::from("0.005")), &identity).unwrap();
        assert_eq!(price, Price::from("44000"));
        assert_eq!(quantity, Quantity::from("0.005"));
        let action = serde_json::to_value(HyperliquidExchangeAction::Modify { modify }).unwrap();
        assert_eq!(action["order"]["p"], "44000");
        assert_eq!(action["order"]["s"], "0.005");

        let (modify, price, quantity) = limit_change(
            0,
            &report,
            Some(Price::from("46000")),
            Some(Quantity::from("0.001")),
            &identity,
        )
        .unwrap();
        assert_eq!(price, Price::from("46000"));
        assert_eq!(quantity, Quantity::from("0.001"));
        let action = serde_json::to_value(HyperliquidExchangeAction::Modify { modify }).unwrap();
        assert_eq!(action["order"]["p"], "46000");
        assert_eq!(action["order"]["s"], "0.001");
    }

    #[test]
    fn retains_attached_protection_and_rejects_non_limit_amend_targets() {
        for order in [
            json!({"children": [{"oid": 98}]}),
            json!({"isTrigger": true}),
            json!({"isPositionTpsl": true}),
            json!({"orderType": "Stop Limit", "isTrigger": false}),
        ] {
            assert_eq!(
                check_amend_target(&order).unwrap_err().code,
                "unsupported_amend_order"
            );
        }
        assert!(check_amend_target(&json!({"children": [], "isTrigger": false})).is_ok());
    }

    #[test]
    fn amend_ack_distinguishes_confirmation_rejection_and_unknown() {
        for (statuses, error) in [
            (json!(["success"]), None),
            (
                json!([{"error":"Order is no longer open"}]),
                Some("amend_rejected"),
            ),
            (json!([]), Some("amend_outcome_unknown")),
            (json!(["not recognized"]), Some("amend_outcome_unknown")),
        ] {
            let result = check_amend_response(HyperliquidExchangeResponse::Status {
                status: RESPONSE_STATUS_OK.to_owned(),
                response: json!({"type":"modify", "data":{"statuses":statuses}}),
            });
            assert_eq!(result.err().map(|error| error.code), error);
        }
    }
}
