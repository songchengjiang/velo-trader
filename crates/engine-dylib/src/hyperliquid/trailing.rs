use nautilus_hyperliquid::http::models::{
    HyperliquidExchangeAction, HyperliquidTrailingRetracement,
};
use nautilus_model::{
    enums::OrderSide,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::execution::{SubmitError, TestnetExecution};

/// A venue-managed trailing distance in percentage points or quote price units.
#[derive(Debug, Clone, Copy)]
pub enum TrailingRetracement {
    Percent(Decimal),
    Price(Price),
}

impl TestnetExecution {
    /// Places a venue-managed trailing stop and returns the confirmed venue order ID.
    pub async fn submit_trailing_stop(
        &self,
        side: OrderSide,
        quantity: Quantity,
        retracement: TrailingRetracement,
        activation_price: Option<Price>,
        reduce_only: bool,
    ) -> Result<u64, SubmitError> {
        if !self.is_perpetual() {
            return Err(SubmitError::new(
                "unsupported_market",
                "Trailing stops require a perpetual market",
            ));
        }
        let (is_buy, size) = self.native_order_size(side, quantity)?;
        let retracement = match retracement {
            TrailingRetracement::Percent(percent) if percent > Decimal::ZERO => {
                HyperliquidTrailingRetracement::Percent(percent.normalize())
            }
            TrailingRetracement::Percent(_) => {
                return Err(SubmitError::new(
                    "invalid_order",
                    "Trailing retracement percentage must be positive",
                ));
            }
            TrailingRetracement::Price(price) => HyperliquidTrailingRetracement::Price(
                self.trailing_wire_price(price, "Trailing retracement")?,
            ),
        };
        let activation_px = activation_price
            .map(|price| self.trailing_wire_price(price, "Trailing activation price"))
            .transpose()?;
        let action = HyperliquidExchangeAction::TrailingStop {
            asset: self.asset_index()?,
            is_buy,
            size,
            reduce_only,
            retracement,
            activation_px,
        };
        let response = self
            .post_native_action(
                &action,
                "trailingStop",
                "trailing_stop_rejected",
                trailing_outcome_unknown,
            )
            .await?;
        trailing_order_id(&response["data"])
    }

    fn trailing_wire_price(&self, price: Price, label: &str) -> Result<Decimal, SubmitError> {
        let normalized = self.exact_venue_price(price, label)?;
        if normalized != price {
            return Err(SubmitError::new(
                "invalid_order",
                format!("{label} must fit the selected instrument's price grid"),
            ));
        }
        Ok(normalized.as_decimal().normalize())
    }
}

fn trailing_order_id(data: &Value) -> Result<u64, SubmitError> {
    let error = data.get("error").or_else(|| data["status"].get("error"));
    match (data.get("oid"), error) {
        (Some(oid), None) => oid
            .as_u64()
            .filter(|id| *id > 0)
            .ok_or_else(trailing_outcome_unknown),
        (None, Some(error)) => Err(error
            .as_str()
            .filter(|message| !message.is_empty())
            .map_or_else(trailing_outcome_unknown, |message| {
                SubmitError::new("trailing_stop_rejected", message)
            })),
        _ => Err(trailing_outcome_unknown()),
    }
}

fn trailing_outcome_unknown() -> SubmitError {
    SubmitError::new(
        "trailing_stop_outcome_unknown",
        "No definitive Hyperliquid trailing-stop submission result. Check 'query orders' and 'query history' before retrying.",
    )
}

#[cfg(test)]
mod tests {
    use futures_util::SinkExt;
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    use super::*;
    use crate::hyperliquid::execution::tests::{mock_execution, next_post};

    #[tokio::test]
    async fn trailing_stop_posts_retracement_and_activation_and_requires_an_order_id() {
        const OID: u64 = 9_007_199_254_740_995;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            for (retracement, activation, response) in [
                (
                    json!({"pct": "1.25%"}),
                    json!(null),
                    json!({"type": "trailingStop", "data": {"oid": OID}}),
                ),
                (
                    json!({"px": "450"}),
                    json!("50000"),
                    json!({"type": "trailingStop", "data": {"error": "activation price rejected"}}),
                ),
                (
                    json!({"pct": "1.25%"}),
                    json!(null),
                    json!({"type": "trailingStop", "data": {"oid": 0}}),
                ),
            ] {
                let post = next_post(&mut socket).await;
                assert_eq!(post["request"]["type"], "action");
                let payload = &post["request"]["payload"];
                assert!(payload["nonce"].as_u64().is_some_and(|nonce| nonce > 0));
                assert!(payload["signature"]["r"].is_string());
                assert_eq!(
                    payload["action"],
                    json!({"type": "trailingStop", "asset": 0, "isBuy": false, "sz": "0.02",
                        "reduceOnly": true, "retracement": retracement, "activationPx": activation})
                );
                let reply = json!({
                    "channel": "post",
                    "data": {"id": post["id"], "response": {"type": "action", "payload": {
                        "status": "ok", "response": response
                    }}}
                });
                socket
                    .send(Message::Text(reply.to_string().into()))
                    .await
                    .unwrap();
            }
        });
        let (execution, _events) = mock_execution(url).await;
        let size = Quantity::from("0.02");
        let percentage = TrailingRetracement::Percent(Decimal::new(125, 2));
        assert_eq!(
            execution
                .submit_trailing_stop(
                    OrderSide::Sell,
                    size,
                    TrailingRetracement::Percent(Decimal::ZERO),
                    None,
                    true,
                )
                .await
                .unwrap_err()
                .code,
            "invalid_order"
        );
        assert_eq!(
            execution
                .submit_trailing_stop(OrderSide::Sell, size, percentage, None, true)
                .await
                .unwrap(),
            OID
        );
        let rejected = execution
            .submit_trailing_stop(
                OrderSide::Sell,
                size,
                TrailingRetracement::Price(Price::from("450")),
                Some(Price::from("50000")),
                true,
            )
            .await
            .unwrap_err();
        assert_eq!(rejected.code, "trailing_stop_rejected");
        assert_eq!(rejected.message, "activation price rejected");
        assert_eq!(
            execution
                .submit_trailing_stop(OrderSide::Sell, size, percentage, None, true)
                .await
                .unwrap_err()
                .code,
            "trailing_stop_outcome_unknown"
        );
        server.await.unwrap();
    }
}
