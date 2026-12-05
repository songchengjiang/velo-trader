use nautilus_hyperliquid::http::{
    error::Error as ExchangeError,
    models::{
        AssetId, Cloid, HyperliquidExchangeAction, HyperliquidExchangeCancelByCloidRequest,
        HyperliquidExchangeCancelOrderRequest, HyperliquidExchangeCancelStatus,
        HyperliquidExchangeResponse, HyperliquidExchangeResponseData, RESPONSE_STATUS_OK,
    },
};

use super::execution::{SubmitError, TestnetExecution};

impl TestnetExecution {
    /// Cancels a single BTC perpetual order by its venue ID or exact venue CLOID.
    pub async fn cancel(&self, order_id: &str) -> Result<(), SubmitError> {
        let asset = self
            .signer
            .get_asset_index(self.instrument().id.symbol.as_str())
            .ok_or_else(|| {
                SubmitError::new(
                    "execution_unavailable",
                    "BTC perpetual testnet asset index is unavailable",
                )
            })?;
        let action = cancel_action(asset, order_id)?;
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Testnet order WebSocket is disconnected",
            ));
        }

        match self.socket.post_action_exec(&self.signer, &action).await {
            Ok(response) => check_confirmation(order_id, response),
            Err(ExchangeError::Auth(_)) => Err(rejected(order_id, "Authorization failed")),
            // Nautilus also uses BadRequest for an undecodable post status, so
            // only classify explicit venue error envelopes and explicit limits here.
            Err(ExchangeError::BadRequest(message)) if message.starts_with("API error: ") => {
                Err(rejected(order_id, &message))
            }
            Err(error @ (ExchangeError::RateLimit { .. } | ExchangeError::NonceWindow(_))) => {
                Err(rejected(order_id, &error.to_string()))
            }
            Err(_) => Err(unknown(order_id)),
        }
    }
}

fn cancel_action(asset: AssetId, order_id: &str) -> Result<HyperliquidExchangeAction, SubmitError> {
    if order_id.bytes().all(|byte| byte.is_ascii_digit())
        && let Ok(oid) = order_id.parse()
    {
        return Ok(HyperliquidExchangeAction::Cancel {
            cancels: vec![HyperliquidExchangeCancelOrderRequest { asset, oid }],
            fast: None,
        });
    }
    let cloid = Cloid::from_hex(order_id).map_err(|_| {
        SubmitError::new(
            "invalid_order_id",
            "Expected a numeric Hyperliquid order ID or a 0x-prefixed 32-character CLOID",
        )
    })?;
    Ok(HyperliquidExchangeAction::CancelByCloid {
        cancels: vec![HyperliquidExchangeCancelByCloidRequest { asset, cloid }],
        fast: None,
    })
}

fn check_confirmation(
    order_id: &str,
    response: HyperliquidExchangeResponse,
) -> Result<(), SubmitError> {
    let HyperliquidExchangeResponse::Status { status, response } = response else {
        return Err(unknown(order_id));
    };
    if status != RESPONSE_STATUS_OK {
        return Err(unknown(order_id));
    }
    let Ok(HyperliquidExchangeResponseData::Cancel { data }) = serde_json::from_value(response)
    else {
        return Err(unknown(order_id));
    };

    match data.statuses.as_slice() {
        [HyperliquidExchangeCancelStatus::Success(status)] if status == "success" => Ok(()),
        [HyperliquidExchangeCancelStatus::Error { error }] => Err(rejected(order_id, error)),
        _ => Err(unknown(order_id)),
    }
}

fn rejected(order_id: &str, reason: &str) -> SubmitError {
    SubmitError::new(
        "cancel_rejected",
        format!("Cancel for {order_id} rejected: {reason}. Check with `query order {order_id}`."),
    )
}

fn unknown(order_id: &str) -> SubmitError {
    SubmitError::new(
        "cancel_outcome_unknown",
        format!(
            "No definitive cancel result for {order_id}. Check with `query order {order_id}` before retrying."
        ),
    )
}
