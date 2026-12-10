use std::{collections::HashSet, time::Duration};

use nautilus_hyperliquid::http::{
    error::Error as ExchangeError,
    models::{
        AssetId, Cloid, HyperliquidExchangeAction, HyperliquidExchangeCancelByCloidRequest,
        HyperliquidExchangeCancelOrderRequest, HyperliquidExchangeCancelStatus,
        HyperliquidExchangeResponse, RESPONSE_STATUS_OK,
    },
};
use nautilus_model::{
    identifiers::{AccountId, InstrumentId},
    instruments::Instrument,
    reports::OrderStatusReport,
};
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

use super::execution::{SubmitError, TestnetExecution};

#[cfg(test)]
mod tests;

const BATCH_LIMIT: usize = 100;
// The command's WebSocket window plus snapshot time must fit within the CLI timeout.
const CANCEL_ALL_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Debug)]
pub struct BatchCancelResult {
    pub order_id: String,
    pub result: Result<(), SubmitError>,
}

impl TestnetExecution {
    /// Cancels a single order in the selected instrument by its venue ID or exact venue CLOID.
    pub async fn cancel(&self, order_id: &str) -> Result<(), SubmitError> {
        let action = cancel_action(self.asset_index()?, order_id)?;
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Hyperliquid order WebSocket is disconnected",
            ));
        }

        let response = self.socket.post_action_exec(&self.signer, &action).await;
        CancelReply::from(response).result_for(order_id, 0, 1)
    }

    /// Cancels selected position protection orders from the account snapshot.
    /// The caller can submit replacements only after every cancellation is confirmed.
    pub async fn cancel_position_protection(&self, orders: &[u64]) -> Result<(), SubmitError> {
        if orders.is_empty() {
            return Ok(());
        }
        if !self.is_perpetual() {
            return Err(SubmitError::new(
                "unsupported_market",
                "Position protection requires a perpetual instrument",
            ));
        }
        let mut seen = HashSet::with_capacity(orders.len());
        if orders.len() > BATCH_LIMIT || orders.iter().any(|oid| *oid == 0 || !seen.insert(*oid)) {
            return Err(SubmitError::new(
                "cancel_snapshot_invalid",
                format!("Expected up to {BATCH_LIMIT} distinct protection order IDs"),
            ));
        }
        let asset = self.asset_index()?;
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Hyperliquid order WebSocket is disconnected",
            ));
        }

        let targets: Vec<_> = orders
            .iter()
            .map(|&oid| HyperliquidExchangeCancelOrderRequest { asset, oid })
            .collect();
        let action = HyperliquidExchangeAction::Cancel {
            cancels: targets.clone(),
            fast: None,
        };
        let response = self.socket.post_action_exec(&self.signer, &action).await;
        require_protection_cancels(batch_results(&targets, &CancelReply::from(response)))
    }

    /// Cancels every open order in the selected instrument found in an account snapshot.
    pub async fn cancel_all(&self) -> Result<Vec<BatchCancelResult>, SubmitError> {
        let deadline = Instant::now() + CANCEL_ALL_TIMEOUT;
        let asset = self.asset_index()?;
        let orders = timeout_at(deadline, self.orders())
            .await
            .map_err(|_| {
                SubmitError::new("cancel_snapshot_timeout", "Open order snapshot timed out")
            })?
            .map_err(|error| SubmitError::new("cancel_snapshot_failed", error.to_string()))?;
        let targets = snapshot_targets(orders, self.account_id, self.instrument().id(), asset)?;
        let mut results = Vec::with_capacity(targets.len());
        for batch in targets.chunks(BATCH_LIMIT) {
            let expired = Instant::now() >= deadline;
            if expired || !self.socket.is_active() {
                let reason = if expired {
                    "cancel-all deadline reached"
                } else {
                    "Hyperliquid order WebSocket disconnected"
                };
                // All remaining targets belong to the same snapshot and operation.
                // Stop on an unavailable socket or expired deadline, never replay.
                let remaining = &targets[results.len()..];
                results.extend(remaining.iter().map(|target| not_sent(target.oid, reason)));
                break;
            }

            let action = HyperliquidExchangeAction::Cancel {
                cancels: batch.to_vec(),
                fast: None,
            };
            let reply = match timeout_at(
                deadline,
                self.socket.post_action_exec(&self.signer, &action),
            )
            .await
            {
                Ok(response) => CancelReply::from(response),
                Err(_) => CancelReply::Unknown,
            };
            results.extend(batch_results(batch, &reply));
        }
        Ok(results)
    }
}

fn cancel_action(asset: AssetId, order_id: &str) -> Result<HyperliquidExchangeAction, SubmitError> {
    if let Some(oid) = numeric_oid(order_id) {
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

fn numeric_oid(order_id: &str) -> Option<u64> {
    order_id
        .bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| order_id.parse().ok())
        .flatten()
}

fn snapshot_targets(
    orders: Vec<OrderStatusReport>,
    account_id: AccountId,
    instrument_id: InstrumentId,
    asset: AssetId,
) -> Result<Vec<HyperliquidExchangeCancelOrderRequest>, SubmitError> {
    let mut seen = HashSet::with_capacity(orders.len());
    let mut targets = Vec::with_capacity(orders.len());
    for order in orders {
        if order.account_id != account_id || order.instrument_id != instrument_id {
            return Err(SubmitError::new(
                "cancel_snapshot_invalid",
                "Open order snapshot contained an unexpected account or instrument",
            ));
        }
        let oid = numeric_oid(order.venue_order_id.as_str()).ok_or_else(|| {
            SubmitError::new(
                "cancel_snapshot_invalid",
                "Open order snapshot contained an invalid venue order ID",
            )
        })?;
        if seen.insert(oid) {
            targets.push(HyperliquidExchangeCancelOrderRequest { asset, oid });
        }
    }
    Ok(targets)
}

enum CancelReply {
    Statuses(Vec<Value>),
    Rejected(String),
    NotSent(super::OrderDenial),
    Unknown,
}

impl From<Result<HyperliquidExchangeResponse, ExchangeError>> for CancelReply {
    fn from(response: Result<HyperliquidExchangeResponse, ExchangeError>) -> Self {
        match response {
            Ok(HyperliquidExchangeResponse::Status {
                status,
                mut response,
            }) if status == RESPONSE_STATUS_OK && response["type"].as_str() == Some("cancel") => {
                match response
                    .get_mut("data")
                    .and_then(|data| data.get_mut("statuses"))
                {
                    Some(Value::Array(statuses)) => Self::Statuses(std::mem::take(statuses)),
                    _ => Self::Unknown,
                }
            }
            Err(ExchangeError::Auth(_)) => Self::Rejected("Authorization failed".into()),
            Err(ExchangeError::OrderNotSent(denial)) => Self::NotSent(denial),
            // Nautilus also uses BadRequest for an undecodable post status, so
            // only classify explicit venue error envelopes and explicit limits here.
            Err(ExchangeError::BadRequest(message)) if message.starts_with("API error: ") => {
                Self::Rejected(message)
            }
            Err(error @ (ExchangeError::RateLimit { .. } | ExchangeError::NonceWindow(_))) => {
                Self::Rejected(error.to_string())
            }
            _ => Self::Unknown,
        }
    }
}

impl CancelReply {
    fn result_for(&self, order_id: &str, index: usize, count: usize) -> Result<(), SubmitError> {
        let status = match self {
            Self::Statuses(statuses) if statuses.len() == count => statuses.get(index),
            Self::Rejected(reason) => return Err(rejected(order_id, reason)),
            Self::NotSent(denial) => {
                return Err(SubmitError::new(
                    "cancel_not_sent",
                    format!("Cancel {order_id}: {denial}"),
                ));
            }
            _ => return Err(unknown(order_id)),
        };
        let status = status.cloned().and_then(|status| {
            serde_json::from_value::<HyperliquidExchangeCancelStatus>(status).ok()
        });
        match status {
            Some(HyperliquidExchangeCancelStatus::Success(status)) if status == "success" => Ok(()),
            Some(HyperliquidExchangeCancelStatus::Error { error }) => {
                Err(rejected(order_id, &error))
            }
            _ => Err(unknown(order_id)),
        }
    }
}

fn batch_results<'a>(
    batch: &'a [HyperliquidExchangeCancelOrderRequest],
    reply: &'a CancelReply,
) -> impl Iterator<Item = BatchCancelResult> + 'a {
    batch.iter().enumerate().map(move |(index, target)| {
        let order_id = target.oid.to_string();
        let result = reply.result_for(&order_id, index, batch.len());
        BatchCancelResult { order_id, result }
    })
}

fn require_protection_cancels(
    results: impl Iterator<Item = BatchCancelResult>,
) -> Result<(), SubmitError> {
    let mut code = None;
    let mut details = Vec::new();
    for BatchCancelResult { order_id, result } in results {
        match result {
            Ok(()) => details.push(format!("Order {order_id} canceled.")),
            Err(error) => {
                if code.is_none() || error.code == "cancel_outcome_unknown" {
                    code = Some(error.code);
                }
                details.push(error.message);
            }
        }
    }
    match code {
        Some(code) => Err(SubmitError::new(
            code,
            format!(
                "Protection replacement halted. {} Run `query orders` to check which protection orders remain.",
                details.join(" ")
            ),
        )),
        None => Ok(()),
    }
}

fn not_sent(oid: u64, reason: &str) -> BatchCancelResult {
    BatchCancelResult {
        order_id: oid.to_string(),
        result: Err(SubmitError::new(
            "cancel_not_sent",
            format!("Cancel for {oid} was not sent: {reason}"),
        )),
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
