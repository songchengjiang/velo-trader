use std::{cmp::Reverse, collections::HashSet};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::{
    common::enums::{HyperliquidInfoRequestType, HyperliquidTwapStatus},
    http::{
        error::Error as ExchangeError,
        models::{
            HyperliquidExchangeAction, HyperliquidExchangeResponse, HyperliquidExchangeTwapRequest,
            RESPONSE_STATUS_OK,
        },
        query::{InfoRequest, InfoRequestParams, OpenOrdersParams},
    },
    websocket::{messages::WsTwapHistoryData, parse::parse_ws_twap_history_row},
};
use nautilus_model::{
    enums::OrderSide,
    instruments::{Instrument, InstrumentAny},
    types::Quantity,
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::execution::{SubmitError, TestnetExecution};

pub use nautilus_hyperliquid::data_types::HyperliquidTwapHistory as TwapHistoryEntry;

const RECENT_TWAP_LIMIT: usize = 50;
const MIN_TWAP_MINUTES: u32 = 5;
const MAX_TWAP_MINUTES: u32 = 7 * 24 * 60;

impl TestnetExecution {
    /// Places a venue-managed TWAP and returns its venue ID when confirmed.
    pub async fn submit_twap(
        &self,
        side: OrderSide,
        quantity: Quantity,
        minutes: u32,
        reduce_only: bool,
        randomize: bool,
    ) -> Result<u64, SubmitError> {
        if !matches!(
            self.instrument(),
            InstrumentAny::CryptoPerpetual(_) | InstrumentAny::CurrencyPair(_)
        ) {
            return Err(SubmitError::new(
                "unsupported_market",
                "TWAP submission requires a perpetual or spot market",
            ));
        }
        if !(MIN_TWAP_MINUTES..=MAX_TWAP_MINUTES).contains(&minutes) {
            return Err(SubmitError::new(
                "invalid_order",
                format!(
                    "TWAP duration must be {MIN_TWAP_MINUTES}–{MAX_TWAP_MINUTES} whole minutes"
                ),
            ));
        }
        if reduce_only && !self.is_perpetual() {
            return Err(SubmitError::new(
                "unsupported_market",
                "Reduce-only TWAP requires a perpetual market",
            ));
        }
        let (is_buy, size) = self.native_order_size(side, quantity)?;
        let action = HyperliquidExchangeAction::TwapPlace {
            twap: HyperliquidExchangeTwapRequest {
                asset: self.asset_index()?,
                is_buy,
                size,
                reduce_only,
                minutes,
                randomize,
            },
        };
        let response = self
            .post_native_action(
                &action,
                "twapOrder",
                "twap_order_rejected",
                twap_submit_unknown,
            )
            .await?;
        let status = &response["data"]["status"];
        if let Some(message) = status["error"]
            .as_str()
            .filter(|message| !message.is_empty())
            && status.get("running").is_none()
        {
            return Err(SubmitError::new("twap_order_rejected", message));
        }
        if status.get("error").is_none()
            && let Some(id) = status["running"]["twapId"].as_u64().filter(|id| *id > 0)
        {
            return Ok(id);
        }
        Err(twap_submit_unknown())
    }

    /// Fetches recent venue TWAP history for the selected market and configured account.
    pub async fn twap_history(&self) -> Result<Vec<TwapHistoryEntry>, SubmitError> {
        self.request_twap_history(Some(RECENT_TWAP_LIMIT)).await
    }

    /// Resolves a persisted TWAP ID to a live or terminal state in the selected market.
    pub async fn twap_terminal_for_recovery(&self, id: u64) -> Result<Option<bool>, SubmitError> {
        Ok(self
            .request_twap_history(None)
            .await?
            .into_iter()
            .find(|entry| entry.twap_id == Some(id))
            .and_then(|entry| match entry.status {
                HyperliquidTwapStatus::Activated => Some(false),
                HyperliquidTwapStatus::Finished
                | HyperliquidTwapStatus::Terminated
                | HyperliquidTwapStatus::Error => Some(true),
                HyperliquidTwapStatus::Unknown => None,
            }))
    }

    /// Detects venue-managed opening TWAPs whose future slices have no fixed order price.
    pub async fn has_pending_open_twap(&self) -> Result<bool, SubmitError> {
        let mut seen = HashSet::new();
        Ok(self
            .request_twap_history(None)
            .await?
            .into_iter()
            .any(|entry| {
                entry.twap_id.is_none_or(|id| seen.insert(id))
                    && !entry.reduce_only
                    && matches!(
                        entry.status,
                        HyperliquidTwapStatus::Activated | HyperliquidTwapStatus::Unknown
                    )
            }))
    }

    async fn request_twap_history(
        &self,
        limit: Option<usize>,
    ) -> Result<Vec<TwapHistoryEntry>, SubmitError> {
        let request = twap_history_request(self.account_address(), self.dex());
        let response = self
            .account_info(&request)
            .await
            .map_err(|error| history_failed(error.to_string()))?;
        self.selected_twap_history(response, limit)
    }

    fn selected_twap_history(
        &self,
        response: Value,
        limit: Option<usize>,
    ) -> Result<Vec<TwapHistoryEntry>, SubmitError> {
        let rows: Vec<WsTwapHistoryData> =
            serde_json::from_value(response).map_err(|error| history_failed(error.to_string()))?;
        let instrument = self.instrument();
        let coin = instrument.raw_symbol();
        let user = self.account_address();
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut history = Vec::new();
        for row in rows.iter().filter(|row| row.state.coin == coin.inner()) {
            if !row.state.user.eq_ignore_ascii_case(user) {
                return Err(history_failed(
                    "The venue returned history for a different account",
                ));
            }
            let entry = parse_ws_twap_history_row(row, user, true, Some(instrument), ts_init)
                .map_err(|error| history_failed(error.to_string()))?;
            history.push(entry);
        }
        history.sort_by_key(|entry| Reverse(entry.ts_event));
        if let Some(limit) = limit {
            history.truncate(limit);
        }
        Ok(history)
    }

    /// Cancels a venue-managed TWAP in the selected market.
    pub async fn cancel_twap(&self, twap_id: u64) -> Result<(), SubmitError> {
        let action = HyperliquidExchangeAction::TwapCancel {
            asset: self.asset_index()?,
            twap_id,
        };
        let response = self
            .post_native_action(
                &action,
                "twapCancel",
                "twap_cancel_rejected",
                cancel_unknown,
            )
            .await?;
        let cancel_status = &response["data"]["status"];
        if cancel_status == "success" {
            return Ok(());
        }
        if let Some(message) = cancel_status["error"]
            .as_str()
            .filter(|message| !message.is_empty())
        {
            return Err(SubmitError::new("twap_cancel_rejected", message));
        }
        Err(cancel_unknown())
    }

    pub(super) async fn post_native_action(
        &self,
        action: &HyperliquidExchangeAction,
        action_type: &str,
        rejection_code: &'static str,
        outcome_unknown: fn() -> SubmitError,
    ) -> Result<Value, SubmitError> {
        if !matches!(action, HyperliquidExchangeAction::TwapCancel { .. }) {
            self.check_order_guard()?;
        }
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Hyperliquid execution WebSocket is disconnected",
            ));
        }
        let response = self.socket.post_action_exec(&self.signer, action).await;
        if let Err(nautilus_hyperliquid::http::error::Error::OrderNotSent(denial)) = response {
            return Err(SubmitError::not_sent(denial));
        }
        native_action_response(response, action_type, rejection_code, outcome_unknown)
    }

    pub(super) fn native_order_size(
        &self,
        side: OrderSide,
        quantity: Quantity,
    ) -> Result<(bool, Decimal), SubmitError> {
        let normalized = self
            .instrument()
            .try_normalize_qty(quantity)
            .map_err(|error| SubmitError::new("invalid_order", error.to_string()))?;
        if !quantity.is_positive() || quantity != normalized {
            return Err(SubmitError::new(
                "invalid_order",
                "Enter a positive quantity on the selected instrument's size grid",
            ));
        }
        Ok((side == OrderSide::Buy, normalized.as_decimal().normalize()))
    }
}

fn twap_history_request(user: &str, dex: Option<&str>) -> InfoRequest {
    InfoRequest {
        request_type: HyperliquidInfoRequestType::TwapHistory,
        params: InfoRequestParams::OpenOrders(OpenOrdersParams {
            user: user.to_owned(),
            dex: dex.map(str::to_owned),
        }),
    }
}

fn history_failed(message: impl Into<String>) -> SubmitError {
    SubmitError::new("twap_history_failed", message)
}

fn twap_submit_unknown() -> SubmitError {
    SubmitError::new(
        "twap_order_outcome_unknown",
        "No definitive Hyperliquid TWAP submission result. Check 'query twap' before retrying.",
    )
}

fn cancel_unknown() -> SubmitError {
    SubmitError::new(
        "twap_cancel_outcome_unknown",
        "No definitive Hyperliquid TWAP cancellation result. Check 'query twap' before retrying.",
    )
}

fn native_action_response(
    result: Result<HyperliquidExchangeResponse, ExchangeError>,
    action_type: &str,
    rejection_code: &'static str,
    outcome_unknown: fn() -> SubmitError,
) -> Result<Value, SubmitError> {
    match result {
        Ok(HyperliquidExchangeResponse::Status { status, response })
            if status == RESPONSE_STATUS_OK && response["type"] == action_type =>
        {
            Ok(response)
        }
        Ok(HyperliquidExchangeResponse::Error { error }) => {
            Err(SubmitError::new(rejection_code, error))
        }
        Err(ExchangeError::BadRequest(message)) if message.starts_with("API error: ") => {
            Err(SubmitError::new(rejection_code, message))
        }
        Err(ExchangeError::Auth(_)) => Err(SubmitError::new(
            rejection_code,
            "Hyperliquid rejected authorization",
        )),
        Err(error @ (ExchangeError::RateLimit { .. } | ExchangeError::NonceWindow(_))) => {
            Err(SubmitError::new(rejection_code, error.to_string()))
        }
        _ => Err(outcome_unknown()),
    }
}

#[cfg(test)]
mod tests {
    use futures_util::SinkExt;
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    use super::*;
    use crate::hyperliquid::execution::tests::{mock_execution, next_post};

    #[test]
    fn history_request_uses_the_account_and_selected_dex() {
        assert_eq!(
            serde_json::to_value(twap_history_request("public-address", Some("test"))).unwrap(),
            json!({"type": "twapHistory", "user": "public-address", "dex": "test"})
        );
        assert_eq!(
            serde_json::to_value(twap_history_request("public-address", None)).unwrap(),
            json!({"type": "twapHistory", "user": "public-address"})
        );
    }

    #[tokio::test]
    async fn history_is_selected_sorted_limited_and_typed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let mock = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            accept_async(stream).await.unwrap()
        });
        let (execution, _events) = mock_execution(url).await;
        let _socket = mock.await.unwrap();
        let row = |coin: &str, user: &str, id: u64, time: u64| {
            json!({
                "state": {
                    "coin": coin, "user": user, "side": "B",
                    "sz": "2.5", "executedSz": 1, "executedNtl": "10200",
                    "minutes": 15, "reduceOnly": false, "randomize": true,
                    "timestamp": 1_700_000_000_000_u64
                },
                "status": {"status": "activated"},
                "time": time,
                "twapId": id
            })
        };
        let user = execution.account_address();
        let mut rows: Vec<_> = (0..51)
            .map(|id| row("BTC", user, id, 1_700_000_000 + id))
            .collect();
        rows.push(row("ETH", user, 300, 1_800_000_000_u64));
        let history = execution
            .selected_twap_history(json!(rows), Some(RECENT_TWAP_LIMIT))
            .unwrap();
        assert_eq!(history.len(), RECENT_TWAP_LIMIT);
        assert_eq!(history[0].twap_id, Some(50));
        assert_eq!(history[0].instrument_id, Some(execution.instrument().id()));
        assert_eq!(history[0].side, OrderSide::Buy);
        assert_eq!(history[0].executed_size.to_string(), "1");
        assert_eq!(history[49].twap_id, Some(1));
        assert!(
            execution
                .selected_twap_history(json!([row("BTC", "wrong", 300, 1_800_000_000)]), None)
                .is_err()
        );
        assert!(
            execution
                .selected_twap_history(json!({"error": "bad"}), None)
                .is_err()
        );
    }

    #[tokio::test]
    async fn placement_posts_the_native_action_and_requires_a_running_id() {
        const TWAP_ID: u64 = 9_007_199_254_740_993;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            for response in [
                json!({"type": "twapOrder", "data": {"status": {"running": {"twapId": TWAP_ID}}}}),
                json!({"type": "twapOrder", "data": {"status": {"error": "minimum TWAP notional"}}}),
                json!({"type": "twapOrder", "data": {"status": {"running": {}, "error": "conflicting"}}}),
                json!({"type": "default"}),
            ] {
                let post = next_post(&mut socket).await;
                assert_eq!(post["request"]["type"], "action");
                let payload = &post["request"]["payload"];
                assert!(payload["nonce"].as_u64().is_some_and(|nonce| nonce > 0));
                assert!(payload["signature"]["r"].is_string());
                assert_eq!(
                    payload["action"],
                    json!({"type": "twapOrder", "twap": {
                        "a": 0, "b": true, "s": "0.015", "r": true, "m": 5, "t": true,
                    }})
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
        let size = Quantity::from("0.015");
        for minutes in [0, 4, MAX_TWAP_MINUTES + 1] {
            let rejected = execution
                .submit_twap(OrderSide::Buy, size, minutes, false, false)
                .await
                .unwrap_err();
            assert_eq!(rejected.code, "invalid_order");
        }
        assert_eq!(
            execution
                .submit_twap(OrderSide::Buy, size, 5, true, true)
                .await
                .unwrap(),
            TWAP_ID
        );
        for expected in [
            "twap_order_rejected",
            "twap_order_outcome_unknown",
            "twap_order_outcome_unknown",
        ] {
            assert_eq!(
                execution
                    .submit_twap(OrderSide::Buy, size, 5, true, true)
                    .await
                    .unwrap_err()
                    .code,
                expected
            );
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cancellation_requires_a_correlated_explicit_venue_result() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            for (twap_id, response) in [
                (
                    99,
                    json!({"type": "twapCancel", "data": {"status": "success"}}),
                ),
                (
                    100,
                    json!({"type": "twapCancel", "data": {"status": {"error": "already canceled"}}}),
                ),
                (101, json!({"type": "default"})),
            ] {
                let post = next_post(&mut socket).await;
                assert_eq!(post["request"]["type"], "action");
                let payload = &post["request"]["payload"];
                assert!(payload["signature"]["r"].is_string());
                assert_eq!(
                    payload["action"],
                    json!({"type": "twapCancel", "a": 0, "t": twap_id})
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
        execution.cancel_twap(99).await.unwrap();
        let rejected = execution.cancel_twap(100).await.unwrap_err();
        assert_eq!(rejected.code, "twap_cancel_rejected");
        assert_eq!(rejected.message, "already canceled");
        let unknown = execution.cancel_twap(101).await.unwrap_err();
        assert_eq!(unknown.code, "twap_cancel_outcome_unknown");
        server.await.unwrap();
    }
}
