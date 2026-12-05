use std::{error::Error, io};

use nautilus_hyperliquid::{
    common::enums::{HyperliquidEnvironment, HyperliquidInfoRequestType},
    http::{
        client::HyperliquidRawHttpClient,
        models::{Cloid, HyperliquidOrderStatus},
        query::{InfoRequest, InfoRequestParams, OrderStatusByCloidParams},
    },
};
use nautilus_model::{
    events::AccountState,
    reports::{OrderStatusReport, PositionStatusReport},
};
use serde_json::Value;

use super::{HTTP_TIMEOUT_SECS, execution::TestnetExecution};

type QueryError = Box<dyn Error + Send + Sync>;

impl TestnetExecution {
    /// Lists open orders for the configured account and fixed BTC perpetual.
    pub async fn orders(&self) -> Result<Vec<OrderStatusReport>, QueryError> {
        Ok(self
            .signer
            .request_order_status_reports(&self.account_address, Some(self.instrument().id))
            .await?)
    }

    /// Lists the configured account's BTC perpetual positions.
    pub async fn positions(&self) -> Result<Vec<PositionStatusReport>, QueryError> {
        Ok(self
            .signer
            .request_position_status_reports(&self.account_address, Some(self.instrument().id))
            .await?)
    }

    /// Returns the account's balances and margins as interpreted by NautilusTrader.
    pub async fn account(&self) -> Result<AccountState, QueryError> {
        Ok(self
            .signer
            .request_account_state(&self.account_address)
            .await?)
    }

    /// Queries an open or terminal order by its venue order ID or venue CLOID.
    pub async fn order_status(&self, id: &str) -> Result<Option<Value>, QueryError> {
        let status = if let Ok(oid) = id.parse::<u64>() {
            self.signer
                .info_order_status(&self.account_address, oid)
                .await?
        } else {
            let cloid = Cloid::from_hex(id).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Expected a numeric Hyperliquid order ID or a 0x-prefixed 32-character CLOID",
                )
            })?;
            let request = InfoRequest {
                request_type: HyperliquidInfoRequestType::OrderStatus,
                params: InfoRequestParams::OrderStatusByCloid(OrderStatusByCloidParams {
                    user: self.account_address.clone(),
                    cloid,
                }),
            };
            // The adapter's high-level CLOID lookup only covers open orders.
            let http = HyperliquidRawHttpClient::new(
                HyperliquidEnvironment::Testnet,
                HTTP_TIMEOUT_SECS,
                None,
            )?;
            serde_json::from_value::<HyperliquidOrderStatus>(
                http.send_info_request_raw(&request).await?,
            )?
        };

        let Some(order) = status.into_order() else {
            return Ok(None);
        };
        if order.order.coin.as_str() != self.instrument().raw_symbol.as_str() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "The Hyperliquid order is outside the configured BTC perpetual",
            )
            .into());
        }
        Ok(Some(serde_json::to_value(order)?))
    }
}
