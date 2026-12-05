use std::{cmp::Reverse, error::Error, io};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::{
    common::enums::{HyperliquidEnvironment, HyperliquidInfoRequestType},
    http::{
        client::HyperliquidRawHttpClient,
        models::{Cloid, HyperliquidOrderStatus},
        parse::{
            parse_fill_report, parse_order_status_report_from_basic, parse_position_status_report,
        },
        query::{InfoRequest, InfoRequestParams, OrderStatusByCloidParams},
    },
    websocket::messages::WsBasicOrderData,
};
use nautilus_model::{
    events::AccountState,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
};
use serde_json::Value;

use super::{
    HTTP_TIMEOUT_SECS, HyperliquidOrderStatus as VenueOrderStatus, execution::TestnetExecution,
};

type QueryError = Box<dyn Error + Send + Sync>;

const RECENT_FILL_LIMIT: usize = 50;

impl TestnetExecution {
    /// Lists open orders for the configured account and fixed BTC perpetual.
    pub async fn orders(&self) -> Result<Vec<OrderStatusReport>, QueryError> {
        let open_orders: Vec<Value> = serde_json::from_value(
            self.signer
                .info_frontend_open_orders(&self.account_address)
                .await?,
        )?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut reports = Vec::new();
        for row in open_orders {
            let coin = row["coin"]
                .as_str()
                .ok_or_else(|| io::Error::other("Hyperliquid open order is missing its coin"))?;
            if coin == self.instrument().raw_symbol.as_str() {
                let order: WsBasicOrderData = serde_json::from_value(row)?;
                reports.push(parse_order_status_report_from_basic(
                    &order,
                    &VenueOrderStatus::Open,
                    self.instrument(),
                    self.account_id,
                    ts_init,
                )?);
            }
        }
        Ok(reports)
    }

    /// Returns up to 50 recent BTC perpetual fills, newest first.
    pub async fn fills(&self) -> Result<Vec<FillReport>, QueryError> {
        let mut fills = self.recent_fills_for_recovery().await?;
        fills.sort_by_key(|fill| Reverse(fill.ts_event));
        fills.truncate(RECENT_FILL_LIMIT);
        Ok(fills)
    }

    /// Fetches all BTC perpetual fills in the venue's recent response window.
    pub async fn recent_fills_for_recovery(&self) -> Result<Vec<FillReport>, QueryError> {
        let fills = self.signer.info_user_fills(&self.account_address).await?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        fills
            .iter()
            .filter(|fill| fill.coin.as_str() == self.instrument().raw_symbol.as_str())
            .map(|fill| {
                Ok(parse_fill_report(
                    fill,
                    self.instrument(),
                    self.account_id,
                    ts_init,
                )?)
            })
            .collect()
    }

    /// Lists the configured account's BTC perpetual positions.
    pub async fn positions(&self) -> Result<Vec<PositionStatusReport>, QueryError> {
        let state = self
            .signer
            .info_clearinghouse_state(&self.account_address)
            .await?;
        let positions = state["assetPositions"].as_array().ok_or_else(|| {
            io::Error::other("Hyperliquid clearinghouse state is missing assetPositions")
        })?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut reports = Vec::new();
        for position in positions {
            let coin = position["position"]["coin"]
                .as_str()
                .ok_or_else(|| io::Error::other("Hyperliquid position is missing its coin"))?;
            if coin == self.instrument().raw_symbol.as_str() {
                reports.push(parse_position_status_report(
                    position,
                    self.instrument(),
                    self.account_id,
                    ts_init,
                )?);
            }
        }
        Ok(reports)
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
