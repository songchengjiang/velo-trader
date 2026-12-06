use std::{cmp::Reverse, io, num::NonZeroU32, time::Duration};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::{
    common::enums::HyperliquidLeverageType,
    http::{
        models::{AssetPosition, HyperliquidFills},
        query::InfoRequest,
    },
    websocket::messages::WsActiveAssetData,
};
use nautilus_model::{
    enums::OrderSide,
    instruments::Instrument,
    reports::{FillReport, PositionStatusReport},
    types::{Money, Price},
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::{QueryError, RECENT_FILL_LIMIT, TestnetExecution};

const ACTIVE_ASSET_TIMEOUT: Duration = Duration::from_secs(4);
const DEFAULT_FUNDING_LOOKBACK_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
const RECENT_FUNDING_LIMIT: usize = 50;

#[derive(Debug)]
pub struct FundingPayment {
    pub ts_ms: u64,
    pub amount: Money,
    pub position_size: Decimal,
    pub funding_rate: Decimal,
}

#[derive(Debug)]
pub struct PositionDetails {
    pub position: PositionStatusReport,
    pub leverage: Option<NonZeroU32>,
    pub is_cross: Option<bool>,
    pub mark_price: Option<Price>,
    pub unrealized_pnl: Option<Money>,
    pub margin_used: Option<Money>,
}

impl TestnetExecution {
    /// Reads the selected perpetual leverage even if the account is flat.
    pub async fn btc_leverage(&self) -> Result<NonZeroU32, QueryError> {
        Ok(self.btc_margin_settings().await?.0)
    }

    /// Reads the selected perpetual leverage and whether the venue reports cross margin.
    pub async fn btc_margin_settings(&self) -> Result<(NonZeroU32, bool), QueryError> {
        if !self.is_perpetual() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Margin settings require a perpetual instrument",
            )
            .into());
        }
        let (_, data) = self.active_asset_data().await?;
        let leverage = data.leverage;
        let is_cross = is_cross(leverage.leverage_type).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Hyperliquid reported an unknown leverage mode",
            )
        })?;
        let leverage = NonZeroU32::new(leverage.value).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Hyperliquid reported zero leverage",
            )
        })?;
        Ok((leverage, is_cross))
    }

    /// Returns the venue's maximum order size in base units for the selected perpetual and side.
    pub async fn perp_trade_capacity(&self, side: OrderSide) -> Result<Decimal, QueryError> {
        if !self.is_perpetual() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Perpetual trading capacity requires a perpetual instrument",
            )
            .into());
        }
        let (_, data) = self.active_asset_data().await?;
        let [buy, sell] = data.max_trade_szs;
        if buy < Decimal::ZERO || sell < Decimal::ZERO {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Hyperliquid reported a negative maximum trade size",
            )
            .into());
        }
        Ok(match side {
            OrderSide::Buy => buy,
            OrderSide::Sell => sell,
        })
    }

    pub(in crate::hyperliquid) async fn mark_price(&self) -> Result<Option<Price>, QueryError> {
        if !self.is_perpetual() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Mark price requires a perpetual instrument",
            )
            .into());
        }
        let (mark, _) = self.active_asset_data().await?;
        Ok(mark)
    }

    async fn active_asset_data(&self) -> Result<(Option<Price>, WsActiveAssetData), QueryError> {
        let user = self.account_address();
        let coin = self.instrument().raw_symbol();
        let request = InfoRequest::active_asset_data(user, coin.as_str());
        let response = tokio::time::timeout(ACTIVE_ASSET_TIMEOUT, self.account_info(&request))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Hyperliquid active asset data request timed out",
                )
            })??;
        // The adapter's WS response model has no optional HTTP mark field.
        let mark = required_decimal(&response["markPx"], "mark price")
            .ok()
            .and_then(|raw| {
                Price::from_decimal(raw)
                    .ok()
                    .filter(|price| price.is_positive() && price.as_decimal() == raw)
            });
        let active_asset: WsActiveAssetData = serde_json::from_value(response)?;
        if !active_asset.user.eq_ignore_ascii_case(user) || active_asset.coin != coin.inner() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Hyperliquid active asset data did not match the configured account and instrument",
            )
            .into());
        }
        Ok((mark, active_asset))
    }

    /// Returns up to 50 selected-market fills from the response window, newest first.
    pub async fn fills_by_time(
        &self,
        start_ms: u64,
        end_ms: Option<u64>,
    ) -> Result<Vec<FillReport>, QueryError> {
        let request = self.user_fills_time_range(start_ms, end_ms)?;
        let mut fills: HyperliquidFills =
            serde_json::from_value(self.account_info(&request).await?)?;
        fills.retain(|fill| {
            fill.coin.as_str() == self.instrument().raw_symbol().as_str()
                && in_time_range(fill.time, start_ms, end_ms)
        });
        fills.sort_by_key(|fill| Reverse(fill.time));
        self.fill_reports(fills.iter().take(RECENT_FILL_LIMIT))
    }

    /// Returns up to 50 selected perpetual funding payments, newest first.
    /// With an omitted start, the window starts seven days before the end time or now.
    pub async fn funding_history(
        &self,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Result<Vec<FundingPayment>, QueryError> {
        if !self.is_perpetual() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Funding history requires a perpetual instrument",
            )
            .into());
        }
        let start_ms = start_ms.unwrap_or_else(|| {
            end_ms
                .unwrap_or_else(|| get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000)
                .saturating_sub(DEFAULT_FUNDING_LOOKBACK_MS)
        });
        validate_time_range(start_ms, end_ms)?;
        let request = InfoRequest::user_funding(self.account_address(), start_ms, end_ms);
        let rows: Vec<Value> = serde_json::from_value(self.account_info(&request).await?)?;
        let mut payments = Vec::new();
        for row in rows {
            let delta = &row["delta"];
            let coin = delta["coin"].as_str().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Hyperliquid funding row is missing its coin",
                )
            })?;
            if coin != self.instrument().raw_symbol().as_str() {
                continue;
            }
            let ts_ms = row["time"].as_u64().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Hyperliquid funding row is missing its timestamp",
                )
            })?;
            if in_time_range(ts_ms, start_ms, end_ms) {
                payments.push(FundingPayment {
                    ts_ms,
                    amount: Money::from_decimal_exact(
                        required_decimal(&delta["usdc"], "funding amount")?,
                        self.collateral_currency(),
                    )?,
                    position_size: required_decimal(&delta["szi"], "funding position size")?,
                    funding_rate: required_decimal(&delta["fundingRate"], "funding rate")?,
                });
            }
        }
        payments.sort_by_key(|payment| Reverse(payment.ts_ms));
        payments.truncate(RECENT_FUNDING_LIMIT);
        Ok(payments)
    }

    /// Adds margin and unrealized P&L from the same clearinghouse snapshot.
    /// A separate active asset query provides the current mark when available.
    pub async fn position_details(&self) -> Result<Vec<PositionDetails>, QueryError> {
        let rows = self.selected_position_rows().await?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let mut details = Vec::with_capacity(rows.len());
        for row in rows {
            let mut position = self.position_report(&row, ts_init)?;
            let data = serde_json::from_value::<AssetPosition>(row)?.position;
            position.liquidation_price = data.liquidation_px;
            details.push(PositionDetails {
                position,
                leverage: NonZeroU32::new(data.leverage.value),
                is_cross: is_cross(data.leverage.leverage_type),
                mark_price: None,
                unrealized_pnl: Some(Money::from_decimal_exact(
                    data.unrealized_pnl,
                    self.collateral_currency(),
                )?),
                margin_used: Some(Money::from_decimal_exact(
                    data.margin_used,
                    self.collateral_currency(),
                )?),
            });
        }
        if details
            .iter()
            .any(|detail| !detail.position.quantity.is_zero())
        {
            let mark = self
                .active_asset_data()
                .await
                .ok()
                .and_then(|(mark, _)| mark);
            for detail in &mut details {
                detail.mark_price = mark;
            }
        }
        Ok(details)
    }

    pub(super) fn user_fills_time_range(
        &self,
        start_ms: u64,
        end_ms: Option<u64>,
    ) -> io::Result<InfoRequest> {
        validate_time_range(start_ms, end_ms)?;
        Ok(InfoRequest::user_fills_by_time(
            self.account_address(),
            start_ms,
            end_ms,
        ))
    }
}

fn is_cross(mode: HyperliquidLeverageType) -> Option<bool> {
    match mode {
        HyperliquidLeverageType::Cross => Some(true),
        HyperliquidLeverageType::Isolated => Some(false),
        HyperliquidLeverageType::Unknown => None,
    }
}

fn required_decimal(value: &Value, field: &str) -> Result<Decimal, QueryError> {
    value
        .as_str()
        .and_then(|text| text.trim().parse().ok())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Hyperliquid returned an invalid {field}"),
            )
            .into()
        })
}

fn validate_time_range(start_ms: u64, end_ms: Option<u64>) -> io::Result<()> {
    if end_ms.is_some_and(|end_ms| start_ms > end_ms) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Start time must not be later than end time",
        ));
    }
    Ok(())
}

pub(super) fn in_time_range(time: u64, start_ms: u64, end_ms: Option<u64>) -> bool {
    time >= start_ms && end_ms.is_none_or(|end_ms| time <= end_ms)
}

#[cfg(test)]
mod tests;
