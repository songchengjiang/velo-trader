use std::{cmp::Reverse, io, num::NonZeroU32};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::{
    common::{
        consts::info_url,
        enums::{HyperliquidInfoRequestType, HyperliquidLeverageType},
    },
    http::models::{AssetPosition, HyperliquidFills},
    websocket::messages::WsActiveAssetData,
};
use nautilus_model::{
    enums::OrderSide,
    instruments::Instrument,
    reports::{FillReport, PositionStatusReport},
    types::{Money, Price},
};
use nautilus_network::http::{HttpClient, HttpRedirectPolicy};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use super::{HTTP_TIMEOUT_SECS, QueryError, RECENT_FILL_LIMIT, TestnetExecution};

const ACTIVE_ASSET_TIMEOUT_SECS: u64 = 4;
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
        btc_margin_settings_at(
            self.active_asset_info_url(),
            self.account_address(),
            self.instrument().raw_symbol().as_str(),
        )
        .await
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
        let (_, data) = active_asset_data_at(
            self.active_asset_info_url(),
            self.account_address(),
            self.instrument().raw_symbol().as_str(),
        )
        .await?;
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

    fn active_asset_info_url(&self) -> &str {
        #[cfg(any(test, feature = "recovery-fixture"))]
        if let Some(url) = &self.active_asset_info_url_override {
            return url;
        }
        info_url(self.network())
    }

    pub(in crate::hyperliquid) async fn mark_price(&self) -> Result<Option<Price>, QueryError> {
        if !self.is_perpetual() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Mark price requires a perpetual instrument",
            )
            .into());
        }
        let (mark, _) = active_asset_data_at(
            self.active_asset_info_url(),
            self.account_address(),
            self.instrument().raw_symbol().as_str(),
        )
        .await?;
        Ok(mark)
    }

    /// Returns up to 50 selected-market fills from the response window, newest first.
    pub async fn fills_by_time(
        &self,
        start_ms: u64,
        end_ms: Option<u64>,
    ) -> Result<Vec<FillReport>, QueryError> {
        self.fills_by_time_at(info_url(self.network()), start_ms, end_ms)
            .await
    }

    async fn fills_by_time_at(
        &self,
        url: &str,
        start_ms: u64,
        end_ms: Option<u64>,
    ) -> Result<Vec<FillReport>, QueryError> {
        let mut body = time_range_request(
            HyperliquidInfoRequestType::UserFillsByTime,
            self.account_address(),
            start_ms,
            end_ms,
        )?;
        body["aggregateByTime"] = json!(false);
        let mut fills: HyperliquidFills =
            serde_json::from_value(post_info_at(url, body, HTTP_TIMEOUT_SECS).await?)?;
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
        self.funding_history_at(info_url(self.network()), start_ms, end_ms)
            .await
    }

    async fn funding_history_at(
        &self,
        url: &str,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Result<Vec<FundingPayment>, QueryError> {
        let start_ms = start_ms.unwrap_or_else(|| {
            end_ms
                .unwrap_or_else(|| get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000)
                .saturating_sub(DEFAULT_FUNDING_LOOKBACK_MS)
        });
        let body = time_range_request(
            HyperliquidInfoRequestType::UserFunding,
            self.account_address(),
            start_ms,
            end_ms,
        )?;
        let rows: Vec<Value> =
            serde_json::from_value(post_info_at(url, body, HTTP_TIMEOUT_SECS).await?)?;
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
        self.position_details_at(self.active_asset_info_url()).await
    }

    async fn position_details_at(
        &self,
        active_asset_url: &str,
    ) -> Result<Vec<PositionDetails>, QueryError> {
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
            let mark = active_asset_data_at(
                active_asset_url,
                self.account_address(),
                self.instrument().raw_symbol().as_str(),
            )
            .await
            .ok()
            .and_then(|(mark, _)| mark);
            for detail in &mut details {
                detail.mark_price = mark;
            }
        }
        Ok(details)
    }
}

async fn btc_margin_settings_at(
    url: &str,
    user: &str,
    coin: &str,
) -> Result<(NonZeroU32, bool), QueryError> {
    let (_, data) = active_asset_data_at(url, user, coin).await?;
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

async fn active_asset_data_at(
    url: &str,
    user: &str,
    coin: &str,
) -> Result<(Option<Price>, WsActiveAssetData), QueryError> {
    // NautilusTrader 0.69 provides the active asset model but omits the HTTP mark field.
    let response = post_info_at(
        url,
        json!({"type": "activeAssetData", "user": user, "coin": coin}),
        ACTIVE_ASSET_TIMEOUT_SECS,
    )
    .await?;
    let mark = required_decimal(&response["markPx"], "mark price")
        .ok()
        .and_then(|raw| {
            Price::from_decimal(raw)
                .ok()
                .filter(|price| price.is_positive() && price.as_decimal() == raw)
        });
    let active_asset: WsActiveAssetData = serde_json::from_value(response)?;
    if !active_asset.user.eq_ignore_ascii_case(user) || active_asset.coin.as_str() != coin {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Hyperliquid active asset data did not match the configured account and instrument",
        )
        .into());
    }
    Ok((mark, active_asset))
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

pub(super) fn time_range_request(
    kind: HyperliquidInfoRequestType,
    user: &str,
    start_ms: u64,
    end_ms: Option<u64>,
) -> Result<Value, QueryError> {
    let mut body = json!({"type": kind.as_str(), "user": user, "startTime": start_ms});
    if let Some(end_ms) = end_ms {
        if start_ms > end_ms {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Start time must not be later than end time",
            )
            .into());
        }
        body["endTime"] = json!(end_ms);
    }
    Ok(body)
}

pub(super) fn in_time_range(time: u64, start_ms: u64, end_ms: Option<u64>) -> bool {
    time >= start_ms && end_ms.is_none_or(|end_ms| time <= end_ms)
}

pub(super) async fn post_info_at(
    url: &str,
    body: Value,
    timeout_secs: u64,
) -> Result<Value, QueryError> {
    let http = HttpClient::builder()
        .redirect_policy(HttpRedirectPolicy::Reject)
        .timeout_secs(timeout_secs)
        .build()?;
    let response = http
        .post(
            url.to_owned(),
            None,
            Some([("Content-Type".into(), "application/json".into())].into()),
            Some(serde_json::to_vec(&body)?),
            None,
            None,
        )
        .await?;
    if !response.status.is_success() {
        return Err(io::Error::other(format!(
            "Hyperliquid info request returned HTTP {}",
            response.status.as_u16()
        ))
        .into());
    }
    Ok(serde_json::from_slice(&response.body)?)
}

#[cfg(test)]
mod tests;
