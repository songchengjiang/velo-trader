use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    error::Error,
    io,
    sync::OnceLock,
};

use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime, uuid::UUID4};
use nautilus_hyperliquid::{
    common::{
        enums::{HyperliquidEnvironment, HyperliquidInfoRequestType},
        parse::{
            parse_account_balances_and_margins, parse_trigger_order_type,
            parse_trigger_order_type_label,
        },
    },
    http::{
        client::HyperliquidRawHttpClient,
        models::{
            ClearinghouseState, Cloid, HyperliquidFill, HyperliquidOrderStatus,
            HyperliquidOrderStatusEntry,
        },
        parse::{
            parse_fill_report, parse_order_status_report_from_basic, parse_position_status_report,
        },
        query::{
            ClearinghouseStateParams, InfoRequest, InfoRequestParams, OpenOrdersParams,
            OrderStatusByCloidParams,
        },
    },
    websocket::messages::WsBasicOrderData,
};
use nautilus_model::{
    enums::{AccountType, OrderStatus, OrderType, TriggerType},
    events::AccountState,
    identifiers::AccountId,
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price},
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::{
    HTTP_TIMEOUT_SECS, HyperliquidOrderStatus as VenueOrderStatus, execution::TestnetExecution,
};

type QueryError = Box<dyn Error + Send + Sync>;

mod details;
pub use details::{FundingPayment, PositionDetails};

const RECENT_FILL_LIMIT: usize = 50;
const RECENT_ORDER_LIMIT: usize = 50;

impl TestnetExecution {
    /// Lists open orders for the configured account and selected instrument.
    pub async fn orders(&self) -> Result<Vec<OrderStatusReport>, QueryError> {
        let rows = self.selected_open_order_rows().await?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        rows.into_iter()
            .map(|row| self.open_order_report(row, ts_init))
            .collect()
    }

    pub(super) async fn frontend_open_orders(&self) -> Result<Value, QueryError> {
        if let Some(dex) = self.dex() {
            return raw_info(&InfoRequest {
                request_type: HyperliquidInfoRequestType::FrontendOpenOrders,
                params: InfoRequestParams::OpenOrders(OpenOrdersParams {
                    user: self.account_address.clone(),
                    dex: Some(dex.to_owned()),
                }),
            })
            .await;
        }
        Ok(self
            .signer
            .info_frontend_open_orders(self.account_address())
            .await?)
    }

    pub(super) async fn selected_open_order_rows(&self) -> Result<Vec<Value>, QueryError> {
        let open_orders: Vec<Value> = serde_json::from_value(self.frontend_open_orders().await?)?;
        let mut rows = Vec::new();
        for row in open_orders {
            let coin = row["coin"]
                .as_str()
                .ok_or_else(|| io::Error::other("Hyperliquid open order is missing its coin"))?;
            if coin == self.instrument().raw_symbol().as_str() {
                rows.push(row);
            }
        }
        Ok(rows)
    }

    pub(super) fn open_order_report(
        &self,
        row: Value,
        ts_init: UnixNanos,
    ) -> Result<OrderStatusReport, QueryError> {
        let order: WsBasicOrderData = serde_json::from_value(row)?;
        let mut report = parse_order_status_report_from_basic(
            &order,
            &VenueOrderStatus::Open,
            self.instrument(),
            self.account_id,
            ts_init,
        )?;
        apply_trailing_order_fields(&mut report, &order, self.instrument().price_precision())?;
        Ok(report)
    }

    /// Returns up to 50 historical orders for the selected instrument, newest update first.
    pub async fn order_history(&self) -> Result<Vec<OrderStatusReport>, QueryError> {
        let entries = self
            .signer
            .info_historical_orders(self.account_address())
            .await?;
        historical_reports(
            entries,
            self.instrument(),
            self.account_id,
            get_atomic_clock_realtime().get_time_ns(),
        )
    }

    /// Returns up to 50 recent fills for the selected instrument, newest first.
    pub async fn fills(&self) -> Result<Vec<FillReport>, QueryError> {
        let mut fills = self.recent_fills_for_recovery().await?;
        fills.sort_by_key(|fill| Reverse(fill.ts_event));
        fills.truncate(RECENT_FILL_LIMIT);
        Ok(fills)
    }

    /// Fetches all fills for the selected instrument in the venue's recent response window.
    pub async fn recent_fills_for_recovery(&self) -> Result<Vec<FillReport>, QueryError> {
        let fills = self.signer.info_user_fills(&self.account_address).await?;
        self.fill_reports(
            fills
                .iter()
                .filter(|fill| fill.coin.as_str() == self.instrument().raw_symbol().as_str()),
        )
    }

    /// Fetches the account's recent fill window once and resolves canonical coins to known markets.
    pub async fn account_fills_for_recovery(
        &self,
        markets: &[InstrumentAny],
    ) -> Result<Vec<FillReport>, QueryError> {
        let mut by_coin = HashMap::with_capacity(markets.len());
        for instrument in markets {
            if let Some(previous) = by_coin.insert(instrument.raw_symbol().inner(), instrument)
                && previous.id() != instrument.id()
            {
                return Err(io::Error::other(
                    "Multiple Hyperliquid instruments share a venue coin",
                )
                .into());
            }
        }
        let fills = self.signer.info_user_fills(self.account_address()).await?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        fills
            .iter()
            .filter_map(|fill| {
                by_coin.get(&fill.coin).map(|instrument| {
                    parse_checked_fill(fill, *instrument, self.account_id, ts_init)
                })
            })
            .collect()
    }

    fn fill_reports<'a>(
        &self,
        fills: impl IntoIterator<Item = &'a HyperliquidFill>,
    ) -> Result<Vec<FillReport>, QueryError> {
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        fills
            .into_iter()
            .map(|fill| parse_checked_fill(fill, self.instrument(), self.account_id, ts_init))
            .collect()
    }

    /// Lists the configured account's positions in the selected perpetual instrument.
    pub async fn positions(&self) -> Result<Vec<PositionStatusReport>, QueryError> {
        let rows = self.selected_position_rows().await?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        rows.iter()
            .map(|row| self.position_report(row, ts_init))
            .collect()
    }

    async fn perp_clearinghouse_state(&self) -> Result<Value, QueryError> {
        if let Some(dex) = self.dex() {
            return raw_info(&InfoRequest {
                request_type: HyperliquidInfoRequestType::ClearinghouseState,
                params: InfoRequestParams::ClearinghouseState(ClearinghouseStateParams {
                    user: self.account_address.clone(),
                    dex: Some(dex.to_owned()),
                }),
            })
            .await;
        }
        Ok(self
            .signer
            .info_clearinghouse_state(self.account_address())
            .await?)
    }

    async fn selected_position_rows(&self) -> Result<Vec<Value>, QueryError> {
        if !self.is_perpetual() {
            return Ok(Vec::new());
        }
        let mut state = self.perp_clearinghouse_state().await?;
        let Some(Value::Array(positions)) = state.get_mut("assetPositions").map(Value::take) else {
            return Err(io::Error::other(
                "Hyperliquid clearinghouse state is missing assetPositions",
            )
            .into());
        };
        let mut rows = Vec::new();
        for position in positions {
            let coin = position["position"]["coin"]
                .as_str()
                .ok_or_else(|| io::Error::other("Hyperliquid position is missing its coin"))?;
            if coin == self.instrument().raw_symbol().as_str() {
                rows.push(position);
            }
        }
        Ok(rows)
    }

    fn position_report(
        &self,
        row: &Value,
        ts_init: UnixNanos,
    ) -> Result<PositionStatusReport, QueryError> {
        Ok(parse_position_status_report(
            row,
            self.instrument(),
            self.account_id,
            ts_init,
        )?)
    }

    /// Returns the account's cash balances or selected perpetual DEX margin state.
    pub async fn account(&self) -> Result<AccountState, QueryError> {
        let user = self.account_address();
        if !self.is_perpetual() {
            let balances = self.signer.request_spot_balances(user).await?;
            return Ok(self.account_snapshot(AccountType::Cash, balances, Vec::new()));
        }
        if self.dex().is_none() {
            return Ok(self.signer.request_account_state(user).await?);
        }
        let mode = self.signer.info_user_abstraction(user).await?;
        let currency = self.collateral_currency();
        let (balances, margins) = if mode.uses_spot_collateral() {
            let balances = self.signer.request_spot_balances(user).await?;
            (balances, Vec::new())
        } else {
            let state = serde_json::from_value(self.perp_clearinghouse_state().await?)?;
            perp_dex_balances(&state, currency)?
        };
        Ok(self.account_snapshot(AccountType::Margin, balances, margins))
    }

    fn account_snapshot(
        &self,
        account_type: AccountType,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
    ) -> AccountState {
        let now = get_atomic_clock_realtime().get_time_ns();
        AccountState::new(
            self.account_id,
            account_type,
            balances,
            margins,
            true,
            UUID4::new(),
            now,
            now,
            None,
        )
    }

    /// Queries an open or terminal order by its venue order ID or venue CLOID.
    pub async fn order_status(&self, id: &str) -> Result<Option<Value>, QueryError> {
        let order = self.account_order_status(id).await?;
        if order.as_ref().is_some_and(|entry| {
            entry.order.coin.as_str() != self.instrument().raw_symbol().as_str()
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "The Hyperliquid order is outside the selected instrument",
            )
            .into());
        }
        Ok(order.map(serde_json::to_value).transpose()?)
    }

    /// Recovers an order for the configured account across all markets.
    pub async fn order_status_for_recovery(&self, id: &str) -> Result<Option<Value>, QueryError> {
        Ok(self
            .account_order_status(id)
            .await?
            .map(serde_json::to_value)
            .transpose()?)
    }

    async fn account_order_status(
        &self,
        id: &str,
    ) -> Result<Option<HyperliquidOrderStatusEntry>, QueryError> {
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
            #[cfg(feature = "recovery-fixture")]
            let info = match &self.recovery_fixture_info {
                Some(client) => client.send_info_request_raw(&request).await?,
                None => raw_info(&request).await?,
            };
            #[cfg(not(feature = "recovery-fixture"))]
            let info = raw_info(&request).await?;
            serde_json::from_value::<HyperliquidOrderStatus>(info)?
        };
        Ok(status.into_order())
    }
}

fn parse_checked_fill(
    fill: &HyperliquidFill,
    instrument: &dyn Instrument,
    account_id: AccountId,
    ts_init: UnixNanos,
) -> Result<FillReport, QueryError> {
    fill.time.checked_mul(1_000_000).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Hyperliquid fill timestamp is out of range",
        )
    })?;
    Ok(parse_fill_report(fill, instrument, account_id, ts_init)?)
}

pub(super) async fn raw_info(request: &InfoRequest) -> Result<Value, QueryError> {
    static HTTP: OnceLock<HyperliquidRawHttpClient> = OnceLock::new();
    let http = if let Some(http) = HTTP.get() {
        http
    } else {
        let client = HyperliquidRawHttpClient::new(
            HyperliquidEnvironment::Testnet,
            HTTP_TIMEOUT_SECS,
            None,
        )?;
        HTTP.get_or_init(|| client)
    };
    Ok(http.send_info_request_raw(request).await?)
}

fn perp_dex_balances(
    state: &ClearinghouseState,
    currency: Currency,
) -> Result<(Vec<AccountBalance>, Vec<MarginBalance>), QueryError> {
    if currency == Currency::USDC() {
        return Ok(parse_account_balances_and_margins(state)?);
    }
    let Some(summary) = &state.cross_margin_summary else {
        return Ok((Vec::new(), Vec::new()));
    };
    let mut total = summary.total_raw_usd;
    let free = state.withdrawable.unwrap_or(total).max(Decimal::ZERO);
    if total >= Decimal::ZERO {
        total = total.max(free);
    }
    let balances = vec![AccountBalance::from_total_and_free(total, free, currency)?];
    let margins = if summary.total_margin_used > Decimal::ZERO {
        let used = Money::from_decimal_exact(summary.total_margin_used, currency)?;
        vec![MarginBalance::new(used, used, None)]
    } else {
        Vec::new()
    };
    Ok((balances, margins))
}

fn historical_reports(
    mut entries: Vec<HyperliquidOrderStatusEntry>,
    instrument: &dyn Instrument,
    account_id: AccountId,
    ts_init: UnixNanos,
) -> Result<Vec<OrderStatusReport>, QueryError> {
    entries.retain(|entry| entry.order.coin.as_str() == instrument.raw_symbol().as_str());
    entries.sort_by_key(|entry| {
        Reverse((
            entry.status_timestamp,
            OrderStatus::from(entry.status).is_closed(),
        ))
    });
    let mut seen = HashSet::new();
    entries
        .into_iter()
        .filter(|entry| seen.insert(entry.order.oid))
        .take(RECENT_ORDER_LIMIT)
        .map(|entry| historical_report(entry, instrument, account_id, ts_init))
        .collect()
}

fn historical_report(
    entry: HyperliquidOrderStatusEntry,
    instrument: &dyn Instrument,
    account_id: AccountId,
    ts_init: UnixNanos,
) -> Result<OrderStatusReport, QueryError> {
    let invalid_timestamp =
        || io::Error::other("Hyperliquid historical order timestamp is out of range");
    let ts_last = entry
        .status_timestamp
        .checked_mul(1_000_000)
        .ok_or_else(invalid_timestamp)?;
    let order = entry.order;
    order
        .timestamp
        .checked_mul(1_000_000)
        .ok_or_else(invalid_timestamp)?;
    let label = order.order_type.as_deref().unwrap_or_default();
    let trigger_kind = parse_trigger_order_type_label(label);
    let order_type = match trigger_kind {
        Some((kind, is_market)) => parse_trigger_order_type(is_market, &kind),
        None if label.ends_with("Market") => OrderType::Market,
        None => OrderType::Limit,
    };
    let order = WsBasicOrderData {
        coin: order.coin,
        side: order.side,
        limit_px: order.limit_px,
        sz: order.sz,
        oid: order.oid,
        timestamp: order.timestamp,
        orig_sz: order.orig_sz,
        cloid: order.cloid,
        tif: order.tif,
        reduce_only: order.reduce_only,
        trigger_px: order.trigger_px.filter(|price| !price.is_zero()),
        is_market: trigger_kind.map(|(_, is_market)| is_market),
        tpsl: trigger_kind.map(|(kind, _)| kind),
        trigger_activated: None,
        trailing_stop: None,
        order_type: order.order_type,
    };
    let mut report = parse_order_status_report_from_basic(
        &order,
        &entry.status,
        instrument,
        account_id,
        ts_init,
    )?;
    report.order_type = order_type;
    report.ts_last = UnixNanos::from(ts_last);
    if report.trigger_price.is_some() {
        report = report.with_trigger_type(TriggerType::MarkPrice);
    }
    apply_trailing_order_fields(&mut report, &order, instrument.price_precision())?;
    Ok(report)
}

fn apply_trailing_order_fields(
    report: &mut OrderStatusReport,
    order: &WsBasicOrderData,
    price_precision: u8,
) -> Result<(), QueryError> {
    report.order_type = match order.order_type.as_deref() {
        Some("Trailing Stop" | "Trailing Stop Market") => OrderType::TrailingStopMarket,
        Some("Trailing Stop Limit") => OrderType::TrailingStopLimit,
        _ if order.trailing_stop.is_some() && order.is_market == Some(false) => {
            OrderType::TrailingStopLimit
        }
        _ if order.trailing_stop.is_some() => OrderType::TrailingStopMarket,
        _ => return Ok(()),
    };
    if report.order_type == OrderType::TrailingStopMarket {
        report.price = None;
    }
    report.trigger_price = order
        .trigger_px
        .filter(|price| *price > Decimal::ZERO)
        .map(|price| Price::from_decimal_dp(price, price_precision))
        .transpose()?;
    report.trigger_type = report.trigger_price.map(|_| TriggerType::MarkPrice);
    Ok(())
}

#[cfg(test)]
mod tests;
