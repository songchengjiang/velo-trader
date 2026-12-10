use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    error::Error,
    io,
};

use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime, uuid::UUID4};
use nautilus_hyperliquid::{
    common::enums::HyperliquidAccountAbstraction,
    common::parse::{
        parse_account_balances_and_margins, parse_trigger_order_type,
        parse_trigger_order_type_label,
    },
    http::{
        models::{ClearinghouseState, Cloid, HyperliquidFill, HyperliquidOrderStatusEntry},
        parse::{
            parse_fill_report, parse_order_status_report_from_basic, parse_position_status_report,
        },
        query::InfoRequest,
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

use super::{HyperliquidOrderStatus as VenueOrderStatus, execution::TestnetExecution};

type QueryError = Box<dyn Error + Send + Sync>;

mod activity;
mod details;
pub use details::{FundingPayment, PositionDetails};

const RECENT_FILL_LIMIT: usize = 50;
const RECENT_ORDER_LIMIT: usize = 50;

impl TestnetExecution {
    /// Lists open orders across the account's supported spot and perpetual markets.
    pub async fn account_open_orders(&self) -> Result<Vec<OrderStatusReport>, QueryError> {
        Ok(self
            .signer
            .request_order_status_reports(self.account_address(), None)
            .await?)
    }

    /// Lists open orders for the configured account and selected instrument.
    pub async fn orders(&self) -> Result<Vec<OrderStatusReport>, QueryError> {
        let rows = self.selected_open_order_rows().await?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        rows.into_iter()
            .map(|row| self.open_order_report(row, ts_init))
            .collect()
    }

    pub(super) async fn frontend_open_orders(&self) -> Result<Value, QueryError> {
        Ok(self
            .signer
            .info_frontend_open_orders_for_dex(self.account_address(), self.dex())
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

    /// Checks whether a specific reduce-only bracket leg is waiting under a resting parent.
    pub async fn has_pending_protection(&self, cloid: &str) -> Result<bool, QueryError> {
        let rows = self.selected_open_order_rows().await?;
        Ok(rows
            .iter()
            .filter_map(|parent| parent["children"].as_array())
            .flatten()
            .any(|child| {
                child["cloid"]
                    .as_str()
                    .is_some_and(|id| id.eq_ignore_ascii_case(cloid))
            }))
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

    /// Lists the account's perpetual positions and spot holdings across cached markets.
    pub async fn account_positions(&self) -> Result<Vec<PositionStatusReport>, QueryError> {
        Ok(self
            .signer
            .request_position_status_reports(self.account_address(), None)
            .await?)
    }

    /// Lists only the account's positions in standard and builder-deployed perpetuals.
    pub async fn account_perpetual_positions(
        &self,
    ) -> Result<Vec<PositionStatusReport>, QueryError> {
        Ok(self
            .signer
            .request_perpetual_position_status_reports(self.account_address())
            .await?)
    }

    /// Lists the configured account's positions in the selected perpetual instrument.
    pub async fn positions(&self) -> Result<Vec<PositionStatusReport>, QueryError> {
        let rows = self.selected_position_rows().await?;
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        rows.iter()
            .map(|row| self.position_report(row, ts_init))
            .collect()
    }

    /// Values current holdings in the selected instrument's quote currency.
    pub async fn position_notional(&self) -> Result<Decimal, QueryError> {
        if self.is_perpetual() {
            return self.selected_position_rows().await?.iter().try_fold(
                Decimal::ZERO,
                |sum, row| {
                    let value = row["position"]["positionValue"]
                        .as_str()
                        .and_then(|value| value.parse::<Decimal>().ok())
                        .ok_or_else(|| io::Error::other("Missing Hyperliquid position value"))?;
                    sum.checked_add(value.abs())
                        .ok_or_else(|| io::Error::other("Position value is too large").into())
                },
            );
        }

        let base = self.instrument().base_currency().ok_or_else(|| {
            io::Error::other("Selected market has no base currency for account valuation")
        })?;
        let account = self.account().await?;
        let Some(balance) = account
            .balances
            .iter()
            .find(|balance| balance.currency == base)
        else {
            return Ok(Decimal::ZERO);
        };
        let size = balance.total.as_decimal().abs();
        if size.is_zero() {
            return Ok(Decimal::ZERO);
        }
        let coin = self.instrument().raw_symbol();
        let book = self.signer.info_l2_book(coin.as_str()).await?;
        let ask = book
            .levels
            .get(1)
            .and_then(|asks| asks.first())
            .map(|level| level.px)
            .filter(|price| book.coin == coin.inner() && *price > Decimal::ZERO)
            .ok_or_else(|| io::Error::other("Selected spot market has no valid ask"))?;
        size.checked_mul(ask)
            .ok_or_else(|| io::Error::other("Position value is too large").into())
    }

    async fn perp_clearinghouse_state(&self) -> Result<Value, QueryError> {
        Ok(self
            .signer
            .info_clearinghouse_state_for_dex(self.account_address(), self.dex())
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

    /// Returns wallet balances and the default perpetual clearinghouse according to account mode.
    pub async fn account_overview(&self) -> Result<AccountState, QueryError> {
        Ok(self
            .signer
            .request_account_state(self.account_address())
            .await?)
    }

    /// Reads the default wallet and builder DEX collateral, requiring complete balance responses.
    pub async fn recovery_balances(
        &self,
        markets: &[InstrumentAny],
    ) -> Result<Vec<AccountState>, QueryError> {
        let user = self.account_address();
        let (perp, spot, mode) = tokio::try_join!(
            self.signer.info_clearinghouse_state(user),
            self.signer.info_spot_clearinghouse_state(user),
            self.signer.info_user_abstraction(user),
        )?;
        if mode == HyperliquidAccountAbstraction::Unknown {
            return Err(
                io::Error::other("Hyperliquid returned an unknown account abstraction").into(),
            );
        }
        if !spot["balances"].is_array() {
            return Err(
                io::Error::other("Hyperliquid spot clearinghouse is missing balances").into(),
            );
        }
        let perp: ClearinghouseState = serde_json::from_value(perp)?;
        if !mode.uses_spot_collateral() && perp.cross_margin_summary.is_none() {
            return Err(io::Error::other(
                "Hyperliquid clearinghouse is missing its margin summary",
            )
            .into());
        }
        let spot = serde_json::from_value(spot)?;
        let (balances, margins) =
            nautilus_hyperliquid::common::parse::parse_combined_account_balances_and_margins(
                &perp, &spot, mode,
            )
            .map_err(|error| io::Error::other(error.to_string()))?;
        let mut snapshots = vec![self.account_snapshot(AccountType::Margin, balances, margins)];
        let mut dexes = HashSet::new();
        if !mode.uses_spot_collateral() {
            for market in markets {
                let execution = self.for_instrument(market);
                if let Some(dex) = execution.dex()
                    && dexes.insert(dex.to_owned())
                {
                    let state: ClearinghouseState =
                        serde_json::from_value(execution.perp_clearinghouse_state().await?)?;
                    if state.cross_margin_summary.is_none() {
                        return Err(io::Error::other(format!(
                            "Hyperliquid DEX {dex} is missing its margin summary"
                        ))
                        .into());
                    }
                    let (balances, margins) =
                        perp_dex_balances(&state, execution.collateral_currency())?;
                    snapshots.push(self.account_snapshot(AccountType::Margin, balances, margins));
                }
            }
        }
        Ok(snapshots)
    }

    /// Returns the account's cash balances or selected perpetual DEX margin state.
    pub async fn account(&self) -> Result<AccountState, QueryError> {
        let user = self.account_address();
        if !self.is_perpetual() {
            let balances = self.signer.request_spot_balances(user).await?;
            return Ok(self.account_snapshot(AccountType::Cash, balances, Vec::new()));
        }
        if self.dex().is_none() {
            return self.account_overview().await;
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
        Ok(self
            .selected_order_status(id)
            .await?
            .map(serde_json::to_value)
            .transpose()?)
    }

    /// Returns the standard report for a single order in the selected market.
    pub async fn order_status_report(
        &self,
        id: &str,
    ) -> Result<Option<OrderStatusReport>, QueryError> {
        self.selected_order_status(id)
            .await?
            .map(|entry| queried_order_report(entry, self.instrument(), self.account_id))
            .transpose()
    }

    async fn selected_order_status(
        &self,
        id: &str,
    ) -> Result<Option<HyperliquidOrderStatusEntry>, QueryError> {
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
        Ok(order)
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
            self.signer
                .info_order_status_by_cloid(self.account_address(), cloid)
                .await?
        };
        Ok(status.into_order())
    }

    pub(super) async fn account_info(&self, request: &InfoRequest) -> Result<Value, QueryError> {
        Ok(self.signer.send_info_request_raw(request).await?)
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

fn queried_order_report(
    entry: HyperliquidOrderStatusEntry,
    instrument: &dyn Instrument,
    account_id: AccountId,
) -> Result<OrderStatusReport, QueryError> {
    let order = &entry.order;
    // These fields are required by the native report. History's fallback values
    // are unsuitable when the caller asks for the details of a specific order.
    let label = order.order_type.as_deref().unwrap_or_default();
    if !matches!(
        label,
        "Limit"
            | "Market"
            | "Stop Limit"
            | "Stop Market"
            | "Take Profit Limit"
            | "Take Profit Market"
            | "Trailing Stop"
            | "Trailing Stop Market"
            | "Trailing Stop Limit"
    ) {
        return Err(io::Error::other(format!(
            "Cannot report Hyperliquid order {} with missing or unsupported orderType {label:?}",
            order.oid
        ))
        .into());
    }
    for (field, is_missing) in [
        ("tif", order.tif.is_none()),
        ("reduceOnly", order.reduce_only.is_none()),
    ] {
        if is_missing {
            return Err(io::Error::other(format!(
                "Cannot report Hyperliquid order {} without {field}",
                order.oid
            ))
            .into());
        }
    }
    let limit = order.limit_px;
    let status = entry.status;
    let ts_init = get_atomic_clock_realtime().get_time_ns();
    let mut report = historical_report(entry, instrument, account_id, ts_init)?;
    if report.order_status == OrderStatus::Accepted
        && report.filled_qty.is_positive()
        && report.filled_qty < report.quantity
    {
        report.order_status = OrderStatus::PartiallyFilled;
    }
    // Order lookup can display a known limit price even for a filled order.
    // Reconciliation continues to use the original venue response separately.
    report.price = match report.order_type {
        OrderType::Limit
        | OrderType::StopLimit
        | OrderType::LimitIfTouched
        | OrderType::TrailingStopLimit
            if limit > Decimal::ZERO =>
        {
            Some(Price::from_decimal_dp(limit, instrument.price_precision())?)
        }
        _ => None,
    };
    if report.cancel_reason.is_none()
        && matches!(
            report.order_status,
            OrderStatus::Canceled | OrderStatus::Rejected
        )
        && !matches!(
            status,
            VenueOrderStatus::Canceled | VenueOrderStatus::Rejected
        )
    {
        report.cancel_reason = serde_json::to_value(status)?.as_str().map(str::to_owned);
    }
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
