use std::{collections::HashSet, time::Duration};

use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_hyperliquid::{
    common::enums::HyperliquidOrderStatus,
    http::{models::Cloid, parse::parse_order_status_report_from_basic},
    websocket::messages::WsBasicOrderData,
};
use nautilus_model::{
    enums::{OrderSide, TriggerType},
    identifiers::AccountId,
    instruments::Instrument,
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use serde_json::Value;

use super::{
    execution::{SubmitError, TestnetExecution},
    protection::ProtectionKind,
};

const OPEN_PROTECTION_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug)]
pub struct PositionProtectionOrder {
    pub kind: ProtectionKind,
    pub oid: u64,
    pub trigger: Price,
    /// Remaining venue size. Zero is Hyperliquid's dynamic whole-position size.
    pub quantity: Quantity,
    pub cloid: Option<String>,
    pub is_market: bool,
    pub report: OrderStatusReport,
}

impl TestnetExecution {
    /// Returns whole-position triggers for the selected market and closing side.
    pub async fn full_position_protection(
        &self,
        exit_side: OrderSide,
        full_position_cloids: &HashSet<String>,
    ) -> Result<Vec<PositionProtectionOrder>, SubmitError> {
        // Only frontendOpenOrders supplies isPositionTpsl; the generic report omits it.
        let request = self.frontend_open_orders();
        let response = tokio::time::timeout(OPEN_PROTECTION_TIMEOUT, request)
            .await
            .map_err(|_| {
                SubmitError::new(
                    "protection_snapshot_unavailable",
                    "Hyperliquid protection lookup timed out",
                )
            })?
            .map_err(|error| {
                SubmitError::new(
                    "protection_snapshot_unavailable",
                    format!("Hyperliquid protection lookup failed: {error}"),
                )
            })?;
        parse_full_position_protection(
            response,
            self.instrument(),
            self.account_id,
            exit_side,
            full_position_cloids,
            get_atomic_clock_realtime().get_time_ns(),
        )
    }
}

fn parse_full_position_protection(
    response: Value,
    instrument: &dyn Instrument,
    account_id: AccountId,
    exit_side: OrderSide,
    full_position_cloids: &HashSet<String>,
    ts_init: UnixNanos,
) -> Result<Vec<PositionProtectionOrder>, SubmitError> {
    let Value::Array(rows) = response else {
        return Err(invalid_snapshot("Hyperliquid open orders are not an array"));
    };
    let coin = instrument.raw_symbol();
    let venue_side = match exit_side {
        OrderSide::Buy => "B",
        OrderSide::Sell => "A",
    };
    let mut orders = Vec::new();
    let mut oids = HashSet::new();
    for row in rows {
        let order_coin = row["coin"]
            .as_str()
            .ok_or_else(|| invalid_snapshot("An open order is missing its instrument"))?;
        if order_coin != coin.as_str() {
            continue;
        }
        let tracked = row["cloid"]
            .as_str()
            .is_some_and(|cloid| full_position_cloids.contains(cloid));
        if !tracked {
            match row["isPositionTpsl"].as_bool() {
                Some(false) => continue,
                Some(true) => {}
                None => {
                    return Err(invalid_snapshot(
                        "An open order is missing its position TP/SL flag",
                    ));
                }
            }
        }
        match row["side"].as_str() {
            Some(side @ ("A" | "B")) if side == venue_side => {}
            Some("A" | "B") => continue,
            _ => return Err(invalid_snapshot("A position TP/SL has an invalid side")),
        }
        let pending_reduce_only = row["isTrigger"].as_bool() == Some(true)
            && row["reduceOnly"].as_bool() == Some(true)
            && row["triggerActivated"].as_bool() != Some(true);
        let order: WsBasicOrderData = serde_json::from_value(row)
            .map_err(|error| invalid_snapshot(format!("Malformed position TP/SL: {error}")))?;
        if !tracked && !order.orig_sz.is_zero() {
            continue;
        }
        if !pending_reduce_only {
            return Err(invalid_snapshot(
                "A position protection order is no longer a pending reduce-only trigger",
            ));
        }
        let (kind, is_market) = match order.order_type.as_deref() {
            Some("Stop Market") => (ProtectionKind::StopLoss, true),
            Some("Stop Limit") => (ProtectionKind::StopLoss, false),
            Some("Take Profit Market") => (ProtectionKind::TakeProfit, true),
            Some("Take Profit Limit") => (ProtectionKind::TakeProfit, false),
            _ => {
                return Err(invalid_snapshot(
                    "A position TP/SL has an unknown trigger order type",
                ));
            }
        };
        if order.oid == 0
            || !oids.insert(order.oid)
            || order.timestamp.checked_mul(1_000_000).is_none()
        {
            return Err(invalid_snapshot(
                "A position TP/SL has a missing, duplicate, or invalid venue identifier or timestamp",
            ));
        }
        if let Some(cloid) = &order.cloid
            && Cloid::from_hex(cloid).is_err()
        {
            return Err(invalid_snapshot("A position TP/SL has an invalid CLOID"));
        }
        let trigger_decimal = order
            .trigger_px
            .filter(|price| price.is_sign_positive() && !price.is_zero())
            .ok_or_else(|| {
                invalid_snapshot("A position TP/SL is missing its positive trigger price")
            })?;
        let trigger = Price::from_decimal_dp(trigger_decimal, instrument.price_precision())
            .map_err(|error| invalid_snapshot(error.to_string()))?;
        if trigger.as_decimal() != trigger_decimal {
            return Err(invalid_snapshot(
                "A position TP/SL trigger is outside the instrument price precision",
            ));
        }
        if order.orig_sz < order.sz || (order.sz.is_zero() && !order.orig_sz.is_zero()) {
            return Err(invalid_snapshot(
                "A position TP/SL has an inconsistent remaining size",
            ));
        }
        let quantity = Quantity::from_decimal_dp(order.sz, instrument.size_precision())
            .map_err(|error| invalid_snapshot(error.to_string()))?;
        if quantity.as_decimal() != order.sz {
            return Err(invalid_snapshot(
                "A position TP/SL size is outside the instrument precision",
            ));
        }
        let report = parse_order_status_report_from_basic(
            &order,
            &HyperliquidOrderStatus::Open,
            instrument,
            account_id,
            ts_init,
        )
        .map_err(|error| invalid_snapshot(format!("Could not interpret position TP/SL: {error}")))?
        .with_trigger_type(TriggerType::MarkPrice);
        orders.push(PositionProtectionOrder {
            kind,
            oid: order.oid,
            trigger,
            quantity,
            cloid: order.cloid,
            is_market,
            report,
        });
    }
    Ok(orders)
}

fn invalid_snapshot(message: impl Into<String>) -> SubmitError {
    SubmitError::new("protection_snapshot_invalid", message)
}

#[cfg(test)]
mod tests;
