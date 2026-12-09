use std::collections::HashSet;

use nautilus_hyperliquid::http::{
    error::Error as ExchangeError,
    models::{
        AssetId, Cloid, HyperliquidExchangeAction, HyperliquidExchangeGrouping,
        HyperliquidExchangeLimitParams, HyperliquidExchangeOrderKind,
        HyperliquidExchangeOrderStatus, HyperliquidExchangePlaceOrderRequest,
        HyperliquidExchangeResponse, HyperliquidExchangeTif,
    },
};
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    instruments::Instrument,
    reports::OrderStatusReport,
    types::Price,
};
use rust_decimal::Decimal;

use super::{
    OrderIdentity, SubmitError, TestnetExecution, TestnetOrder,
    protection::{correlated_statuses, order_ack, rejected_receipt, unknown_receipt},
};

pub const MAX_SCALE_ORDERS: usize = 20;

/// Aligns a generated limit level toward a lower buy or a higher sell.
pub fn scale_limit_price(
    instrument: &dyn Instrument,
    value: Decimal,
    side: OrderSide,
) -> Result<Price, SubmitError> {
    if value <= Decimal::ZERO || !matches!(side, OrderSide::Buy | OrderSide::Sell) {
        return Err(invalid("Scale limit price and side must be valid"));
    }
    let tick = instrument.price_increment().as_decimal().normalize();
    if tick <= Decimal::ZERO {
        return Err(invalid("Instrument price increment must be positive"));
    }

    // Hyperliquid allows integer prices at any magnitude and up to five significant
    // digits for fractional prices. The venue grid also has to match the instrument tick.
    let magnitude = value.mantissa().unsigned_abs().ilog10() as i32 - value.scale() as i32;
    let decimals = u32::from(instrument.price_precision()).min((4 - magnitude).max(0) as u32);
    let step = if tick.scale() <= decimals {
        tick
    } else {
        let mut divisor = 10_i128.pow(tick.scale() - decimals);
        let mut gcd = tick.mantissa();
        while divisor != 0 {
            (gcd, divisor) = (divisor, gcd % divisor);
        }
        Decimal::from_i128_with_scale(tick.mantissa() / gcd, decimals)
    };
    let rounding_error = || invalid("Scale limit price is outside the supported range");
    let remainder = value.checked_rem(step).ok_or_else(rounding_error)?;
    let mut aligned = value.checked_sub(remainder).ok_or_else(rounding_error)?;
    if side == OrderSide::Sell && !remainder.is_zero() {
        aligned = aligned.checked_add(step).ok_or_else(rounding_error)?;
    }
    if aligned <= Decimal::ZERO {
        return Err(invalid("Scale limit price rounds to zero"));
    }
    let price = Price::from_decimal(aligned).map_err(|error| invalid(error.to_string()))?;
    instrument
        .try_normalize_price(price)
        .map_err(|error| invalid(error.to_string()))
}

impl TestnetExecution {
    /// Validates all child orders before their intents are persisted.
    pub fn validate_scale(&self, orders: &[TestnetOrder]) -> Result<(), SubmitError> {
        self.validate_scale_orders(orders.iter()).map(|_| ())
    }

    /// Places independently cancelable limit orders in one signed exchange action.
    /// Returns the result of every child in submission order.
    pub async fn submit_scale(
        &self,
        orders: &[(TestnetOrder, OrderIdentity)],
    ) -> Result<Vec<Result<OrderStatusReport, SubmitError>>, SubmitError> {
        let asset = self.validate_scale_orders(orders.iter().map(|(order, _)| order))?;
        let mut cloids = HashSet::with_capacity(orders.len());
        let requests = orders
            .iter()
            .map(|(order, identity)| {
                let cloid = Cloid::from_client_order_id(identity.client_order_id);
                if cloid.to_hex() != identity.cloid || !cloids.insert(cloid) {
                    return Err(invalid("Scale children require distinct and valid CLOIDs"));
                }
                let price = order
                    .price
                    .ok_or_else(|| invalid("Scale limit price is required"))?;
                Ok(HyperliquidExchangePlaceOrderRequest {
                    asset,
                    is_buy: order.side == OrderSide::Buy,
                    price: price.as_decimal().normalize(),
                    size: order.quantity.as_decimal().normalize(),
                    reduce_only: order.reduce_only,
                    kind: HyperliquidExchangeOrderKind::Limit {
                        limit: HyperliquidExchangeLimitParams {
                            tif: HyperliquidExchangeTif::Gtc,
                        },
                    },
                    cloid: Some(cloid),
                })
            })
            .collect::<Result<_, _>>()?;
        self.check_order_guard()?;
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Hyperliquid order WebSocket is disconnected",
            ));
        }

        let action = HyperliquidExchangeAction::Order {
            orders: requests,
            grouping: HyperliquidExchangeGrouping::Na,
            builder: self.signer.builder_attribution(),
        };
        let receipts = match self.socket.post_action_exec(&self.signer, &action).await {
            Err(ExchangeError::OrderNotSent(denial)) => return Err(SubmitError::not_sent(denial)),
            Ok(response) => self.scale_receipts(orders, &response),
            Err(error) => orders
                .iter()
                .map(|(_, identity)| Err(scale_post_error(&error, identity)))
                .collect(),
        };
        Ok(receipts)
    }

    fn validate_scale_orders<'a>(
        &self,
        mut orders: impl ExactSizeIterator<Item = &'a TestnetOrder>,
    ) -> Result<AssetId, SubmitError> {
        if !(2..=MAX_SCALE_ORDERS).contains(&orders.len()) {
            return Err(invalid(format!(
                "Scale requires 2 to {MAX_SCALE_ORDERS} orders"
            )));
        }
        let mut prices = HashSet::with_capacity(orders.len());
        let first = orders
            .next()
            .ok_or_else(|| invalid("Scale requires at least two orders"))?;
        for order in std::iter::once(first).chain(orders) {
            let (OrderType::Limit, TimeInForce::Gtc, false, Some(price), None) = (
                order.order_type,
                order.time_in_force,
                order.post_only,
                order.price,
                order.trigger_price,
            ) else {
                return Err(invalid("Scale requires plain GTC limit orders"));
            };
            if order.side != first.side
                || !matches!(order.side, OrderSide::Buy | OrderSide::Sell)
                || order.reduce_only != first.reduce_only
            {
                return Err(invalid(
                    "Scale requires a common side and reduce-only setting",
                ));
            }
            if order.reduce_only && !self.is_perpetual() {
                return Err(invalid("Reduce-only Scale requires a perpetual market"));
            }
            let normalized_price = self.exact_venue_price(price, "Scale limit price")?;
            if normalized_price.as_decimal() != price.as_decimal() {
                return Err(invalid(
                    "Scale limit price must be on the selected market's price grid",
                ));
            }
            if !prices.insert(normalized_price.as_decimal()) {
                return Err(invalid("Scale requires distinct limit prices"));
            }
            let normalized_quantity = self
                .instrument()
                .try_normalize_qty(order.quantity)
                .map_err(|error| invalid(error.to_string()))?;
            if !normalized_quantity.is_positive() {
                return Err(invalid("Each Scale quantity must be positive"));
            }
            if normalized_quantity.as_decimal() != order.quantity.as_decimal() {
                return Err(invalid(
                    "Scale quantity must be on the selected market's size grid",
                ));
            }
        }
        self.asset_index()
    }

    fn scale_receipts(
        &self,
        orders: &[(TestnetOrder, OrderIdentity)],
        response: &HyperliquidExchangeResponse,
    ) -> Vec<Result<OrderStatusReport, SubmitError>> {
        let statuses = correlated_statuses(response, orders.len());
        let mut receipts: Vec<_> = orders
            .iter()
            .enumerate()
            .map(|(index, (order, identity))| {
                let row = statuses
                    .get(index)
                    .filter(|row| row.as_object().is_some_and(|values| values.len() == 1));
                match order_ack(row) {
                    Some(HyperliquidExchangeOrderStatus::Error { error }) => {
                        Err(rejected_receipt("Scale child", identity, &error))
                    }
                    Some(status) if valid_ack(&status, order) => self
                        .known_receipt(order, identity.client_order_id, status)
                        .ok_or_else(|| scale_unknown(identity)),
                    _ => Err(scale_unknown(identity)),
                }
            })
            .collect();

        // The same venue order ID cannot acknowledge two independent children.
        let mut seen = HashSet::new();
        let duplicates: HashSet<_> = receipts
            .iter()
            .filter_map(|receipt| receipt.as_ref().ok().map(|report| report.venue_order_id))
            .filter(|id| !seen.insert(*id))
            .collect();
        for ((_, identity), receipt) in orders.iter().zip(&mut receipts) {
            if receipt
                .as_ref()
                .is_ok_and(|report| duplicates.contains(&report.venue_order_id))
            {
                *receipt = Err(scale_unknown(identity));
            }
        }
        receipts
    }
}

fn valid_ack(status: &HyperliquidExchangeOrderStatus, order: &TestnetOrder) -> bool {
    match status {
        HyperliquidExchangeOrderStatus::Resting { resting } => resting.oid > 0,
        HyperliquidExchangeOrderStatus::Filled { filled } => {
            filled.oid > 0
                && filled.total_sz > Decimal::ZERO
                && filled.total_sz <= order.quantity.as_decimal()
                && filled.avg_px > Decimal::ZERO
        }
        _ => false,
    }
}

fn scale_post_error(error: &ExchangeError, identity: &OrderIdentity) -> SubmitError {
    match error {
        ExchangeError::Auth(_) => SubmitError::new(
            "order_rejected",
            format!(
                "Scale child rejected: Hyperliquid rejected authorization (CLOID {})",
                identity.cloid
            ),
        ),
        ExchangeError::BadRequest(message) if message.starts_with("API error: ") => {
            rejected_receipt("Scale child", identity, message)
        }
        ExchangeError::RateLimit { .. } | ExchangeError::NonceWindow(_) => SubmitError::new(
            "order_rejected",
            format!("Scale child rejected: {error} (CLOID {})", identity.cloid),
        ),
        _ => scale_unknown(identity),
    }
}

fn scale_unknown(identity: &OrderIdentity) -> SubmitError {
    unknown_receipt("Scale child", identity)
}

fn invalid(message: impl Into<String>) -> SubmitError {
    SubmitError::new("invalid_order", message)
}

#[cfg(test)]
mod tests;
